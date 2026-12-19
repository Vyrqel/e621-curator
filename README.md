# E621 Curator

A local Flask app for working through an e621 search-query backlog without
opening 4,000 browser tabs — and for keeping that backlog *alive* once you've
worked through it. Exhausted queries get rescanned in the background, new
posts get primed for review, favorites are re-synced with your e621 account
alongside the nightly tag-data refresh, and every post's tags are cached
locally in a compact binary format.

> **Built with heavy AI assistance.** Most of this codebase — including the
> compressed tag storage, the export ingest pipeline, and the autocomplete
> store — was written by Claude (Anthropic) working from my direction, review,
> and testing. This README was written by Claude too. Worth knowing if you're
> reading the code or the commit history and wondering why it's shaped the way
> it is.
>
> **Maintenance:** updated whenever I get around to it — no roadmap, no
> support promised. A full manual rewrite is on the someday list.

## What it does

**Curation loop (the core):**

1. Reads search queries from `queries.txt` (e621 URLs or raw tag strings).
2. Picks a random query, fetches unseen results, shows one post at a time.
3. Tracks seen post IDs in `curator.db` (SQLite) so they never come up again.
4. Per-query pagination progress is persisted, so partially-worked queries
   resume where you left off.
5. Favorite posts (synced to your real e621 account) and one-click flag new
   artists/characters into "additions" lists for later tracking.
6. The frontend keeps a small look-ahead buffer of fetched, image-preloaded
   posts. Reservations are durable (`preload_queue`), so a post committed to
   the buffer is never served twice and never silently lost if the tab closes
   before it is displayed. Whatever the buffer is missing is fetched in one
   request, so a refill of several posts draws them all from the same query.
7. Each post shows its parent, children and pool memberships as links to
   e621. Deleted parents/children are hidden, and ones you've already seen are
   shown in green.

**Background machinery:**

- **Scanner** — driven by tag-export deltas, not a timer. The blanket periodic
  page-1 sweep is gone: when an exhausted query is recorded, so is its
  `post_count` at that moment, and `run_export_diff()` (fired from the tag-data
  thread after every export check) compares that baseline against the current
  export. A tag whose count hasn't moved provably gained nothing and costs zero
  requests. A tag whose count moved **in either direction** gets page 1 scanned
  *and* a `status:deleted` sweep — a drop means posts went away, and a rise can
  hide a deletion underneath it. A tag with no export row that resolves as an
  alias is scanned anyway; one that doesn't has no posts left and is expunged.

  The deleted sweep (`_purge_deleted_for_tag`) is one page by default, and it
  only ever purges IDs already held locally — the fetched page is intersected
  against `seen` and `favorites`, and anything else is ignored. Note that
  `status:deleted` sorts by post ID like every other search, so page 1 shows
  the newest-*uploaded* deletions, not the most recently deleted. On a tag with
  a long deletion history, an old post deleted yesterday can sit past the page
  boundary and be missed. That's the accepted trade for a cheap opportunistic
  sweep; expunge is the only caller that walks the full history.

  Queries actually worth scanning are OR-batched (up to 20 per request via
  e621's `~` syntax), so even a large dirty set costs few calls. Queries with
  new posts become **primed** and get served first.

  A blacklist edit changes what's viewable without moving any `post_count`,
  so `check_blacklist_change()` hashes `blacklist.txt` at startup and clears
  every baseline when it differs from the stored hash — otherwise
  un-blacklisting a tag would never resurface the posts it had been hiding.

  Known cost of dropping the periodic sweep: deletions that exactly cancel out
  additions within a single export window are invisible to the diff and get
  missed. `_scan_exhausted_queries()` still exists and still checks everything
  — it's what the ↺ force-rescan button calls, and it's exhaustive every time.
- **Favorites sync** — enumerates your e621 favorites (`/favorites.json`) and reconciles them with
  the local table, both directions. Runs as the first half of the maintenance
  chain (`start_maintenance`), which fires after every fresh tag-export ingest
  (roughly nightly) and after a client-triggered rescan rather than sleeping on
  its own timer. It does **not** run at startup unless you pass
  `--sync-favorites` — enumerating a large favorites list is slow, and the
  maintenance chain still runs the tag backfill on its own at startup.
  Favorites you toggle in the app are written locally and to e621 immediately,
  so the sync only matters for changes made on e621 directly. All of this is
  switched off by `--toggle-favorites-sync` (see Run). The listing
  returns full posts, so the sync also refreshes the cached tags and relations
  of every favorite at no extra request cost. Everything is collected in
  memory first, then written in one packed pass once the tag list is loaded.
  If any page fails, nothing is written.
- **Tag backfill** — the second half of that same chain, fetches tags for any
  locally-referenced post *missing* from the tag cache, batched via
  `id:a,b,c` + `status:any`. It only ever touches the uncached subset, so an idle pass is
  essentially free — one `COUNT` query and zero API calls. Real work only
  shows up for posts seen before the tag cache existed; normal browsing and
  the favorites sync cache what they fetch. Posts confirmed gone
  are purged, with an individual per-post verification step before deletion.

  The heavy counterpart is `--refresh-tags`, which deliberately re-touches
  every referenced post so upstream tag edits get picked up.
- **Tag data** — polls e621's export manifest and re-ingests the tags, alias,
  and implication dumps when their checksums change (see below).
- **Refresh resume** — if a `--refresh-tags` sweep was interrupted, startup
  picks it back up from its checkpoint in the background.

## Setup

Requires Python 3.9+.

```bash
cd e621-curator
pip install flask requests zstandard tqdm
```

### credentials.txt

Create a `credentials.txt` next to `app.py` (plain `key=value` lines,
`#` comments allowed):

```
E621_USERNAME=your_username
E621_API_KEY=your_api_key
```

Credentials are needed for favoriting and favorites sync. Browsing works
without them, but there's little point running the app read-only.

## Input files

**queries.txt** — one e621 search URL (or raw tag string) per line. Comments
(`#`) and blank lines ignored. Bare positive tags from this file also mark
artists/characters as "already tracked" in the UI. Queries are canonicalized
to lowercase; a startup pass (`purge_damaging_query_data`) repairs any stale
mixed-case or wildcard tracking rows in the DB.

**blacklist.txt** — e621-syntax blacklist, one clause per line. Space-separated
tags are ANDed within a line; a post is hidden if it matches ANY line. `-`
negates, `*` wildcards, `rating:` metatags work. Re-read on every request, so
you can edit it live.

```
wolf                     # single-tag exclusion
gore male                # only if BOTH tags present
scat -joke               # scat unless also tagged joke
rating:e -solo           # explicit non-solo
*_birth                  # wildcard suffix
```

**additions_artists.txt / additions_characters.txt** — auto-generated as you
click tag chips. Clicking a chip also adds the tag to `queries.txt`. Tracked
tags get a green checkmark on posts, and a green addition can be clicked
again to remove it (after confirming) from both the additions and
`queries.txt`. Single-tag lines you write into `queries.txt` by hand are
filed into the matching list on startup and after each tag-data refresh,
using the categories from the tag export.

**locked.txt** — posts review mode skips. One post ID per line, `#` for
comments. The pin mode lock button appends to it and the unlock button removes from
it. IDs you add by hand are imported into the db on startup, and they take
effect straight away while the server is running. To unlock a post, use the
button: deleting the line by hand while the db still has the lock brings the
line back on the next startup, the same as the additions files.

## Run

```bash
python app.py [--host HOST] [--port PORT]
```

Defaults to `0.0.0.0:8080` (all interfaces — handy for hitting it from a
phone over Tailscale). Open <http://localhost:8080>.

Startup flags (combine freely with the above):

- `--sync-favorites` — run a full favorites sync at startup. Off by default;
  favorites otherwise re-sync after each tag-export ingest and on ↺ rescan.
- `--toggle-favorites-sync` — switch favorites syncing with e621 off or on,
  then start as usual. The setting is saved in the db and lasts until toggled
  again. While it's off, favoriting and unfavoriting only change the local
  `favorites` table and are queued in `favorites_pending` (latest change per
  post). The favorites sync never runs (`--sync-favorites` is ignored),
  deleted-post purges don't un-favorite on e621, and the stats in the menu
  say "local favorites". Turning it back on fetches your e621 favorites, shows
  what will be favorited/unfavorited on e621 and what will change locally,
  and asks you to type `sync` or `push`, like `--purge`. Both send the queued
  changes to e621. `sync` then turns sync on and runs a full sync, which picks
  up anything changed on e621 directly in the meantime. `push` stops there:
  nothing is pulled, sync stays off, and new changes queue up again. If any
  change fails to send, sync stays off and the failed changes stay queued for
  the next attempt.
- `--no-resume` — skip resuming an interrupted `--refresh-tags` sweep and
  discard its checkpoint.
- `--local-csv` — use copies of the tag exports in `./csv` instead of
  fetching them from e621, downloading them there first if any are missing.
  The tag-data thread then goes idle after its first pass, since nothing can
  change underneath it. Also works with the maintenance flags below (e.g.
  `--rebuild-tag-data`) to avoid hitting e621 while testing. Delete `./csv` to
  pull fresh copies.

## UI features

- **Override query** — type any e621 query into the top bar to browse it
  directly instead of pulling from `queries.txt`. Also accepts an e621 search
  URL or a post permalink. Posts you view are marked seen either way; the
  **persist** checkbox (default on) controls whether the query's pagination
  progress is saved to `query_progress`. Multi-tag overrides, URL-derived
  overrides and `child:<id>` lookups never persist.
- **Page cache** — fetched result pages stay in memory (10 min TTL, 40 pages,
  LRU), so most "next" posts come from a page already in hand instead of a new
  e621 request. Persisted queries only use a cached page to serve posts from;
  progress and exhaustion are always judged on a fresh one. Restarting the
  server clears it.
- **Review mode** — re-browse posts you've already seen (optionally filtered
  by the override query, matched against the local tag cache), with a
  jump-to-index counter. Nearby posts are preloaded; favorite toggles are
  mirrored into the preloaded copies, so stepping away and back keeps the
  state you set.
- **History** — step backward/forward through the session's serve history.
- **Menu (☰, top right)** — the stats (queries, blacklist, seen, favorites,
  additions, locked, exhausted, primed), refreshed each time it opens, and
  the **pin mode** switch.
- **Pin mode** — switched on in the menu, remembered by the browser. The
  favorite button (`F`) becomes a lock/unlock button, and a ♥ favorited
  badge beside the post number shows favorite status instead. Review mode leaves
  locked posts out, so once you've decided a post will never be favorited or
  unfavorited, it stops coming back in later reviews. Locks are stored in
  the `locked` table and mirrored to `locked.txt`. A locked post already in
  the open review list stays there until the list is rebuilt (toggling review
  mode or changing the override does this). Pin mode only swaps the button:
  locks, and the `meta:locked` filter, apply whether it's on or off. In
  review mode the override bar takes `meta:locked` to show only locked posts,
  or `-meta:locked` for only unlocked ones (the default), and both combine
  with other terms (`meta:locked fav:me`). Outside review mode `meta:locked`
  is refused, since locked posts are always already seen, and `-meta:locked`
  changes nothing there.
- **Force rescan** — the ↺ button (confirm-before-fire) triggers an immediate
  exhausted-query rescan, then favorites sync + tag backfill, then a tag-graph
  re-ingest and tag-cache re-reduce.
- **Connection indicator** — live/busy dot; the whole theme
  shifts when the server is unreachable or busy.
- **Preload ring** — small circle next to the connection indicator; fills as
  upcoming posts finish loading: red at none ready, amber at 1–2, green
  above that. Hover for the count. While you step through history it keeps
  counting the new posts waiting at the end of it.
- **Primed counter** — the menu's stats show how many scanner-discovered new posts
  are waiting; decrements as you review them.
- **Relations panel** — parent, children and pool links for the current post,
  opening on e621 in a new tab. Parent/child links are checked against e621
  (`GET /api/relations/status`): deleted posts are hidden — dropping the row
  if none are left — and posts already in your seen history show green. The
  check runs while a post is preloading (and before history steps render), and
  answers are cached both server-side (deletions, per process) and in the page,
  so the rows are usually complete when a post appears. Favorited
  parents/children get a warm ♥ after their number. A post never waits for
  the check; if it's late, the rows fill in afterwards. If the check fails, the
  links show anyway.
- **Tag autocomplete** — the override bar completes tags as you type, served
  from the local tag store (`GET /api/tags/suggest`). One ranked pool: real
  tags whose name starts with your fragment, merged with aliases whose
  antecedent starts with it, sorted by post count — so `homo` surfaces
  `homo → male/male` (662k) above a dozen low-count literal matches. Aliases
  display e621-style (`alias → canonical`) with the highlight on the alias;
  accepting inserts the canonical tag. There is deliberately no substring tier
  (`wolf` → `grey_wolf`): it only coincidentally overlaps the implication
  graph, and it cost an index the chunked store no longer needs.

## Keyboard shortcuts

- `Space` — next post
- `F` — toggle favorite (in pin mode: toggle lock)
- `B` — previous (history)
- In the override bar: `↓`/`↑` move through suggestions, `Tab`/`Enter` accept,
  `Esc` dismisses.

## Data model

All in `curator.db`:

- `seen` — post IDs you've been shown (marked when the client renders them,
  not at serve time). `seen_at` is the view order: each new one is later than
  all before it, so fast browsing can push it slightly ahead of the clock.
- `preload_queue` — posts handed to the client's look-ahead buffer but not yet
  displayed. The durable half of the seen/reserved split: `seen` means "the
  user looked at it", this means "we owe the user a look at it". Rows leave by
  exactly two doors — `/api/seen` on display, or the drain when a post is
  re-served after the client dropped it. Nothing expires on a timer.
- `favorites` — favorited posts. Written immediately when you toggle a
  favorite in the app; reconciled with e621 by the favorites sync.
- `additions` — the artist/character additions lists, mirrored to the two text
  files.
- `locked` — locked posts (pin mode), mirrored to `locked.txt`.
- `favorites_pending` — favorite changes made while favorites sync is off,
  sent to e621 when it's turned back on.
- `post_relations` — parent ID, child IDs and pool IDs per post. Children and
  pools are comma-separated ID lists (e621 hands them over as whole lists and
  they're only ever read that way); `parent_id` gets its own indexed column
  because it *is* queried across posts. A missing row means "never looked"; a
  row with no parent, children or pools means "looked, post is standalone".
- `post_tag_chunks` — the per-post tag cache. Each post's tags are a small
  blob: a header byte (2-bit rating: `00`=s, `01`=q, `10`=e, `11`=unknown;
  a literals flag; a format tag) followed by its tags as their **global
  rank** — position in the tag store ordered by post_count, most common
  first — sorted and delta-coded as varints. A tag the store doesn't have,
  or whose category disagrees with it, is spelled out in a trailing literals
  section instead, so nothing is lost. Layout in `config.py`.
  **`TAG_CATEGORIES` order is load-bearing — never reorder it.**

  Those blobs are packed in post-ID order, ~100 posts to a row, and each row
  is zstd-compressed and kept under one SQLite page (`TAG_CACHE_CHUNK_BYTES`)
  so nothing spills to an overflow page. A row is keyed by its lowest post
  ID; a write rewrites the one chunk holding the post and splits it if it
  overflows, and every tag ingest repacks the whole table full. About 42
  bytes per post on disk, against ~147 for the old one-row-per-post table
  with its dictionary and index. All access goes through `tagchunks.py`.
  This is storage order only: review mode's view order comes from `seen`.

  Ranks are rebuilt in memory from `tag_chunks` at first use (~1 s, ~24 MB)
  and move whenever a tag ingest rewrites the store, so the ingest re-encodes
  every post in the same transaction. Anything that reads and decodes, or
  encodes and writes, the cache must hold `_tag_ranks.lock` across both
  halves; chunk writers need it anyway, since a write is a read-modify-write
  of the whole chunk. An older one-row-per-post `post_tags` table (either
  blob format) is converted at startup and dropped along with `tag_dicts`.
- `tag_graph` — single row holding e621's tag alias and tag implication
  tables, pruned to the tags this database actually references and stored as
  two zstd blobs. Posts keep only their most specific tags; the implied ones
  are walked back at search time. See "Tags are stored minimal" below.
- `query_progress` — per-query pagination, exhaustion, primed counts, and
  scan timestamps, keyed by SHA-256 of the lowercased query string.
- `refresh_progress` — single-row checkpoint for a full tag-refresh sweep, so
  an interrupted `--refresh-tags` resumes where it stopped instead of
  restarting. Cleared by `--no-resume`.
- `tag_chunks` + `tag_store` — the autocomplete corpus. All ~870k tag names,
  sorted, front-coded into chunks of ~64 KiB and zstd-19 compressed against a
  trained dictionary held in `tag_store` alongside the totals. This replaced a
  plain `tags` table plus name index: ~37 MB → ~5 MB across ~1.7k chunks. Each
  chunk carries `max_post_count` so a
  prefix walk can visit chunks in descending ceiling order and stop once the
  running 12th-best beats every remaining chunk — exact results, but a
  single-character fragment stays in the low milliseconds cold. The
  tag cache's ranks are derived from these chunks too.
- `db_exports` — one row per tracked e621 export, holding the upstream
  SHA-256, size, and timestamp last ingested.
- `app_meta` — key/value slots for cross-run state too small to deserve a
  table.

The schema is create-only (`CREATE TABLE IF NOT EXISTS`, applied at startup)
with one small additive migration list (`_MIGRATIONS`) for columns added after
ship. There is no version table; a structural change needs a hand-written
migration. Derived tables are the exception — a `tag_chunks` whose layout
predates the current one is dropped and rebuilt rather than migrated.

To reset everything: delete the file. (You'll lose scan/primed state and the
tag cache, not your e621-side favorites.)

## Endpoints (for inspection / scripting)

- `GET /api/stats` — seen / favorites / additions / queries / blacklist /
  exhausted / primed / reserved / tag counts, plus tag-graph and tag-store
  info and a relations breakdown (posts with a parent / with children / in a
  pool). `reserved` is the outstanding preload reservations: a number that
  climbs and never falls means the queue is leaking.
- `GET /api/next`, `POST /api/seen` — the main serve loop. `count=N` (max 20)
  returns up to N posts as `{"posts": [...]}` instead of a single one.
- `GET|POST /api/review`, `GET /api/review/list` — review mode. POSTing
  `{"post_ids": [...]}` (max 20) returns several posts the same way.
- `GET /api/previous`, `GET /api/history_forward` — history navigation.
- `POST /api/favorite`, `POST /api/unfavorite` — favoriting (hits e621 too).
- `POST /api/addition`, `POST /api/addition/remove` — additions lists.
- `POST /api/lock`, `POST /api/unlock` — locks (`{"post_id": N}`).
- `GET /api/relations/status?ids=1,2,3` — which of the given post IDs are
  deleted (or gone) on e621 and which are in seen history, as
  `{"deleted": [...], "seen": [...]}`. Backs the relations panel; a failed
  e621 lookup reports nothing deleted.
- `GET /api/ping` — liveness/state for the connection indicator.
- `GET /api/tags/suggest` — ranked tag completions for one fragment. Also
  completes after a tag-valued metatag (`fav:`, `pool:`, `set:`, `user:`,
  `voted:`); everything else with a colon takes a number or keyword and is
  left alone.
- `POST /api/force_rescan` — same as the ↺ button: clears the page-1 cache,
  runs an exhausted-query scan, then the maintenance chain, then a full tag-data
  rebuild (graph re-ingest + tag-cache re-reduce). The tag-cache *refresh* is
  deliberately not part of it — that's `--refresh-tags` only.

## Tags are stored minimal

e621 publishes nightly CSV dumps of its `tags`, `tag_aliases`, and
`tag_implications` tables at
[db_export](https://static1.e621.net/data/db_export/), plus a manifest at
`https://e621.net/db_exports.json` listing each file's URL, size, upstream
SHA-256, and timestamp. The canonical URLs carry **no date** —
`tag_aliases.csv.gz` is always the newest — so there's nothing to probe for.

A background thread reads the manifest first and re-ingests only when a
checksum differs from what `db_exports` has stored; if all three match, nothing
is downloaded at all. Filename dates and mtimes are deliberately not used: the
URLs are undated and every download has a fresh mtime, so either would re-parse
on every pass or miss a real update. Polling is scheduled ~24h05m past the
newest upstream stamp, with a retry ladder (8 attempts, 30 min apart) once
overdue before falling back to the plain period.

Downloads go to a temp directory, get ingested, and are deleted, so no
multi-megabyte CSVs are left lying around (`tags.csv.gz` alone is ~34 MB). The
download tries `requests` first and falls back to `wget`, then `curl`, logging
which one worked; if all three are refused it falls back to any dump sitting
next to `app.py` (`.csv` or `.csv.gz`, dated filename or not), which keeps the
manual browser-download workflow available.

`tags.csv` feeds the autocomplete store; the other two feed the reduction and
expansion described below.

With no dumps obtainable at all the app runs exactly as it did before the
feature existed — no reduction, no expansion, just a warning at startup.

Two things follow from having them:

**Writes shrink.** A post tagged `fox canid canine mammal` stores just `fox` —
everything the remaining tags imply is dropped, because it's recoverable.
Tags are also mapped through the alias table on the way in, so nothing stale
gets written. Posts already cached are re-reduced against each new export as
part of its ingest, in the same transaction that commits the new graph, so a
tag e621 aliases or newly implies is rewritten that night rather than left
under a spelling searches no longer use.

**Searches expand.** Review-mode filtering walks the implication graph upward
from a post's stored tags before matching, so querying `canine` still finds
that `fox` post, and `-canine` still excludes it. Expanding the post rather
than the query is what keeps wildcards and negation behaving.

Only direct edges are stored, not the transitive closure. The export ships a
`descendant_names` column with the closure precomputed, but storing it would
repeat every shared ancestor across thousands of rows; edges are the minimal
form and the closure is cheap to rebuild and memoise in RAM.

The graph is **pruned to this database's corpus** — every tag in the post
cache, `queries.txt`, and the additions files, walked upward. If you've never
seen an mlp post, none of the mlp subtree is stored. Tags that appear after a
refresh simply aren't reduced or expanded until the next one, which degrades
to the old behaviour rather than to wrong results.

Refreshing also rewrites the additions files, replacing any tag that has since
been aliased with its current name.

## Maintenance flags

These exit without starting the server:

- `--rebuild-tag-data` — re-ingest the tags/alias/implication exports (if
  e621 has published newer ones), then
  re-reduce every cached tag blob against the current graph, with full
  logs. Reach for this when the graph looks wrong or after a batch of tag edits
  land upstream.

  The two halves are deliberately not separately runnable: the re-reduce
  runs tags against the current implication graph, so doing it before a
  refresh just means doing it again afterwards. The graph download is the only
  part that touches the network, and it is skipped when the stored exports
  already match e621's latest (they're published about once a day); the
  rewrite is purely local and always runs.

- `--refresh-tags` — re-fetch tags for every locally-referenced post (seen and
  favorites), overwriting the cache and purging posts confirmed gone from
  e621. Heavy: one API call per 320 posts. Resumes an interrupted sweep from
  the `refresh_progress` checkpoint.
- `--no-resume` — discard that checkpoint. With `--refresh-tags`, sweeps from
  the top; on normal startup, skips the resume entirely.
- `--purge TAG` — permanently remove every seen post carrying `TAG` (aliases
  and implications honored) from seen-history and the tag cache, and drop the
  tag from `queries.txt` and both additions lists. Asks you to type `purge` to
  confirm. Only posts with cached tags can be matched; favorites are kept.
  Purged posts count as unseen again, so blacklist the tag too if you never
  want them back.
- `--blacklist TAGS` — append `TAGS` as a new line in `blacklist.txt`. Quote
  multi-tag clauses: `--blacklist "alcohol -solo"`.
- `--vacuum` — reclaim free pages. Runs automatically after
  `--rebuild-tag-data` and `--refresh-tags`; this is the manual handle for
  everything else. Never runs while the server is up, which is why a migration
  that frees a lot of space doesn't shrink the file until later.

Long-running maintenance draws a tqdm progress bar. Two details, both
deliberate: a resumed sweep opens at its true position rather than zero, and
all logging is routed through `tqdm.write` (`TqdmLoggingHandler`) so the
background scanner and favorites sync can't scribble over the bar. The bar
eases toward each batch boundary at a capped velocity instead of snapping
forward when a batch lands, so it moves smoothly and decelerates when a batch
runs slow rather than freezing.

## Relation metatags in review mode

Review mode filters against the local cache, so metatags that aren't tags have
to be answered locally. `parent:`, `child:`, `pool:`, `id:`, `status:` and the
boolean forms (`ischild:`, `hasparent:`, `isparent:`, `haschild:`,
`haschildren:`) are matched from `post_relations` and the post ID rather than
from the tag set — without that, `pool:52413` would be compared against the tag
list and the review list would come back empty.

Live searches go the other way: `child:<id>` is rewritten to `id:<parent_id>`
before it reaches e621, which doesn't understand the ID form. A post with no
parent, or one that can't be resolved, collapses the query to `id:0` so the
search returns nothing rather than quietly widening. `child:none` / `child:any`
pass through untouched.

## Notes & invariants

- Post endpoints are called with `v2=true&mode=extended` unconditionally and
  post objects are consumed in v2 shape. There is no legacy fallback path.
- e621's rate limit is 2 req/s; this app caps at 1 req/s
  (`MIN_REQUEST_INTERVAL = 1.0`) across all threads, automatic retries
  included, and requests 320 posts/page (the API max).
- e621 sorts by upload ID, newest first — new posts always surface at the top
  of page 1. The exhausted-query scanner relies on this; there is deliberately
  no "page-full" safety valve, and one should not be reintroduced.
- The exhausted list only ever contains single-token artist/character tags
  (the insertion path filters everything else), which is what makes blind
  OR-batching safe.
- Favorites enumeration is server-capped at 320 results/page regardless of
  the `limit` parameter; pagination stops on an empty page, not a short one.
- Marking-as-seen happens on render, not on serve and not on next-click: the
  frontend POSTs `/api/seen` once it actually displays the post. Closing the
  tab after the post is on screen still counts it as seen; a post served but
  never rendered (tab closed mid-fetch, failed POST) stays unseen and can come
  back later — its `preload_queue` row keeps it owed, and the drain re-serves
  it. Review-mode and history navigation deliberately don't mark.
- A tag that turns out to hold no posts at all is **expunged**: its query row
  and file lines are removed, but only after a sweep walks the tag's entire
  `status:deleted` history (capped at 25 pages) purging any locally-held IDs.
  Order matters — once the row is gone nothing would ever revisit the tag. The
  purge goes through `purge_deleted_post()`, so anything still favorited is
  un-favorited on e621 first and the favorites sync can't resurrect it
  (skipped while favorites sync is off, when nothing can resurrect it).
- Werkzeug per-request logging is filtered out; everything else logs to
  stdout. Restart the process manually after edits — startup runs DB
  maintenance (`init_db` → schema/migrations → purge/canonicalize) and kicks
  off the background threads. Static assets are cache-busted by file mtime, so
  a page reload is enough to pick up frontend edits.
