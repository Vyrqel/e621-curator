"""
E621 Curator — backlog management tool.

Reads queries from queries.txt (one e621 search URL per line).
Already-tracked tags are inferred from queries.txt + the additions files.
Serves a minimal review interface: random image from random query, mark seen,
favorite, or extract artist/character additions.

This module is the entry point only: it parses the CLI, wires up logging, and
either runs a one-shot maintenance command or starts the server. Everything
else lives in the helpers/ package:

    helpers/config.py       constants, paths and tunables
    helpers/tagcodec.py     tag-blob codec (global-rank varints) and rank table
    helpers/tagchunks.py    post tag cache storage: blobs packed into zstd chunks
    helpers/runtime.py      credentials, logging, the Flask app and logger
    helpers/database.py     schema, migrations, connection helper, VACUUM
    helpers/userfiles.py    queries.txt / blacklist.txt / the additions files
    helpers/e6api.py        rate-limited e621 HTTP client and post accessors
    helpers/store.py        seen set, reservations, per-query progress tables
    helpers/scanner.py      page-1 scanner, export diff, empty-tag expunge
    helpers/maintenance.py  favorites sync and the maintenance thread
    helpers/search.py       query parsing, matching, unseen-post selection
    helpers/posts.py        post/tag/relation caching and purging
    helpers/tagcache.py     tag-cache backfill/refresh, re-reduce pass
    helpers/taggraph.py     tag exports: alias/implication graph, tag store
    helpers/web.py          Flask routes

Data files (curator.db, queries.txt, the CSV dumps) stay beside this file.
"""

import argparse
import logging

from helpers.database import (
    favorites_sync_enabled,
    init_db,
    run_vacuum,
    set_favorites_sync,
)
from helpers.maintenance import (
    _enumerate_e621_favorites,
    pending_favorite_count,
    push_pending_favorites,
    reenable_preview,
    start_maintenance,
)
from helpers.posts import find_seen_posts_with_tag, purge_seen_posts
from helpers.runtime import TqdmLoggingHandler, app, log
from helpers.scanner import check_blacklist_change
from helpers.tagcache import (
    rebuild_tag_data,
    refresh_tag_cache,
    resume_interrupted_refresh,
)
from helpers.taggraph import enable_local_csv, start_tag_graph_sync
from helpers.userfiles import (
    adopt_bare_queries,
    append_to_blacklist,
    find_additions_with_tag,
    find_queries_with_tag,
    reconcile_additions_files,
    reconcile_locked_file,
    remove_additions_with_tag,
    remove_queries_with_tag,
)

# Imported for its side effects: importing the module is what registers the
# routes on `app`. Without it the server starts and 404s on every path.
from helpers import web  # noqa: F401  isort:skip

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="e6 curator — backlog management tool")
    parser.add_argument(
        "--host",
        default="0.0.0.0",
        help="Host interface to bind (default: 0.0.0.0 — all interfaces).",
    )
    parser.add_argument(
        "--port",
        type=int,
        default=8080,
        help="Port to listen on (default: 8080).",
    )
    parser.add_argument(
        "--refresh-tags",
        action="store_true",
        help="Re-fetch tags for every locally-referenced post (seen and "
        "favorites), overwriting the cache and purging posts confirmed gone "
        "from e621, then exit. Heavy — one API call per 320 posts. Resumes an "
        "interrupted sweep unless --no-resume is given.",
    )
    parser.add_argument(
        "--vacuum",
        action="store_true",
        help="Reclaim free pages and exit. Runs automatically after "
        "--rebuild-tag-data and --refresh-tags; this is the manual handle for "
        "everything else. Never runs while the server is up.",
    )
    parser.add_argument(
        "--no-resume",
        action="store_true",
        help="Don't resume an interrupted tag refresh. On normal startup this "
        "discards the saved checkpoint and skips the resume entirely; with "
        "--refresh-tags it discards it and sweeps from the top.",
    )
    parser.add_argument(
        "--sync-favorites",
        action="store_true",
        help="Sync favorites from e621 at startup. Off by default (the tag "
        "backfill still runs); favorites are otherwise re-synced after each "
        "automatic tag-export refresh and on a client-triggered rescan.",
    )
    parser.add_argument(
        "--toggle-favorites-sync",
        action="store_true",
        help="Switch favorites syncing with e621 off or on, then start as "
        "usual. The setting is saved, so it stays until toggled again. While "
        "off, favoriting and unfavoriting only change the local db and the "
        "favorites sync never runs; the changes are queued instead. Running "
        "it again shows what will change and asks you to type 'sync' (send "
        "the queued changes to e621, turn sync on and sync) or 'push' (only "
        "send them; sync stays off).",
    )
    parser.add_argument(
        "--rebuild-tag-data",
        action="store_true",
        help="Re-ingest the tags/alias/implication exports, then re-reduce "
        "every cached tag blob against the new graph, then exit. The two "
        "halves are always run together — the re-reduce uses the graph, so "
        "it only means anything after a refresh.",
    )
    parser.add_argument(
        "--local-csv",
        action="store_true",
        help="Use local copies of the tag exports in ./csv instead of fetching "
        "them from e621, downloading them there first if any are missing. "
        "Combine with other flags (e.g. --rebuild-tag-data) to avoid hitting "
        "e621 while testing. Delete ./csv to pull fresh copies.",
    )
    parser.add_argument(
        "--pin-mode",
        action="store_true",
        help="Turn the favorite button into a lock/unlock button. Locked "
        "posts are left out of review mode (with or without this flag), so "
        "posts you've settled on stop coming back. Locks are kept in the db "
        "and mirrored to locked.txt (one post ID per line; IDs added there "
        "by hand are picked up).",
    )
    parser.add_argument(
        "--purge",
        metavar="TAG",
        help="Permanently remove every seen post carrying TAG (aliases and "
        "implications honored) from seen-history and the tag cache, and drop "
        "TAG from queries.txt and both additions files/table, then exit. "
        "Asks for confirmation first. Only posts with cached tags can be "
        "matched. Favorites are kept.",
    )
    parser.add_argument(
        "--blacklist",
        metavar="TAGS",
        help="Append TAGS as a new line in blacklist.txt, then exit. Quote "
        "multi-tag clauses: --blacklist \"alcohol -solo\".",
    )
    args = parser.parse_args()

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(name)s] %(levelname)s: %(message)s",
        datefmt="%H:%M:%S",
        handlers=[TqdmLoggingHandler()],
    )

    if args.local_csv:
        init_db()
        try:
            enable_local_csv()
        except Exception as e:
            log.error(f"Local CSV download failed: {e}")
            raise SystemExit(1)

    if args.vacuum:
        init_db()
        run_vacuum()
        raise SystemExit(0)

    if args.blacklist:
        if append_to_blacklist(args.blacklist):
            log.info(f"Added '{args.blacklist}' to blacklist.txt.")
        else:
            log.info(f"'{args.blacklist}' is already in blacklist.txt.")
        raise SystemExit(0)

    if args.purge:
        init_db()
        ids, uncached = find_seen_posts_with_tag(args.purge)
        queries = find_queries_with_tag(args.purge)
        additions = find_additions_with_tag(args.purge)
        if uncached:
            log.warning(
                f"{uncached} seen post(s) have no cached tags and can't be "
                f"checked (run --refresh-tags to fill the cache)."
            )
        if not (ids or queries or additions):
            log.info(f"Nothing tagged '{args.purge}' to purge.")
            raise SystemExit(0)
        print(f"\nPurging '{args.purge}' will:")
        print(f"  - remove {len(ids)} seen post(s) from history and the tag cache")
        for q in queries:
            print(f"  - delete query from queries.txt: {q}")
        for tag, category in additions:
            print(f"  - delete {category} addition: {tag}")
        print(
            "THIS IS IRREVERSIBLE. Purged posts count as unseen and may come "
            "back up in review unless the tag is blacklisted."
        )
        try:
            answer = input("Type 'purge' to confirm: ")
        except (EOFError, KeyboardInterrupt):
            answer = ""
        if answer.strip().lower() != "purge":
            log.info("Purge cancelled.")
            raise SystemExit(1)
        removed = purge_seen_posts(ids)
        remove_queries_with_tag(args.purge)
        remove_additions_with_tag(args.purge)
        log.info(
            f"Purged '{args.purge}': {removed} seen post(s), "
            f"{len(queries)} query line(s), {len(additions)} addition(s)."
        )
        run_vacuum()
        raise SystemExit(0)

    if args.rebuild_tag_data:
        init_db()
        try:
            rebuild_tag_data()
        except Exception as e:
            log.error(f"--rebuild-tag-data failed: {e}")
            raise SystemExit(1)
        log.info("--rebuild-tag-data complete.")
        raise SystemExit(0)

    if args.refresh_tags:
        init_db()
        try:
            result = refresh_tag_cache(resume=not args.no_resume)
        except Exception as e:
            log.error(f"Tag refresh failed: {e}")
            raise SystemExit(1)
        log.info(f"Tag refresh result: {result}")
        run_vacuum()
        raise SystemExit(0)

    init_db()
    reenabled = False
    if args.toggle_favorites_sync:
        if favorites_sync_enabled():
            set_favorites_sync(False)
            log.info(
                "Favorites sync is now OFF: favorites are kept locally and "
                "queued for e621. Run with --toggle-favorites-sync again to "
                "send them, with or without turning syncing back on."
            )
        else:
            # The preview needs the whole e621 listing, which can take a
            # while to page through, so say up front that this is the
            # confirmation step and nothing has changed yet.
            queued = pending_favorite_count()
            print(
                "\nFavorites sync is off. Sending queued changes or turning it back on needs confirmation."
                f"\n{queued} local change(s) are queued for e621."
                "\nFetching your e621 favorites to preview the sync; nothing "
                "changes until you confirm.\n",
                flush=True,
            )
            favorites = _enumerate_e621_favorites()
            if favorites is None:
                log.error(
                    "Couldn't fetch your e621 favorites to preview the sync; "
                    "favorites sync stays off."
                )
                raise SystemExit(1)
            plan = reenable_preview(favorites)
            print("Either choice sends your queued changes to e621:")
            print(f"  - favorite {len(plan['push_fav'])} post(s) on e621 (favorited here while sync was off)")
            print(f"  - unfavorite {len(plan['push_unfav'])} post(s) on e621 (unfavorited here while sync was off)")
            print("'sync' then turns favorites sync back on and syncs, which will:")
            print(f"  - add {len(plan['pull_add'])} local favorite(s) made on e621 directly")
            print(f"  - remove {len(plan['pull_remove'])} local favorite(s) removed on e621 directly")
            print("'push' stops there: nothing is pulled and favorites sync stays off.")
            print("Both change your e621 account.")
            try:
                answer = input("Type 'sync' or 'push' to confirm: ")
            except (EOFError, KeyboardInterrupt):
                answer = ""
            answer = answer.strip().lower()
            if answer not in ("sync", "push"):
                log.info("Cancelled; favorites sync stays off.")
                raise SystemExit(1)
            failed = push_pending_favorites(favorites)
            if failed:
                log.error(
                    f"{failed} change(s) couldn't be sent to e621; they're still "
                    f"queued and favorites sync stays off. Run with "
                    f"--toggle-favorites-sync again to retry."
                )
                raise SystemExit(1)
            if answer == "sync":
                set_favorites_sync(True)
                reenabled = True
                log.info("Favorites sync is now ON; syncing with e621 at startup.")
            else:
                log.info(
                    "Queued changes sent to e621. Favorites sync stays off; new "
                    "changes are queued again."
                )
    elif not favorites_sync_enabled():
        log.info("Favorites sync is off: favorites are local only.")
        if args.sync_favorites:
            log.warning("--sync-favorites ignored while favorites sync is off.")

    resume_interrupted_refresh(cancel=args.no_resume)
    reconcile_additions_files()
    reconcile_locked_file()
    app.config["PIN_MODE"] = args.pin_mode
    if args.pin_mode:
        log.info("Pin mode on: F locks/unlocks instead of favoriting.")
    adopt_bare_queries()
    check_blacklist_change()
    start_maintenance(sync_favs=args.sync_favorites or reenabled)
    start_tag_graph_sync()
    app.run(host=args.host, port=args.port, debug=False)
