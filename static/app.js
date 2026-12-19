const $ = (id) => document.getElementById(id);

const els = {
  image: $("image"),
  placeholder: $("placeholder"),
  loading: $("loading"),
  error: $("error"),
  meta: $("meta"),
  metaQuery: $("meta-query"),
  metaLink: $("meta-link"),
  relationsRows: $("relations-rows"),
  tagsArtists: $("tags-artists"),
  tagsCharacters: $("tags-characters"),
  btnNext: $("btn-next"),
  btnFav: $("btn-fav"),
  pinMode: $("pin-mode"),
  favBadge: $("fav-badge"),
  menuBtn: $("menu-btn"),
  menuPanel: $("menu-panel"),
  btnBack: $("btn-back"),
  favLabel: $("fav-label"),
  overrideInput: $("override-input"),
  overridePersist: $("override-persist"),
  persistToggleWrap: $("persist-toggle-wrap"),
  overrideClear: $("override-clear"),
  suggest: $("suggest"),
  reviewMode: $("review-mode"),
  reviewCounter: $("review-counter"),
  reviewIndexInput: $("review-index-input"),
  reviewCountTotal: $("review-count-total"),
  statSeen: $("stat-seen"),
  statFav: $("stat-fav"),
  statAdd: $("stat-add"),
  statQueries: $("stat-queries"),
  statBlacklist: $("stat-blacklist"),
  statExhausted: $("stat-exhausted"),
  statPrimed: $("stat-primed"),
  preloadRing: $("preload-ring"),
  preloadRingTitle: $("preload-ring-title"),
  preloadFill: $("preload-fill"),
};

// How many posts ahead to keep fetched and image-preloaded.
const PRELOAD_AHEAD = 5;

let current = null;
let bufferQueue = [];     // Upcoming posts, prefetched and image-preloaded (FIFO)
let bufferFilling = null; // Promise resolving when the current fill pass is done
let bufferFillBusy = false; // Reentrancy guard for the fill pass (see preloadNext)
let bufferLoading = new Set(); // IDs fetched for the queue, image still loading
let bufferWaiters = [];   // Resolvers waiting on bufferChanged()
let bufferRefill = false; // Run another pass once an invalidated one has ended
let bufferEpoch = 0;      // Bumped on invalidation so stale fills discard results
let busy = false;
let inHistory = false;    // True when we're stepping back through seen history
// post_id -> {deleted, seen, favorited} for parent/child links. Deletion is
// permanent; seen and favorited only change locally (markSeen and the
// favorite toggle keep them current), so entries never expire.
let relationStatus = new Map();
let relationQueue = new Set(); // IDs waiting for the next status lookup
let relationLookup = Promise.resolve(true); // The running (or last) lookup
let relationNext = null;  // The lookup queued behind it, if any
let markingSeen = new Set(); // IDs whose mark-seen request is in flight
let lastMarkSeen = Promise.resolve(); // Settles once all of those are done

// Review mode state — index-based navigation through ordered list of seen IDs
let reviewList = null;    // Array of post IDs, in chronological seen_at order
let reviewIndex = 0;      // Current position in reviewList
let reviewLoading = false; // True while building/rebuilding reviewList
// post_id -> {data, img}. `img` is kept so the decoded bitmap stays alive.
let reviewCache = new Map();
let reviewFilling = null; // Promise for the in-flight review preload pass
let reviewFillBusy = false; // Reentrancy guard for the review preload pass
let reviewEpoch = 0;      // Bumped when the review list changes
let tagStateGen = 0;      // Bumped on every confirmed addition add/remove
let tagStateChanges = new Map(); // lowercased tag -> {addition, known, gen}

async function refreshStats() {
  try {
    const r = await fetch("/api/stats");
    const s = await r.json();
    els.statSeen.textContent = s.seen.toLocaleString();
    els.statFav.textContent = s.favorites.toLocaleString();
    els.statAdd.textContent = s.additions.toLocaleString();
    const statLocked = $("stat-locked");
    if (statLocked) statLocked.textContent = s.locked.toLocaleString();
    els.statQueries.textContent = s.queries.toLocaleString();
    els.statBlacklist.textContent = s.blacklist.toLocaleString();
    els.statExhausted.textContent = s.exhausted.toLocaleString();
    els.statPrimed.textContent = s.primed.toLocaleString();
  } catch (e) { /* ignore */ }
}

function showError(msg) {
  els.error.textContent = msg;
  els.error.hidden = false;
  els.image.hidden = true;
  els.placeholder.hidden = true;
  els.loading.hidden = true;
}

function showLoading() {
  els.loading.hidden = false;
  els.error.hidden = true;
  els.image.hidden = true;
  els.placeholder.hidden = true;
  els.meta.hidden = true;
}

// ---------- Two-step confirm ----------
// The first call arms `el` (runs `show`, adds the warn style) and returns
// false; a second call on the same element within 3s returns true. Timing
// out or clicking anywhere else reverts it via `restore`.
let armed = null;

function disarm() {
  if (!armed) return;
  const a = armed;
  armed = null;
  clearTimeout(a.timer);
  a.el.classList.remove("btn-confirm");
  a.restore();
}

function confirmStep(el, show, restore) {
  if (armed && armed.el === el) {
    disarm();
    return true;
  }
  disarm();
  show();
  el.classList.add("btn-confirm");
  armed = { el, restore, timer: setTimeout(disarm, 3000) };
  return false;
}

document.addEventListener("click", (e) => {
  if (armed && !armed.el.contains(e.target)) disarm();
}, true);

function setFavoriteState(isFavorited) {
  if (armed && armed.el === els.btnFav) disarm();
  els.btnFav.classList.remove("is-locked");
  els.btnFav.title = "Favorite (F)";
  if (isFavorited) {
    els.btnFav.classList.add("is-favorited");
    els.favLabel.textContent = "favorited";
  } else {
    els.btnFav.classList.remove("is-favorited");
    els.favLabel.textContent = "favorite";
  }
}

// Pin mode (switch in the top-right menu, remembered per browser): the
// favorite button locks/unlocks instead. Locked posts are left out of review
// lists either way -- this only changes what the button does.
const PIN_MODE_KEY = "pinMode";
let pinMode = localStorage.getItem(PIN_MODE_KEY) === "1";

/** Point the F button at favoriting or locking, showing the current post's state. */
function applyButtonMode() {
  els.btnFav.classList.toggle("btn-lock", pinMode);
  els.favBadge.hidden = !(pinMode && current && current.is_favorited);
  if (pinMode) setLockState(!!(current && current.is_locked));
  else setFavoriteState(!!(current && current.is_favorited));
}

function setPinMode(on) {
  pinMode = on;
  localStorage.setItem(PIN_MODE_KEY, on ? "1" : "0");
  els.pinMode.checked = on;
  applyButtonMode();
}

function setLockState(isLocked) {
  if (armed && armed.el === els.btnFav) disarm();
  els.btnFav.classList.remove("is-favorited");
  els.btnFav.classList.toggle("is-locked", isLocked);
  els.favLabel.textContent = isLocked ? "locked" : "lock";
  els.btnFav.title = isLocked
    ? "Unlock: include in later reviews again (F)"
    : "Lock: skip in later reviews (F)";
}

/** Same as syncCachedFavorite, for the lock state. */
function syncCachedLock(postId, locked) {
  if (current && current.id === postId) current.is_locked = locked;
  for (const p of bufferQueue) if (p && p.id === postId) p.is_locked = locked;
  const entry = reviewCache.get(postId);
  if (entry) entry.data.is_locked = locked;
}

async function toggleLock() {
  if (!current) return;
  const postId = current.id;
  const isLocked = els.btnFav.classList.contains("is-locked");
  try {
    const r = await fetch(isLocked ? "/api/unlock" : "/api/lock", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ post_id: postId }),
    });
    const data = await r.json();
    if (data.ok) {
      syncCachedLock(postId, !isLocked);
      if (pinMode && current && current.id === postId) setLockState(!isLocked);
      refreshStats();
    } else {
      console.error("Lock toggle failed:", data.reason);
    }
  } catch (e) {
    console.error(e);
  }
}

function renderTags(container, tagList, category) {
  container.innerHTML = "";
  if (!tagList.length) {
    container.innerHTML = '<span class="meta-value" style="opacity:0.5">— none —</span>';
    return;
  }
  for (const t of tagList) {
    const el = document.createElement("span");
    el.className = "tag";
    el.textContent = t.tag;
    if (t.addition) {
      // Green like other tracked tags, but still clickable to remove
      el.classList.add("known", "addition");
      el.title = `In ${category} additions — click to remove (asks to confirm)`;
      el.addEventListener("click", () => toggleAddition(el, t.tag, category));
    } else if (t.known) {
      el.classList.add("known");
      el.title = "Already tracked";
    } else {
      el.title = `Click to add to ${category} additions (click again to remove)`;
      el.addEventListener("click", () => toggleAddition(el, t.tag, category));
    }
    container.appendChild(el);
  }
}

/**
 * Chip state is baked into each post when it's fetched, so posts already
 * buffered or review-cached would show stale colors. Patch them in place.
 */
function syncCachedTagState(tag, addition, known) {
  const lower = tag.toLowerCase();
  tagStateGen++;
  tagStateChanges.set(lower, { addition, known, gen: tagStateGen });
  for (const p of bufferQueue) patchTagState(p, lower, addition, known);
  for (const entry of reviewCache.values()) patchTagState(entry.data, lower, addition, known);
}

function patchTagState(data, lower, addition, known) {
  if (!data) return;
  for (const list of [data.artists, data.characters]) {
    for (const t of list || []) {
      if (t.tag.toLowerCase() === lower) {
        t.addition = addition;
        t.known = known;
      }
    }
  }
}

/**
 * Patching the caches misses posts that were still in flight when the tag
 * changed: their JSON may have been built before the change was committed,
 * and they land in the buffer afterwards with stale chip state. So every
 * fetched post is stamped with the generation its request started at, and
 * any change recorded after that is re-applied just before rendering.
 */
function applyNewerTagState(data) {
  if (!data || data._tagGen == null) return;
  for (const [lower, c] of tagStateChanges) {
    if (c.gen > data._tagGen) patchTagState(data, lower, c.addition, c.known);
  }
  data._tagGen = tagStateGen;
}

/**
 * Mirror a favorite toggle into every cached copy of the post, so stepping
 * away and back (review cache, buffer) shows the state we just set rather
 * than the one it was fetched with.
 */
function syncCachedFavorite(postId, favorited) {
  const st = relationStatus.get(postId);
  if (st) st.favorited = favorited;  // its heart on other posts' relation links
  if (current && current.id === postId) current.is_favorited = favorited;
  for (const p of bufferQueue) if (p && p.id === postId) p.is_favorited = favorited;
  const entry = reviewCache.get(postId);
  if (entry) entry.data.is_favorited = favorited;
}

async function toggleAddition(el, tag, category) {
  const isAdded = el.classList.contains("added") || el.classList.contains("addition");
  if (el.classList.contains("known") && !isAdded) return;
  if (isAdded && !confirmStep(
    el,
    () => { el.textContent = `${tag} · remove?`; },
    () => { el.textContent = tag; },
  )) return;
  const endpoint = isAdded ? "/api/addition/remove" : "/api/addition";

  try {
    const r = await fetch(endpoint, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ tag, category }),
    });
    const data = await r.json();

    if (isAdded) {
      if (data.ok) {
        el.classList.remove("added", "addition", "known");
        if (data.known) {
          // Still tracked through some other query line
          el.classList.add("known");
          el.title = "Already tracked";
        } else {
          el.title = `Click to add to ${category} additions (click again to remove)`;
        }
        syncCachedTagState(tag, false, !!data.known);
        refreshStats();
      }
    } else {
      if (data.ok) {
        el.classList.add("added");
        syncCachedTagState(tag, true, true);
        refreshStats();
      } else if (data.reason === "already_known") {
        el.classList.add("known");
      }
    }
  } catch (e) {
    console.error(e);
  }
}

/** URL for the next post, or for a batch of up to `count` of them. */
function buildNextUrl(count = null) {
  const override = els.overrideInput.value.trim();
  const params = new URLSearchParams();
  if (override) {
    params.set("override", override);
    params.set("persist", els.overridePersist.checked ? "1" : "0");
  }
  // Exclude everything already queued or loading so we don't double-serve,
  // plus shown posts the server may not have marked seen yet.
  const exclude = new Set([...bufferQueue.map((p) => p.id), ...bufferLoading, ...markingSeen]);
  if (current && current.id) exclude.add(current.id);
  if (exclude.size) params.set("exclude", [...exclude].join(","));
  if (count) params.set("count", count);
  const qs = params.toString();
  return qs ? `/api/next?${qs}` : "/api/next";
}

/**
 * Show or hide the review counter UI based on whether we're in review mode
 * and have a list loaded.
 */
function updateReviewCounterUI() {
  updatePreloadUI();  // the look-ahead window moves with the index
  if (isReviewMode() && reviewList && reviewList.length > 0) {
    els.reviewCounter.hidden = false;
    els.reviewIndexInput.value = String(reviewIndex + 1);
    els.reviewIndexInput.max = String(reviewList.length);
    els.reviewCountTotal.textContent = String(reviewList.length);
  } else {
    els.reviewCounter.hidden = true;
  }
}

/**
 * Fetch the ordered review list from the backend, applying the current
 * override (if any) as a filter.
 */
async function loadReviewList() {
  reviewLoading = true;
  // The list is about to change, so anything preloaded against the old one
  // is at best useless and at worst wrong.
  invalidateReviewCache();
  els.reviewCountTotal.textContent = "…";
  els.reviewCounter.hidden = false;

  try {
    const override = els.overrideInput.value.trim();
    const params = new URLSearchParams();
    if (override) params.set("override", override);
    const qs = params.toString();
    const url = qs ? `/api/review/list?${qs}` : "/api/review/list";

    const r = await fetch(url);
    const data = await r.json();
    if (!r.ok) {
      reviewList = null;
      reviewIndex = 0;
      showError(data.error || "Failed to load review list.");
      els.reviewCounter.hidden = true;
      return false;
    }

    reviewList = data.ids;
    reviewIndex = 0;
    if (reviewList.length === 0) {
      let msg = override
        ? "No seen posts match that override query."
        : "No seen posts to review yet.";
      if (override && data.uncached > 0) {
        msg += ` (${data.uncached} seen posts have no cached tags yet — browse them once to enable filtering.)`;
      }
      showError(msg);
      els.reviewCounter.hidden = true;
      return false;
    }
    updateReviewCounterUI();

    // If there's an override and uncached posts exist, log it to console
    // so the user knows the filter result is partial.
    if (override && data.uncached > 0) {
      console.info(
        `Review filter: ${data.ids.length} matched, ${data.uncached} ` +
        `seen posts uncached (browse them to populate the cache).`
      );
    }
    return true;
  } finally {
    reviewLoading = false;
  }
}

function isReviewMode() {
  return els.reviewMode.checked;
}

/**
 * Tell the backend to mark a post as seen. We don't block the UI on this —
 * if it fails the post just stays unseen and might come back later, which is
 * fine. Requests go out one at a time so posts are recorded in view order.
 */
function markSeen(postId) {
  if (!postId) return;
  // The lookup skips entries that already exist, so carry favorited over:
  // from an earlier lookup, or from the post itself if it's the one shown.
  const prev = relationStatus.get(postId);
  const favorited = current && current.id === postId
    ? !!current.is_favorited
    : !!(prev && prev.favorited);
  relationStatus.set(postId, { deleted: false, seen: true, favorited });
  const body = { post_id: postId };
  if (current && current.query) body.query = current.query;
  if (current && current.from_primed) body.from_primed = true;
  markingSeen.add(postId);
  lastMarkSeen = lastMarkSeen
    .then(() => fetch("/api/seen", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(body),
    }))
    .catch((e) => console.error("mark seen failed:", e))
    .finally(() => markingSeen.delete(postId));
}

/** Fetch JSON from our API. Returns the body, or {error}. Never rejects. */
async function fetchJson(url, options) {
  try {
    const r = await fetch(url, options);
    const data = await r.json();
    return r.ok ? data : { error: data.error || "Unknown error" };
  } catch (e) {
    return { error: `Network error: ${e.message}` };
  }
}

/** Request /api/review with the given body ({post_id} or {post_ids}). */
function fetchReview(body) {
  return fetchJson("/api/review", {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(body),
  });
}

/**
 * Load the images of freshly fetched posts in parallel, calling
 * `onReady(data, img)` as each one becomes ready to render. Resolves true if
 * every post loaded, false if any image failed.
 *
 * The Image object is handed over so callers can hold a reference, which
 * keeps the decoded bitmap from being dropped before we render it.
 *
 * Relation status is warmed alongside so the parent/child rows are usually
 * complete by the time a post is shown, but nothing waits for it: the lookup
 * is rate-limited, and renderRelations() fills the rows in if it's late.
 */
async function preloadPosts(posts, tagGen, onReady) {
  fetchRelationStatus(posts.flatMap((data) => relationPostIds(data.relations)));
  const loaded = await Promise.all(posts.map(async (data) => {
    data._tagGen = tagGen;
    const img = new Image();
    const ok = await new Promise((resolve) => {
      img.onload = () => resolve(true);
      img.onerror = () => resolve(false);
      img.src = data.sample_url;
    });
    if (ok) onReady(data, img);
    return ok;
  }));
  return loaded.every(Boolean);
}

/**
 * Fetch one post and preload its image. Returns {data, img} or {error}.
 * Does NOT modify the page state — caller decides when to render.
 *
 * With a post ID: fetches that post for review mode.
 * Without: routes through /api/next with override/exclude params.
 */
async function fetchAndPreload(reviewPostId = null) {
  const tagGen = tagStateGen;
  const data = reviewPostId != null
    ? await fetchReview({ post_id: reviewPostId })
    : await fetchJson(buildNextUrl());
  if (data.error) return data;
  let result = { error: "Failed to load image." };
  await preloadPosts([data], tagGen, (_, img) => { result = { data, img }; });
  return result;
}

/**
 * Render an already-fetched post into the UI immediately.
 *
 * Marking seen happens at display time so close-the-tab behavior is correct:
 * if you see it on screen, it's seen; if you don't, it isn't.
 *
 * EXCEPT: review-mode posts are tracked in a session-scoped Set rather
 * than the persistent seen table. History posts skip marking too — they're
 * already seen and we don't want to overwrite seen_at.
 */
/**
 * Render the parent / children / pool links for a post.
 *
 * These are meta-rows in the same shape as the "post" row above them, and
 * their links are ordinary a.meta-value anchors to e621 that open in a new
 * tab — same style, same behaviour. Nothing here touches the override bar.
 *
 * Parent and children point at post permalinks (we know the exact IDs);
 * pools point at the pool page.
 */
function renderRelations(rel) {
  const box = els.relationsRows;
  box.innerHTML = "";
  if (!rel) return;

  // Parent/child rows wait for deleted/seen status so they never flash a
  // dead link or the wrong colour. Usually it's already cached (warmed at
  // preload, or from an earlier visit) and they render right away.
  const postIds = relationPostIds(rel);
  const pending = postIds.filter((id) => !relationStatus.has(id));
  if (pending.length) {
    fetchRelationStatus(pending).then((ok) => {
      if (current && current.relations === rel) buildRelationRows(rel, !ok);
    });
  }
  buildRelationRows(rel, false, pending.length > 0);
}

/**
 * Fill the relations box. `failOpen` shows parent/child links with no
 * status (the lookup failed); `skipPosts` leaves them out (still loading).
 */
function buildRelationRows(rel, failOpen, skipPosts = false) {
  const box = els.relationsRows;
  box.innerHTML = "";

  const postLink = (id) => {
    const st = relationStatus.get(id);
    if (!failOpen && (!st || st.deleted)) return null;
    return {
      text: `#${id}`,
      url: postUrl(id),
      seen: !!(st && st.seen),
      favorited: !!(st && st.favorited),
    };
  };

  const rows = [];
  if (!skipPosts) {
    const parent = rel.parent_id ? postLink(rel.parent_id) : null;
    if (parent) rows.push({ label: "parent", links: [parent] });
    const children = (rel.children || []).map(postLink).filter(Boolean);
    if (children.length) {
      rows.push({ label: children.length === 1 ? "child" : "children", links: children });
    }
  }
  if (rel.pools && rel.pools.length) {
    rows.push({
      label: rel.pools.length === 1 ? "pool" : "pools",
      links: rel.pools.map((id) => ({ text: `#${id}`, url: poolUrl(id) })),
    });
  }

  rows.forEach((row) => {
    const rowEl = document.createElement("div");
    rowEl.className = "meta-row";

    const label = document.createElement("span");
    label.className = "meta-label";
    label.textContent = row.label;
    rowEl.appendChild(label);

    const links = document.createElement("div");
    links.className = "relation-links";
    row.links.forEach((link) => {
      const a = document.createElement("a");
      a.className = "meta-value";
      if (link.seen) a.classList.add("seen");
      a.target = "_blank";
      a.rel = "noopener";
      a.href = link.url;
      a.textContent = link.text;
      if (link.favorited) {
        // Same heart as the pin-mode badge beside the post number.
        const heart = document.createElement("span");
        heart.className = "relation-fav";
        heart.textContent = " ♥";
        heart.title = "Favorited";
        a.appendChild(heart);
      }
      links.appendChild(a);
    });
    rowEl.appendChild(links);

    box.appendChild(rowEl);
  });
}

function relationPostIds(rel) {
  if (!rel) return [];
  return [rel.parent_id, ...(rel.children || [])].filter(Boolean);
}

/**
 * Look up deleted/seen status for post IDs not already in relationStatus.
 * Resolves true on success, false if the lookup failed (nothing cached, so
 * a later render retries). Never rejects.
 *
 * Each lookup can cost a rate-limited e621 request, so only one runs at a
 * time. IDs asked for meanwhile are collected into a single follow-up.
 */
function fetchRelationStatus(postIds) {
  const ids = postIds.filter((id) => !relationStatus.has(id));
  if (!ids.length) return Promise.resolve(true);
  ids.forEach((id) => relationQueue.add(id));
  if (!relationNext) {
    relationNext = relationLookup.then(() => {
      relationLookup = relationNext;
      relationNext = null;
      // The lookup that just finished may have covered some of these.
      const queued = [...relationQueue].filter((id) => !relationStatus.has(id));
      relationQueue.clear();
      return queued.length ? lookUpRelations(queued) : true;
    });
  }
  return relationNext;
}

async function lookUpRelations(ids) {
  try {
    const r = await fetch(`/api/relations/status?ids=${ids.join(",")}`);
    if (!r.ok) return false;
    const status = await r.json();
    const deleted = new Set(status.deleted || []);
    const seen = new Set(status.seen || []);
    const favorited = new Set(status.favorited || []);
    ids.forEach((id) => {
      // markSeen may have set this while the lookup ran; it knows better.
      if (relationStatus.has(id)) return;
      relationStatus.set(id, {
        deleted: deleted.has(id),
        seen: seen.has(id),
        favorited: favorited.has(id),
      });
    });
    return true;
  } catch (e) {
    console.error("relation status failed:", e);
    return false;
  }
}

function postUrl(id) {
  return `https://e621.net/posts/${id}`;
}

function poolUrl(id) {
  return `https://e621.net/pools/${id}`;
}

function renderPost(data) {
  applyNewerTagState(data);
  current = data;
  els.image.src = data.sample_url;
  els.image.hidden = false;
  els.loading.hidden = true;
  els.error.hidden = true;
  els.placeholder.hidden = true;

  els.metaQuery.textContent = data.query;
  let prefix = "";
  if (data.is_history) prefix = "↶ ";
  else if (data.is_review) prefix = "↻ ";
  const primedSuffix = data.from_primed ? "  ★ new" : "";
  els.metaLink.textContent = `${prefix}#${data.id}${primedSuffix}`;
  els.metaLink.href = data.post_url;
  renderRelations(data.relations);
  renderTags(els.tagsArtists, data.artists, "artist");
  renderTags(els.tagsCharacters, data.characters, "character");
  els.meta.hidden = false;

  applyButtonMode();

  if (data.is_review) {
    // Index navigation is managed externally; just keep the counter UI fresh
    updateReviewCounterUI();
  } else if (!data.is_history) {
    // Normal forward navigation: mark seen
    markSeen(data.id);
  }
  // History posts: don't mark — they're already seen and INSERT OR IGNORE
  // would be a no-op anyway, but the explicit branch makes intent clear.
}

/**
 * Sync the ring next to the connection indicator with how many upcoming posts
 * are ready to show. Near the end of a review list there are fewer than
 * PRELOAD_AHEAD posts left, so the ring counts against what remains.
 *
 * Red at 0 ready, amber at 1-2, green above that. Having everything that
 * remains counts as green, and a list with nothing left stays neutral.
 */
function updatePreloadUI() {
  let ready = bufferQueue.length;
  let target = PRELOAD_AHEAD;
  if (isReviewMode()) {
    const ahead = reviewList
      ? reviewList.slice(reviewIndex + 1, reviewIndex + 1 + PRELOAD_AHEAD)
      : [];
    ready = ahead.filter((id) => reviewCache.has(id)).length;
    if (reviewList) target = ahead.length;
  }
  const pct = target ? (ready / target) * 100 : 0;
  const text = `Preloaded posts: ${ready} / ${target}`;
  els.preloadFill.style.strokeDashoffset = String(100 - pct);
  els.preloadRing.classList.toggle("empty", ready === 0 && target > 0);
  els.preloadRing.classList.toggle("low", ready > 0 && ready <= 2 && ready < target);
  els.preloadRing.setAttribute("aria-label", text);
  els.preloadRingTitle.textContent = text;
}

/**
 * Top the buffer queue back up to PRELOAD_AHEAD posts.
 *
 * Everything missing is asked for in one request, then the images load in
 * parallel and each post joins the queue as soon as it's ready. Posts taken
 * meanwhile are replaced right away, without waiting for those images. The
 * requests themselves stay sequential: each excludes everything already
 * queued or loading, or the server would hand us duplicates.
 *
 * Safe to call concurrently — callers share the one in-flight pass. After
 * any failure the pass requests nothing more and ends once the images still
 * loading are done; the foreground path will surface the error if the user
 * actually gets that far.
 */
function preloadNext() {
  if (isReviewMode()) return preloadReviewAhead();
  updatePreloadUI();  // the caller may have just taken a post
  // The guard is a plain boolean, not `bufferFilling`. A pass that finds the
  // queue already full never awaits, so its `finally` would run before the
  // promise could be assigned — leaving a non-null `bufferFilling` behind and
  // permanently blocking every later pass. The flag is set before the body
  // runs, so it can't be out-ordered that way.
  if (bufferFillBusy) {
    if (!bufferFilling) bufferRefill = true;  // invalidated; start over after it
    notifyBufferChanged();  // have the running pass replace what was taken
    return bufferFilling;
  }
  bufferFillBusy = true;
  const epoch = bufferEpoch;
  const loading = bufferLoading;
  let failed = false;
  bufferFilling = (async () => {
    try {
      // If the epoch moves, the override changed mid-flight: whatever was
      // fetched under the old settings is dropped.
      while (epoch === bufferEpoch) {
        const missing = PRELOAD_AHEAD - bufferQueue.length - loading.size;
        if (missing <= 0 || failed) {
          if (!loading.size) return;
          await bufferChanged();
          continue;
        }
        const tagGen = tagStateGen;
        const batch = await fetchJson(buildNextUrl(missing));
        if (epoch !== bufferEpoch) return;
        if (batch.error) {
          failed = true;
          continue;
        }
        for (const data of batch.posts) loading.add(data.id);
        for (const data of batch.posts) {
          let ready = false;
          preloadPosts([data], tagGen, () => { ready = true; }).then(() => {
            if (epoch !== bufferEpoch) return;
            loading.delete(data.id);
            if (ready) bufferQueue.push(data);
            else failed = true;
            updatePreloadUI();
            notifyBufferChanged();
          });
        }
      }
    } finally {
      bufferFillBusy = false;
      bufferFilling = null;
      notifyBufferChanged();
      if (bufferRefill) {
        bufferRefill = false;
        preloadNext();
      }
    }
  })();
  return bufferFilling;
}

/** Resolves the next time the queue or its loading changes, or a pass ends. */
function bufferChanged() {
  return new Promise((resolve) => bufferWaiters.push(resolve));
}

function notifyBufferChanged() {
  const waiters = bufferWaiters;
  bufferWaiters = [];
  waiters.forEach((resolve) => resolve());
}

/**
 * Review mode's equivalent: keep the next PRELOAD_AHEAD entries of the
 * review list fetched and image-preloaded in `reviewCache`.
 *
 * Also keeps a couple of entries behind the cursor, so stepping back one is
 * instant too, and prunes anything outside that window to bound memory.
 */
function preloadReviewAhead() {
  if (!isReviewMode() || !reviewList || reviewList.length === 0) return;
  if (reviewFillBusy) return reviewFilling;  // see the note in preloadNext()
  reviewFillBusy = true;
  const epoch = reviewEpoch;

  reviewFilling = (async () => {
    // Dead/deleted posts never reach the cache; ask for each only once a pass.
    const tried = new Set();
    try {
      // Re-read the window each round: the cursor may have moved meanwhile.
      while (epoch === reviewEpoch) {
        const ids = reviewList
          .slice(reviewIndex + 1, reviewIndex + 1 + PRELOAD_AHEAD)
          .filter((id) => !reviewCache.has(id) && !tried.has(id));
        if (!ids.length) return;
        ids.forEach((id) => tried.add(id));
        const tagGen = tagStateGen;
        const batch = await fetchReview({ post_ids: ids });
        if (epoch !== reviewEpoch || batch.error) return;
        await preloadPosts(batch.posts, tagGen, (data, img) => {
          if (epoch !== reviewEpoch) return;   // list changed under us
          reviewCache.set(data.id, { data, img });
          updatePreloadUI();
        });
      }
    } finally {
      reviewFillBusy = false;
      reviewFilling = null;
      pruneReviewCache();
    }
  })();
  return reviewFilling;
}

/** Drop cached review posts outside the window around the cursor. */
function pruneReviewCache() {
  if (!reviewList) { reviewCache.clear(); return; }
  const keep = new Set();
  for (let i = reviewIndex - 2; i <= reviewIndex + PRELOAD_AHEAD; i++) {
    if (i >= 0 && i < reviewList.length) keep.add(reviewList[i]);
  }
  for (const id of reviewCache.keys()) {
    if (!keep.has(id)) reviewCache.delete(id);
  }
}

/**
 * In review mode, fetch and render the post at the given index.
 * Handles bounds checking and updates the counter.
 */
async function reviewGoToIndex(targetIndex) {
  if (!reviewList || reviewList.length === 0) return;
  // Clamp to valid range
  const clamped = Math.max(0, Math.min(reviewList.length - 1, targetIndex));
  reviewIndex = clamped;
  updateReviewCounterUI();

  const postId = reviewList[reviewIndex];
  const cached = reviewCache.get(postId);
  if (cached) {
    // Already fetched and image-preloaded — render with no round trip.
    renderPost(cached.data);
    refreshStats();
    preloadReviewAhead();
    return;
  }

  showLoading();
  const result = await fetchAndPreload(postId);
  if (result.error) {
    showError(result.error);
    return;
  }
  reviewCache.set(postId, { data: result.data, img: result.img });
  renderPost(result.data);
  refreshStats();
  preloadReviewAhead();
}

async function fetchNext() {
  if (busy) return;
  busy = true;
  els.btnNext.disabled = true;

  try {
    // Review mode: step forward in the index
    if (isReviewMode()) {
      if (!reviewList) {
        // List not loaded yet — load it now
        const ok = await loadReviewList();
        if (!ok) return;
        await reviewGoToIndex(0);
        return;
      }
      if (reviewIndex >= reviewList.length - 1) {
        showError("End of review list reached.");
        return;
      }
      await reviewGoToIndex(reviewIndex + 1);
      return;
    }

    // History mode: try to step forward in history first
    if (inHistory) {
      showLoading();
      const fromId = current ? current.id : "";
      const tagGen = tagStateGen;
      const r = await fetch(`/api/history_forward?from_id=${fromId}`);
      if (r.ok) {
        const data = await r.json();
        data._tagGen = tagGen;
        await Promise.all([
          new Promise((resolve) => {
            const img = new Image();
            img.onload = resolve;
            img.onerror = resolve;
            img.src = data.sample_url;
          }),
          fetchRelationStatus(relationPostIds(data.relations)),
        ]);
        renderPost(data);
        preloadNext();
        return;
      } else if (r.status === 404) {
        inHistory = false;
        // Fall through to normal next handling below
      } else {
        const err = await r.json().catch(() => ({}));
        showError(err.error || "Failed to step forward.");
        return;
      }
    }

    // Normal forward navigation: take the head of the queue if we have one
    if (bufferQueue.length) {
      renderPost(bufferQueue.shift());
      refreshStats();
      preloadNext();
      return;
    }

    if (bufferFilling) {
      showLoading();
      while (bufferFillBusy && bufferFilling && !bufferQueue.length) {
        await bufferChanged();
      }
      if (bufferQueue.length) {
        renderPost(bufferQueue.shift());
        refreshStats();
        preloadNext();
        return;
      }
    }

    showLoading();
    const result = await fetchAndPreload();
    if (result.error) {
      showError(result.error);
      return;
    }
    renderPost(result.data);
    refreshStats();
    preloadNext();
  } finally {
    busy = false;
    els.btnNext.disabled = false;
  }
}

async function goBack() {
  if (busy) return;
  busy = true;
  els.btnBack.disabled = true;

  try {
    // Review mode: step back in the index
    if (isReviewMode()) {
      if (!reviewList) {
        const ok = await loadReviewList();
        if (!ok) return;
        await reviewGoToIndex(0);
        return;
      }
      if (reviewIndex <= 0) {
        showError("Already at the beginning of the review list.");
        return;
      }
      await reviewGoToIndex(reviewIndex - 1);
      return;
    }

    // Normal mode: history-walk back through seen posts
    showLoading();
    // The server steps back from the current post's place in seen history,
    // so that has to be recorded first.
    await lastMarkSeen;
    const fromId = current ? current.id : "";
    const tagGen = tagStateGen;
    const r = await fetch(`/api/previous?from_id=${fromId}`);
    if (!r.ok) {
      const err = await r.json().catch(() => ({}));
      showError(err.error || "No earlier post in history.");
      return;
    }
    const data = await r.json();
    data._tagGen = tagGen;

    await Promise.all([
      new Promise((resolve) => {
        const img = new Image();
        img.onload = resolve;
        img.onerror = resolve;
        img.src = data.sample_url;
      }),
      fetchRelationStatus(relationPostIds(data.relations)),
    ]);

    inHistory = true;
    renderPost(data);

    // The queue stays: those posts are still the next new ones once the user
    // steps forward out of history.
    preloadNext();
  } finally {
    busy = false;
    els.btnBack.disabled = false;
  }
}

async function toggleFavorite() {
  if (pinMode) return toggleLock();
  if (!current) return;
  const isFavorited = els.btnFav.classList.contains("is-favorited");
  if (isFavorited && !confirmStep(
    els.btnFav,
    () => { els.favLabel.textContent = "unfavorite?"; },
    () => { els.favLabel.textContent = "favorited"; },
  )) return;
  const endpoint = isFavorited ? "/api/unfavorite" : "/api/favorite";
  try {
    const body = { post_id: current.id };
    const r = await fetch(endpoint, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(body),
    });
    const data = await r.json();
    if (data.ok) {
      setFavoriteState(!isFavorited);
      syncCachedFavorite(current.id, !isFavorited);
      refreshStats();
    } else {
      console.error("Favorite toggle failed:", data.reason);
    }
  } catch (e) {
    console.error(e);
  }
}

// Override input handlers — any change invalidates the buffer since it
// may have been fetched under different settings.
function invalidateBuffer() {
  bufferQueue = [];
  bufferFilling = null;
  bufferEpoch++;  // any fetch still in flight will discard its result
  bufferLoading = new Set();
  notifyBufferChanged();  // lets a pass that's waiting on images end now
  // bufferFillBusy is deliberately left alone: a pass may still be awaiting a
  // response, and starting a second one alongside it would race. It clears
  // itself, and the next navigation's fill runs then (see bufferRefill).
  updatePreloadUI();
}

/** Same, for the review-mode cache — used when the review list changes. */
function invalidateReviewCache() {
  reviewCache = new Map();
  reviewFilling = null;
  reviewEpoch++;
  updatePreloadUI();
}

function updateOverrideUI() {
  const hasOverride = els.overrideInput.value.trim().length > 0;
  els.overrideClear.hidden = !hasOverride;
  els.overrideInput.classList.toggle("active", hasOverride);
  // Persist toggle: only visible when there's an override AND not in review mode
  els.persistToggleWrap.hidden = !hasOverride || isReviewMode();
  invalidateBuffer();
}


// ---------- Tag completion ----------
//
// Completes the token under the cursor, not the whole field: the override bar
// holds a multi-tag query, so `canine wol|` should complete `wol` and leave
// `canine` alone. A leading `-` is stripped before searching and restored on
// accept, so negated tags complete too.

let suggestItems = [];
let suggestActive = -1;
let suggestDebounce = null;
let suggestAbort = null;
// Set while we're writing an accepted suggestion into the field, so the
// resulting `input` event doesn't immediately reopen the dropdown.
let suggestApplying = false;

/**
 * Locate the whitespace-delimited token containing the caret.
 * Returns {start, end, text} — `text` still carries any leading `-`.
 */
function activeToken() {
  const value = els.overrideInput.value;
  const caret = els.overrideInput.selectionStart ?? value.length;
  let start = caret;
  while (start > 0 && !/\s/.test(value[start - 1])) start--;
  let end = caret;
  while (end < value.length && !/\s/.test(value[end])) end++;
  return { start, end, text: value.slice(start, end) };
}

function closeSuggest() {
  suggestItems = [];
  suggestActive = -1;
  els.suggest.hidden = true;
  els.suggest.innerHTML = "";
  els.overrideInput.setAttribute("aria-expanded", "false");
}

/** Escape for innerHTML — tag names are e621 data, not ours to trust. */
function escapeHtml(text) {
  return text.replace(/[&<>"']/g, (ch) => ({
    "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;",
  })[ch]);
}

/** Bold the matched fragment wherever it lands inside the name. */
function highlight(name, fragment) {
  const at = fragment ? name.indexOf(fragment) : -1;
  if (at < 0) return escapeHtml(name);
  return (
    escapeHtml(name.slice(0, at)) +
    "<b>" + escapeHtml(name.slice(at, at + fragment.length)) + "</b>" +
    escapeHtml(name.slice(at + fragment.length))
  );
}

function formatCount(n) {
  if (n >= 1000000) return (n / 1000000).toFixed(1) + "m";
  if (n >= 1000) return Math.round(n / 1000) + "k";
  return String(n);
}

function renderSuggest(suggestions, fragment) {
  suggestItems = suggestions;
  suggestActive = -1;
  if (suggestions.length === 0) {
    closeSuggest();
    return;
  }

  els.suggest.innerHTML = suggestions
    .map((s, i) => {
      // Alias rows read `typed_spelling → canonical_tag`, the way e621 shows
      // them. The fragment matched the alias, not the canonical name, so the
      // highlight goes on the left half; accepting still inserts s.name.
      const label = s.alias_of
        ? `<span class="suggest-name is-alias">${highlight(s.alias_of, fragment)}</span>` +
        `<span class="suggest-arrow">→</span>` +
        `<span class="suggest-name">${escapeHtml(s.name)}</span>`
        : `<span class="suggest-name">${highlight(s.name, fragment)}</span>`;
      return (
        `<div class="suggest-item" data-index="${i}" data-cat="${s.category}" role="option">` +
        label +
        `<span class="suggest-count">${formatCount(s.post_count)}</span>` +
        `</div>`
      );
    })
    .join("");

  els.suggest.hidden = false;
  els.overrideInput.setAttribute("aria-expanded", "true");
}

function setSuggestActive(index) {
  const nodes = els.suggest.querySelectorAll(".suggest-item");
  if (nodes.length === 0) return;
  if (suggestActive >= 0) nodes[suggestActive].classList.remove("active");
  suggestActive = (index + nodes.length) % nodes.length;
  nodes[suggestActive].classList.add("active");
  nodes[suggestActive].scrollIntoView({ block: "nearest" });
}

/** Replace the token under the caret with the chosen tag, preserving `-`. */
function acceptSuggest(index) {
  const choice = suggestItems[index];
  if (!choice) return;
  const token = activeToken();
  const negated = token.text.startsWith("-");
  const value = els.overrideInput.value;
  const replacement = (negated ? "-" : "") + choice.name + " ";

  suggestApplying = true;
  els.overrideInput.value =
    value.slice(0, token.start) + replacement + value.slice(token.end);
  const caret = token.start + replacement.length;
  els.overrideInput.setSelectionRange(caret, caret);
  suggestApplying = false;

  closeSuggest();
  updateOverrideUI();
  els.overrideInput.focus();
}

async function requestSuggest() {
  const token = activeToken();
  let fragment = token.text;
  if (fragment.startsWith("-")) fragment = fragment.slice(1);

  // URLs are pasted whole and completed by nobody.
  if (!fragment || els.overrideInput.value.trim().toLowerCase().startsWith("http")) {
    closeSuggest();
    return;
  }

  // Supersede any request still in flight — out-of-order replies would
  // otherwise repopulate the list with results for an older fragment.
  if (suggestAbort) suggestAbort.abort();
  suggestAbort = new AbortController();

  try {
    const r = await fetch(
      `/api/tags/suggest?q=${encodeURIComponent(fragment)}`,
      { signal: suggestAbort.signal }
    );
    if (!r.ok) return closeSuggest();
    const data = await r.json();
    renderSuggest(data.suggestions || [], fragment.replace(/^.*:/, ""));
  } catch (e) {
    if (e.name !== "AbortError") console.error("suggest failed:", e);
  }
}

function scheduleSuggest() {
  clearTimeout(suggestDebounce);
  suggestDebounce = setTimeout(requestSuggest, 120);
}

els.suggest.addEventListener("mousedown", (e) => {
  // mousedown rather than click: the input's blur handler would close the
  // dropdown before a click ever landed.
  const item = e.target.closest(".suggest-item");
  if (!item) return;
  e.preventDefault();
  acceptSuggest(Number(item.dataset.index));
});

els.overrideInput.addEventListener("keydown", (e) => {
  if (els.suggest.hidden) {
    // Down-arrow on a non-empty token reopens without needing another edit.
    if (e.key === "ArrowDown") scheduleSuggest();
    return;
  }
  if (e.key === "ArrowDown") { e.preventDefault(); setSuggestActive(suggestActive + 1); }
  else if (e.key === "ArrowUp") { e.preventDefault(); setSuggestActive(suggestActive - 1); }
  else if (e.key === "Escape") { e.preventDefault(); closeSuggest(); }
  else if (e.key === "Tab") {
    // Tab always takes the top match, which is what makes fast typing work.
    e.preventDefault();
    acceptSuggest(suggestActive >= 0 ? suggestActive : 0);
  } else if (e.key === "Enter" && suggestActive >= 0) {
    e.preventDefault();
    acceptSuggest(suggestActive);
  }
});

els.overrideInput.addEventListener("blur", () => setTimeout(closeSuggest, 0));
els.overrideInput.addEventListener("click", scheduleSuggest);

// Debounce override changes so we don't rebuild the review list on every keystroke
let overrideDebounce = null;
els.overrideInput.addEventListener("input", () => {
  updateOverrideUI();
  if (!suggestApplying) scheduleSuggest();
  if (isReviewMode()) {
    clearTimeout(overrideDebounce);
    overrideDebounce = setTimeout(async () => {
      await loadReviewList();
      if (reviewList && reviewList.length > 0) {
        await reviewGoToIndex(0);
      }
    }, 600);
  }
});

els.overridePersist.addEventListener("change", invalidateBuffer);
els.overrideClear.addEventListener("click", async () => {
  els.overrideInput.value = "";
  closeSuggest();
  updateOverrideUI();
  if (isReviewMode()) {
    await loadReviewList();
    if (reviewList && reviewList.length > 0) {
      await reviewGoToIndex(0);
    }
  }
});

// Review mode toggle: enter = load list and jump to index 0; exit = clear state
els.reviewMode.addEventListener("change", async () => {
  invalidateBuffer();
  inHistory = false;
  updateOverrideUI(); // re-evaluate persist toggle visibility

  if (isReviewMode()) {
    const ok = await loadReviewList();
    if (ok) {
      await reviewGoToIndex(0);
    }
  } else {
    reviewList = null;
    reviewIndex = 0;
    invalidateReviewCache();
    els.reviewCounter.hidden = true;
  }
});

// Review index input: jump to entered position when committed (Enter or blur)
els.reviewIndexInput.addEventListener("change", async () => {
  if (!isReviewMode() || !reviewList) return;
  const raw = parseInt(els.reviewIndexInput.value, 10);
  if (Number.isNaN(raw)) {
    updateReviewCounterUI();  // restore display
    return;
  }
  // 1-indexed in UI, 0-indexed internally
  const target = raw - 1;
  if (busy) return;
  busy = true;
  try {
    await reviewGoToIndex(target);
  } finally {
    busy = false;
  }
});

els.reviewIndexInput.addEventListener("keydown", (e) => {
  if (e.key === "Enter") {
    e.preventDefault();
    els.reviewIndexInput.blur();  // triggers the change handler
  }
});

els.btnNext.addEventListener("click", fetchNext);
els.btnFav.addEventListener("click", toggleFavorite);
els.btnBack.addEventListener("click", goBack);

document.addEventListener("keydown", (e) => {
  if (e.target.tagName === "INPUT" || e.target.tagName === "TEXTAREA") return;
  if (e.code === "Space") { e.preventDefault(); fetchNext(); }
  else if (e.key === "f" || e.key === "F") { toggleFavorite(); }
  else if (e.key === "b" || e.key === "B") { goBack(); }
});

refreshStats();

// ---------- Top-right menu: pin mode + stats ----------
function setMenuOpen(open) {
  els.menuPanel.hidden = !open;
  els.menuBtn.setAttribute("aria-expanded", String(open));
  if (open) refreshStats();
}

els.menuBtn.addEventListener("click", () => {
  setMenuOpen(els.menuPanel.hidden);
  // Don't leave focus on the button: Space would re-click it instead of
  // going to the next post.
  els.menuBtn.blur();
});
document.addEventListener("click", (e) => {
  if (!els.menuPanel.hidden && !e.target.closest("#menu")) setMenuOpen(false);
});
document.addEventListener("keydown", (e) => {
  if (e.key === "Escape" && !els.menuPanel.hidden) setMenuOpen(false);
});
els.pinMode.addEventListener("change", () => {
  setPinMode(els.pinMode.checked);
  els.pinMode.blur();  // same reason as the menu button
});
setPinMode(pinMode);

// ---------- Force rescan button (confirm pattern) ----------
(function initRescanButton() {
  const btn = document.getElementById('btn-rescan');

  btn.addEventListener('click', async () => {
    if (!confirmStep(
      btn,
      () => { btn.textContent = 'confirm?'; },
      () => { btn.textContent = '↺'; },
    )) return;
    btn.disabled = true;
    btn.textContent = '…';
    try {
      await fetch('/api/force_rescan', { method: 'POST' });
    } catch (e) {
      console.error('Force rescan error:', e);
    } finally {
      btn.disabled = false;
      btn.textContent = '↺';
    }
  });
})();

// ---------- Connection monitor ----------
(function startConnectionMonitor() {
  const INTERVAL = 1000;
  const TIMEOUT = 3000;
  const dot = document.getElementById('conn-dot');
  const label = document.getElementById('conn-label');

  async function checkConnection() {
    try {
      const ctrl = new AbortController();
      const tid = setTimeout(() => ctrl.abort(), TIMEOUT);
      const r = await fetch('/api/ping', { cache: 'no-store', signal: ctrl.signal });
      clearTimeout(tid);
      if (r.ok) {
        const data = await r.json();
        const status = data.status ?? 'live';
        document.body.classList.remove('disconnected', 'status-busy');
        if (status === 'busy') {
          document.body.classList.add('status-busy');
          label.textContent = 'busy';
        } else {
          label.textContent = 'live';
        }
        return;
      }
    } catch (_) { }
    document.body.classList.remove('status-busy');
    document.body.classList.add('disconnected');
    label.textContent = 'dead';
  }

  setInterval(checkConnection, INTERVAL);
  checkConnection();
})();
