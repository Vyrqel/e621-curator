import threading
import time

import requests

from .config import POSTS_PER_PAGE
from .database import db
from .e6api import _auth, fetch_favorites
from .posts import cache_posts_bulk
from .runtime import log, server_busy
from .tagcache import _SmoothBar, backfill_tag_cache
from .taggraph import tag_data_ready


_CACHED_FIELDS = ("id", "tags", "rating", "relationships", "pools")


def _enumerate_e621_favorites():
    """Fetch every post in the authenticated user's e621 favorites.

    Walks every page of /favorites.json, holding the results in memory;
    nothing is written here.

    Deleted posts are left out: a local favorites row for one would make the
    backfill un-favorite it on e621 (see purge_deleted_post).

    Returns {post_id: post}, with each post trimmed to the fields the caches
    need, or None if credentials are missing or any page failed. A partial
    result must never be returned, since the caller deletes every local
    favorite that isn't in it.
    """
    if not _auth():
        log.warning("Favorites sync: e621 credentials not set, skipping.")
        return None

    favorites = {}
    page = 1
    # Total is unknown up front, so the bar runs open-ended. Page sizes are
    # only a guess while in flight, so the bar runs in lag mode: it trails the
    # confirmed count by about a page and interpolates between landed pages,
    # rather than leading reality and overshooting on the short final page.
    bar = _SmoothBar(None, "Favorites sync: fetch", lag=True)
    try:
        while True:
            bar.batch_start(POSTS_PER_PAGE)
            try:
                posts = fetch_favorites(page=page)
            except requests.RequestException as e:
                log.warning(
                    f"Favorites sync: error on page {page}: {e} — "
                    f"leaving local favorites unchanged."
                )
                bar.batch_end(0)
                return None
            if not posts:
                bar.batch_end(0)
                break
            for p in posts:
                if (p.get("flags") or {}).get("deleted"):
                    continue
                favorites[p["id"]] = {k: p.get(k) for k in _CACHED_FIELDS}
            bar.batch_end(len(posts))
            page += 1
    finally:
        bar.close()

    log.info(f"Favorites sync: found {len(favorites)} favorites on e621.")
    return favorites


def sync_favorites():
    """Sync local favorites table with e621. Full replace semantics:
    - Insert any e621 favorites not in local DB
    - Delete any local favorites no longer on e621

    Collect first, write second. The listing carries full posts, so their tags
    and relations are cached too and the backfill has nothing to refetch, but
    only after the tag list is in place, in one fully packed write.
    """
    favorites = _enumerate_e621_favorites()
    if favorites is None:
        return
    e621_ids = set(favorites)

    if not tag_data_ready.is_set():
        log.info("Favorites sync: waiting for tag data before writing.")
        tag_data_ready.wait()
    if favorites:
        cache_posts_bulk(favorites.values())

    with db() as conn:
        local_rows = conn.execute("SELECT post_id FROM favorites").fetchall()
    local_ids = {r["post_id"] for r in local_rows}

    to_add = e621_ids - local_ids
    to_remove = local_ids - e621_ids

    now = int(time.time())
    with db() as conn:
        if to_add:
            conn.executemany(
                "INSERT OR IGNORE INTO favorites (post_id, favorited_at) VALUES (?, ?)",
                [(pid, now) for pid in to_add],
            )
        if to_remove:
            conn.executemany(
                "DELETE FROM favorites WHERE post_id = ?",
                [(pid,) for pid in to_remove],
            )

    log.info(
        f"Favorites sync: +{len(to_add)} added, -{len(to_remove)} removed. "
        f"Local total: {len(e621_ids)}."
    )


_maintenance_lock = threading.Lock()


def _maintenance_pass(sync_favs=True):
    """One-shot: sync favorites, then backfill tag caches, then exit.

    Strictly ordered — the backfill's uncached set is only complete once the
    favorites sync has finished adding rows, so it always runs second. The
    thread terminates when done; it is re-launched at startup, after a
    client-triggered rescan, and after each fresh tag-export ingest rather
    than sleeping on a timer. `sync_favs=False` runs the backfill alone;
    startup does this unless --sync-favorites is given.
    """
    if not _maintenance_lock.acquire(blocking=False):
        log.info("Maintenance: already running — skipping duplicate launch.")
        return
    try:
        with server_busy():
            if sync_favs:
                log.info("Favorites sync: activating.")
                try:
                    sync_favorites()
                    log.info("Favorites sync: complete.")
                except Exception as e:
                    log.error(f"Favorites sync: unhandled error: {e}")
            else:
                log.info(
                    "Favorites sync: skipped at startup (pass --sync-favorites to enable)."
                )

            log.info("Tag backfill: activating.")
            try:
                backfill_tag_cache()
                log.info("Tag backfill: complete.")
            except Exception as e:
                log.error(f"Tag backfill: unhandled error: {e}")
            log.info("Maintenance: pass finished; thread terminating.")
    finally:
        _maintenance_lock.release()


def start_maintenance(sync_favs=True):
    """Launch the favorites-sync → tag-backfill chain on its own thread."""
    t = threading.Thread(
        target=_maintenance_pass,
        kwargs={"sync_favs": sync_favs},
        daemon=True,
        name="maintenance",
    )
    t.start()
    log.info("Maintenance thread launched (favorites sync → tag backfill).")
    return t


# ---------- Routes ----------
