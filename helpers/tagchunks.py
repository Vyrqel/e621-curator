"""Post tag cache storage: v4 tag blobs packed many-per-row into zstd chunks.

One row per post cost far more in SQLite bookkeeping (rowid, record header,
cell pointer, page slack) than the ~45-byte blobs themselves, and a lone blob
gives zstd nothing to work with. Packing runs of posts into chunks fixes both.

Chunk payload (uncompressed), posts in ascending post_id order:
    varint      : n, the number of posts
    n varints   : post_id deltas — the first relative to the row's
                  first_post (so always 0), each later one to its predecessor
    n varints   : byte length of each post's v4 blob
    the n v4 blobs, back to back (format in config.py)
Stored blob: one format byte (_CHUNK_FMT) then a zstd frame of the payload.

Chunks are filled until the compressed blob would pass TAG_CACHE_CHUNK_BYTES,
which is sized so one chunk fills one SQLite page without spilling to an
overflow page. Size by bytes, never by post count: a chunk that half-fills a
page wastes the other half, and that waste cost more than chunking saved.

A row is keyed by its lowest post_id, so the chunk holding a post is the row
with the greatest first_post <= that id. Writes rewrite that one chunk and
split it when it overflows. Splits leave part-filled chunks behind; the full
repack that runs with every tag ingest (reencode_all_blobs) packs them full
again.

Chunk order is storage order only. Review mode's view order lives in
seen.seen_at and is never derived from this table.

Locking: every blob inside is rank-encoded, and every write is a
read-modify-write of a chunk. Writers therefore hold _tag_ranks.lock across
the whole operation, and readers hold it across the read and the decode.
"""

import zstandard as zstd
from tqdm import tqdm

from .config import (
    _BLOB_FMT_MASK,
    _BLOB_FMT_V4,
    _BITS_RATING,
    _RATING_MASK,
    TAG_CACHE_CHUNK_BYTES,
    TAG_CATEGORIES,
    TQDM_STEADY,
    ZSTD_LEVEL,
)
from .database import db, run_vacuum
from .runtime import log
from .tagcodec import _decode_v4, _encode_v4, _get_varint, _put_varint, _tag_ranks

_CHUNK_FMT = 0x01


# ---------- Chunk codec ----------


def _payload(entries):
    """Serialize sorted [(post_id, blob), ...] to a chunk payload."""
    head = bytearray(_put_varint(len(entries)))
    lens = bytearray()
    prev = entries[0][0]
    for post_id, blob in entries:
        head += _put_varint(post_id - prev)
        lens += _put_varint(len(blob))
        prev = post_id
    return bytes(head + lens + b"".join(blob for _, blob in entries))


def _unpack(first_post, stored):
    """Stored chunk blob -> [(post_id, v4 blob), ...] in post_id order."""
    if stored[0] != _CHUNK_FMT:
        raise ValueError(f"unknown tag chunk format byte {stored[0]:#04x}")
    raw = zstd.ZstdDecompressor().decompress(stored[1:])
    n, pos = _get_varint(raw, 0)
    ids = []
    post_id = first_post
    for _ in range(n):
        delta, pos = _get_varint(raw, pos)
        post_id += delta
        ids.append(post_id)
    lens = []
    for _ in range(n):
        length, pos = _get_varint(raw, pos)
        lens.append(length)
    out = []
    for post_id, length in zip(ids, lens):
        out.append((post_id, raw[pos : pos + length]))
        pos += length
    if pos != len(raw):
        raise ValueError("tag chunk length mismatch")
    return out


def _pack(entries):
    """Greedily pack sorted entries into chunks of at most
    TAG_CACHE_CHUNK_BYTES compressed. Returns [(first_post, stored), ...].

    Each chunk takes the longest prefix of what's left that still fits,
    found by doubling then bisecting on the actual compressed size. A single
    post that overflows on its own still gets a chunk of its own.
    """
    cctx = zstd.ZstdCompressor(level=ZSTD_LEVEL)

    def build(lo, k):
        return bytes([_CHUNK_FMT]) + cctx.compress(_payload(entries[lo : lo + k]))

    out = []
    i = 0
    n = len(entries)
    guess = 64
    while i < n:
        left = n - i
        fit, best = 1, build(i, 1)
        hi = min(left, guess)
        if hi > 1:
            blob = build(i, hi)
            if len(blob) <= TAG_CACHE_CHUNK_BYTES:
                fit, best = hi, blob
        if fit == hi:
            # Grow until something overflows or nothing is left.
            while fit < left:
                hi = min(left, fit * 2)
                blob = build(i, hi)
                if len(blob) > TAG_CACHE_CHUNK_BYTES:
                    break
                fit, best = hi, blob
            else:
                hi = fit
        while hi - fit > 1:  # `fit` fits, `hi` doesn't
            mid = (fit + hi) // 2
            blob = build(i, mid)
            if len(blob) <= TAG_CACHE_CHUNK_BYTES:
                fit, best = mid, blob
            else:
                hi = mid
        out.append((entries[i][0], best))
        i += fit
        guess = fit
    return out


# ---------- Table access ----------


def _chunk_rows(conn):
    return conn.execute(
        "SELECT first_post, blob FROM post_tag_chunks ORDER BY first_post"
    ).fetchall()


def load_blobs(conn):
    """Every cached post as {post_id: v4 blob}. A chunk that won't decode is
    skipped with a warning, so its posts read as uncached."""
    out = {}
    for row in _chunk_rows(conn):
        try:
            out.update(_unpack(row["first_post"], bytes(row["blob"])))
        except Exception as e:
            log.warning(f"Tag cache: unreadable chunk at post {row['first_post']}: {e}")
    return out


def cached_ids(conn):
    """Set of post IDs that have cached tags."""
    return set(load_blobs(conn))


def stored_bytes(conn):
    return conn.execute(
        "SELECT COALESCE(SUM(length(blob)), 0) FROM post_tag_chunks"
    ).fetchone()[0]


def _chunk_key(conn, post_id):
    """first_post of the chunk that holds (or would hold) `post_id`, or None
    when the table is empty. An id below every chunk joins the first one."""
    row = conn.execute(
        "SELECT first_post FROM post_tag_chunks WHERE first_post <= ? "
        "ORDER BY first_post DESC LIMIT 1",
        (post_id,),
    ).fetchone()
    if row is None:
        row = conn.execute("SELECT MIN(first_post) AS first_post FROM post_tag_chunks").fetchone()
    return row["first_post"] if row else None


def _rewrite(conn, key, puts, drops):
    """Apply puts {post_id: blob} and drops {post_id} to the chunk at `key`
    (None = no chunk yet) and write the result back, split if it overflows."""
    entries = {}
    if key is not None:
        row = conn.execute(
            "SELECT blob FROM post_tag_chunks WHERE first_post = ?", (key,)
        ).fetchone()
        entries = dict(_unpack(key, bytes(row["blob"])))
        conn.execute("DELETE FROM post_tag_chunks WHERE first_post = ?", (key,))
    entries.update(puts)
    for post_id in drops:
        entries.pop(post_id, None)
    if entries:
        conn.executemany(
            "INSERT INTO post_tag_chunks (first_post, blob) VALUES (?, ?)",
            _pack(sorted(entries.items())),
        )


def put_blobs(conn, items):
    """Insert or replace {post_id: v4 blob}. Caller holds _tag_ranks.lock."""
    groups = {}
    for post_id, blob in items.items():
        groups.setdefault(_chunk_key(conn, post_id), {})[post_id] = blob
    for key, puts in groups.items():
        _rewrite(conn, key, puts, ())


def delete_blobs(conn, post_ids):
    """Drop cached tags for `post_ids` (absent ones are ignored). Caller holds
    _tag_ranks.lock."""
    groups = {}
    for post_id in post_ids:
        key = _chunk_key(conn, post_id)
        if key is not None:
            groups.setdefault(key, set()).add(post_id)
    for key, drops in groups.items():
        _rewrite(conn, key, {}, drops)


def replace_all(conn, items):
    """Replace the whole table with {post_id: v4 blob}, packed full.
    Returns (chunk_count, stored_bytes)."""
    packed = _pack(sorted(items.items())) if items else []
    conn.execute("DELETE FROM post_tag_chunks")
    conn.executemany(
        "INSERT INTO post_tag_chunks (first_post, blob) VALUES (?, ?)", packed
    )
    return len(packed), sum(len(b) for _, b in packed)


# ---------- Whole-cache passes ----------


def _plain_size(tags_dict):
    """Bytes the tags would take as plain strings: a flags byte, then per
    category a varint count and NUL-terminated names. The baseline the
    savings figure is quoted against (the uncompressed v3 payload)."""
    size = 1
    for cat in TAG_CATEGORIES:
        tags = tags_dict.get(cat) or []
        size += len(_put_varint(len(tags)))
        size += sum(len(t.encode("utf-8")) + 1 for t in tags)
    return size


def log_blob_stats(label, stats):
    """One log line in the same shape as the tag store's: average bytes per
    post as plain strings vs. as stored, and the percentage saved."""
    n = stats["posts"]
    if not n:
        return
    raw, new = stats["raw_bytes"], stats["stored_after"]
    log.info(
        f"{label}: {n} post(s) in {stats['chunks']} chunk(s). Avg bytes/post: "
        f"{raw / n:.1f} -> {new / n:.1f} "
        f"({(1 - new / raw) * 100:.1f}% saved vs plain strings, "
        f"total {raw} -> {new} bytes; was {stats['stored_before']} stored)"
        + (f"; dropped {stats['dropped']} undecodable" if stats["dropped"] else "")
        + "."
    )


def reencode_all_blobs(conn, old_ranks, new_ranks, transform=None, label="Tag cache"):
    """Rewrite every cached post from `old_ranks` to `new_ranks` on `conn`,
    repacking all chunks full.

    `transform`, if given, maps each decoded tags_dict before re-encoding.
    A post that won't decode is dropped: the tag cache is a cache, and the
    backfill refetches any referenced post with no cached tags. Leaving it
    would only let it decode to garbage once the ranks move under it.

    Caller holds _tag_ranks.lock and commits. Returns a stats dict for
    log_blob_stats.
    """
    stored_before = stored_bytes(conn)
    blobs = load_blobs(conn)
    items = {}
    dropped = raw_bytes = 0
    for post_id, blob in tqdm(
        blobs.items(), desc=f"{label}: re-encoding", unit="post", leave=False, **TQDM_STEADY
    ):
        try:
            tags_dict, rating = _decode_v4(blob, old_ranks)
            if transform is not None:
                tags_dict = transform(tags_dict)
            items[post_id] = _encode_v4(tags_dict, rating, new_ranks)
        except Exception as e:
            log.warning(f"{label}: dropping undecodable tags for post {post_id}: {e}")
            dropped += 1
            continue
        raw_bytes += _plain_size(tags_dict)
    chunks, stored_after = replace_all(conn, items)
    return {
        "posts": len(items),
        "dropped": dropped,
        "chunks": chunks,
        "raw_bytes": raw_bytes,
        "stored_before": stored_before,
        "stored_after": stored_after,
    }


# ---------- Migration from one-row-per-post ----------
# Before chunking, post_tags held one row per post. Its blobs were either v4
# or legacy v3: 0x03 marker, 1-byte dict flag (1 = 'dict', 0 = 'dict_old' in
# the tag_dicts table), then a zstd frame of a flags byte and, per category,
# a varint count and NUL-terminated names. Kept only to convert old
# databases; delete once none remain.


def _decode_raw_v3(raw):
    rating = _BITS_RATING[raw[0] & _RATING_MASK]
    pos = 1
    tags_dict = {}
    for cat in TAG_CATEGORIES:
        count, pos = _get_varint(raw, pos)
        tags = []
        for _ in range(count):
            end = raw.index(b"\x00", pos)
            tags.append(raw[pos:end].decode("utf-8"))
            pos = end + 1
        tags_dict[cat] = tags
    return tags_dict, rating


def _table_exists(conn, name):
    return conn.execute(
        "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?", (name,)
    ).fetchone() is not None


def migrate_tag_cache():
    """Move a pre-chunk post_tags table (v3 or v4 blobs) into
    post_tag_chunks, then drop it and tag_dicts. Idempotent; a no-op once
    post_tags is gone."""
    with _tag_ranks.lock:
        ranks = _tag_ranks.current()
        with db() as conn:
            if not _table_exists(conn, "post_tags"):
                if _table_exists(conn, "tag_dicts"):
                    conn.execute("DROP TABLE tag_dicts")
                return
            dctxs = {}
            dict_bytes = 0
            if _table_exists(conn, "tag_dicts"):
                for r in conn.execute("SELECT label, dict_blob FROM tag_dicts"):
                    dict_bytes += len(r["dict_blob"])
                    dctxs[1 if r["label"] == "dict" else 0] = zstd.ZstdDecompressor(
                        dict_data=zstd.ZstdCompressionDict(bytes(r["dict_blob"]))
                    )
            old_pages = conn.execute(
                "SELECT COUNT(*) FROM dbstat WHERE name IN "
                "(SELECT name FROM sqlite_master WHERE tbl_name IN ('post_tags', 'tag_dicts'))"
            ).fetchone()[0] if _has_dbstat(conn) else None
            rows = conn.execute("SELECT post_id, tags_blob FROM post_tags").fetchall()
            items = load_blobs(conn)  # normally empty; never discard what's there
            dropped = 0
            for r in tqdm(
                rows, desc="Tag cache: migrating to chunks", unit="post", leave=False,
                **TQDM_STEADY,
            ):
                blob = bytes(r["tags_blob"])
                try:
                    if blob[0] == 0x03:
                        dctx = dctxs.get(blob[1]) or zstd.ZstdDecompressor()
                        tags_dict, rating = _decode_raw_v3(dctx.decompress(blob[2:]))
                        blob = _encode_v4(tags_dict, rating, ranks)
                    elif blob[0] & _BLOB_FMT_MASK != _BLOB_FMT_V4:
                        raise ValueError(f"unknown tag blob header byte {blob[0]:#04x}")
                except Exception as e:
                    log.warning(f"Tag cache: dropping undecodable blob for post {r['post_id']}: {e}")
                    dropped += 1
                    continue
                items.setdefault(r["post_id"], blob)
            chunks, stored = replace_all(conn, items)
            conn.execute("DROP TABLE post_tags")
            conn.execute("DROP TABLE IF EXISTS tag_dicts")
            page_size = conn.execute("PRAGMA page_size").fetchone()[0]
    log.info(
        f"Tag cache: migrated {len(rows)} post row(s) into {chunks} chunk(s), "
        f"{stored} bytes"
        + (
            f" (the old table, its index and {dict_bytes} bytes of dictionary "
            f"took {old_pages * page_size} bytes of pages)"
            if old_pages is not None
            else ""
        )
        + (f"; dropped {dropped} undecodable" if dropped else "")
        + "."
    )
    run_vacuum()


def _has_dbstat(conn):
    try:
        conn.execute("SELECT 1 FROM dbstat LIMIT 1").fetchone()
        return True
    except Exception:
        return False
