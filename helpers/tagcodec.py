import collections
import random
import threading
import time
from array import array

import zstandard as zstd
from tqdm import tqdm

from .config import (
    _BITS_RATING,
    _BLOB_FMT_MASK,
    _BLOB_FMT_V4,
    _BLOB_HAS_LITERALS,
    _RATING_BITS,
    _RATING_MASK,
    DICT_HOLDOUT_FRACTION,
    DICT_MIN_SAMPLES,
    DICT_SEARCH_MAX_BYTES,
    DICT_SEARCH_MIN_BYTES,
    TAG_CATEGORIES,
    TQDM_STEADY,
    ZSTD_LEVEL,
)
from .database import db, run_vacuum
from .runtime import log


def _put_varint(n):
    """LEB128-encode a non-negative int."""
    out = bytearray()
    while True:
        b = n & 0x7F
        n >>= 7
        if n:
            out.append(b | 0x80)
        else:
            out.append(b)
            return bytes(out)


def _get_varint(raw, pos):
    """Decode a LEB128 int at `pos`. Returns (value, new_pos)."""
    n = 0
    shift = 0
    while True:
        b = raw[pos]
        pos += 1
        n |= (b & 0x7F) << shift
        if not b & 0x80:
            return n, pos
        shift += 7


# ---------- Global tag ranks ----------


class _TagRanks:
    """Bidirectional map between tag names and their global frequency rank.

    Rank 0 is the tag with the highest e621 post_count, ties broken by name
    (byte order, the same order the tag store keeps). Every rank is derived
    from tag_chunks, so the map costs no storage of its own; it is rebuilt in
    memory on load and swapped wholesale after each tag ingest.

    Held as flat arrays rather than a dict of ~900k str objects, which would
    cost well over 100 MB of heap:
        names       — every tag name, UTF-8, concatenated in name order
        offsets     — names[offsets[i]:offsets[i + 1]] is name-order tag i
        cats        — category index of name-order tag i
        rank_to_pos / pos_to_rank — the permutation between the two orders
    Name -> rank is a binary search over `names`; rank -> name is two array
    lookups and a slice.
    """

    __slots__ = ("names", "offsets", "cats", "rank_to_pos", "pos_to_rank")

    def __init__(self, names, offsets, cats, rank_to_pos, pos_to_rank):
        self.names = names
        self.offsets = offsets
        self.cats = cats
        self.rank_to_pos = rank_to_pos
        self.pos_to_rank = pos_to_rank

    def __len__(self):
        return len(self.cats)

    @classmethod
    def load(cls, conn):
        """Build from tag_chunks as `conn` sees it (uncommitted rows included,
        which is what lets an ingest compute the new ranks mid-transaction)."""
        from .taggraph import _TagStore  # taggraph imports this module

        names = bytearray()
        offsets = array("I", [0])
        cats = bytearray()
        counts = array("I")
        meta = conn.execute("SELECT dict_blob FROM tag_store WHERE id = 1").fetchone()
        if meta is not None:
            blob = meta["dict_blob"]
            dctx = zstd.ZstdDecompressor(
                dict_data=zstd.ZstdCompressionDict(bytes(blob)) if blob else None
            )
            # Chunk ids are assigned in ascending name order.
            for r in conn.execute("SELECT blob FROM tag_chunks ORDER BY id"):
                for name, category, post_count in _TagStore._unpack_chunk(
                    dctx.decompress(bytes(r["blob"]))
                ):
                    names += name.encode("utf-8")
                    offsets.append(len(names))
                    cats.append(category)
                    counts.append(post_count)
        # Counting sort, descending by post_count. Walking positions in name
        # order and handing out each count's ranks in sequence keeps ties in
        # name order. Doing this with sorted(range(n), key=...) instead would
        # spike RSS by ~100 MB of transient int objects.
        n = len(counts)
        hist = collections.Counter(counts)
        next_rank = {}
        start = 0
        for count in sorted(hist, reverse=True):
            next_rank[count] = start
            start += hist[count]
        rank_to_pos = array("I", bytes(4 * n))
        pos_to_rank = array("I", bytes(4 * n))
        for pos, count in enumerate(counts):
            rank = next_rank[count]
            next_rank[count] = rank + 1
            rank_to_pos[rank] = pos
            pos_to_rank[pos] = rank
        return cls(bytes(names), offsets, bytes(cats), rank_to_pos, pos_to_rank)

    def lookup(self, name):
        """(rank, category) for an exact tag name, or None."""
        key = name.encode("utf-8")
        names, off = self.names, self.offsets
        lo, hi = 0, len(self.cats)
        while lo < hi:
            mid = (lo + hi) >> 1
            if names[off[mid] : off[mid + 1]] < key:
                lo = mid + 1
            else:
                hi = mid
        if lo < len(self.cats) and names[off[lo] : off[lo + 1]] == key:
            return self.pos_to_rank[lo], self.cats[lo]
        return None

    def name(self, rank):
        """(name, category) for a rank. IndexError if out of range."""
        pos = self.rank_to_pos[rank]
        return (
            self.names[self.offsets[pos] : self.offsets[pos + 1]].decode("utf-8"),
            self.cats[pos],
        )


class _TagRankManager:
    """Owns the live _TagRanks and the lock that keeps blobs and ranks in step.

    Every blob in post_tags is encoded against exactly the ranks of the
    committed tag store. Anything that reads blobs and decodes them, or
    encodes and writes them, must hold `lock` across BOTH the database access
    and the codec call — otherwise a tag ingest could commit re-encoded blobs
    between the two and the stale side would silently decode to the wrong
    tags. The ingest holds the same lock from its first write to tag_chunks
    until the new ranks are installed.
    """

    def __init__(self):
        self.lock = threading.RLock()
        self._ranks = None

    def current(self):
        with self.lock:
            if self._ranks is None:
                t0 = time.time()
                with db() as conn:
                    self._ranks = _TagRanks.load(conn)
                log.info(
                    f"Tag ranks: loaded {len(self._ranks)} ranks in "
                    f"{time.time() - t0:.1f}s."
                )
            return self._ranks

    def install(self, ranks):
        with self.lock:
            self._ranks = ranks


_tag_ranks = _TagRankManager()


# ---------- Blob format v4 ----------


def _encode_v4(tags_dict, rating, ranks):
    """Serialize tag dict + rating against `ranks`. See config.py for layout."""
    ids = []
    literals = []
    for ci, cat in enumerate(TAG_CATEGORIES):
        for tag in tags_dict.get(cat) or []:
            hit = ranks.lookup(tag)
            if hit is not None and hit[1] == ci:
                ids.append(hit[0])
            else:
                # Unknown to the store, or the post disagrees with the store
                # about its category: spell it out so nothing is lost.
                literals.append((ci, tag))
    ids.sort()
    header = _BLOB_FMT_V4 | _RATING_BITS.get((rating or "")[:1], 0b11)
    parts = [b""]
    if literals:
        header |= _BLOB_HAS_LITERALS
        parts.append(_put_varint(len(ids)))
    prev = 0
    for i in ids:
        parts.append(_put_varint(i - prev))
        prev = i
    for ci, tag in literals:
        parts.append(bytes([ci]) + tag.encode("utf-8") + b"\x00")
    parts[0] = bytes([header])
    return b"".join(parts)


def _decode_v4(blob, ranks):
    """Parse a v4 blob against `ranks` back to (tags_dict, rating)."""
    header = blob[0]
    if header & _BLOB_FMT_MASK != _BLOB_FMT_V4:
        raise ValueError(f"unknown tag blob header byte {header:#04x}")
    rating = _BITS_RATING[header & _RATING_MASK]
    lists = [[] for _ in TAG_CATEGORIES]
    pos = 1
    end = len(blob)
    n_ids = None
    if header & _BLOB_HAS_LITERALS:
        n_ids, pos = _get_varint(blob, pos)
    rank = 0
    read = 0
    while pos < end and (n_ids is None or read < n_ids):
        delta, pos = _get_varint(blob, pos)
        rank += delta
        read += 1
        name, ci = ranks.name(rank)
        lists[ci].append(name)
    if n_ids is not None:
        if read != n_ids:
            raise ValueError("truncated tag blob")
        while pos < end:
            ci = blob[pos]
            stop = blob.index(b"\x00", pos + 1)
            lists[ci].append(blob[pos + 1 : stop].decode("utf-8"))
            pos = stop + 1
    # Ranks carry no within-category order; e621's is alphabetical.
    return {cat: sorted(lists[ci]) for ci, cat in enumerate(TAG_CATEGORIES)}, rating


def encode_tags(tags_dict, rating):
    """Encode e621 tag dict + rating to a compact blob. Caller holds
    _tag_ranks.lock across this and the write that stores the result."""
    return _encode_v4(tags_dict, rating, _tag_ranks.current())


def decode_tags(blob):
    """Decode a stored blob to (tags_dict, rating). Caller holds
    _tag_ranks.lock across this and the read that fetched the blob."""
    return _decode_v4(bytes(blob), _tag_ranks.current())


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
    raw, new = stats["raw_bytes"], stats["bytes_after"]
    log.info(
        f"{label}: {n} blob(s). Avg bytes/post: {raw / n:.1f} -> {new / n:.1f} "
        f"({(1 - new / raw) * 100:.1f}% saved vs plain strings, "
        f"total {raw} -> {new} bytes; was {stats['bytes_before']} stored)"
        + (f"; dropped {stats['dropped']} undecodable" if stats["dropped"] else "")
        + "."
    )


def reencode_all_blobs(conn, old_ranks, new_ranks, transform=None, label="Tag cache"):
    """Rewrite every post_tags blob from `old_ranks` to `new_ranks` on `conn`.

    `transform`, if given, maps each decoded tags_dict before re-encoding.
    A blob that won't decode is deleted: the tag cache is a cache, and the
    backfill refetches any referenced post that has no row. Leaving it would
    only let it decode to garbage once the ranks move under it.

    Caller holds _tag_ranks.lock and commits. Returns a stats dict for
    log_blob_stats: posts, dropped, bytes_before, bytes_after, raw_bytes.
    """
    rows = conn.execute("SELECT post_id, tags_blob FROM post_tags").fetchall()
    updates, dead = [], []
    old_bytes = new_bytes = raw_bytes = 0
    for r in tqdm(
        rows, desc=f"{label}: re-encoding blobs", unit="blob", leave=False, **TQDM_STEADY
    ):
        blob = bytes(r["tags_blob"])
        old_bytes += len(blob)
        try:
            tags_dict, rating = _decode_v4(blob, old_ranks)
            if transform is not None:
                tags_dict = transform(tags_dict)
            new = _encode_v4(tags_dict, rating, new_ranks)
        except Exception as e:
            log.warning(f"{label}: dropping undecodable blob for post {r['post_id']}: {e}")
            dead.append((r["post_id"],))
            continue
        new_bytes += len(new)
        raw_bytes += _plain_size(tags_dict)
        if new != blob:
            updates.append((new, r["post_id"]))
    conn.executemany("UPDATE post_tags SET tags_blob = ? WHERE post_id = ?", updates)
    conn.executemany("DELETE FROM post_tags WHERE post_id = ?", dead)
    return {
        "posts": len(rows) - len(dead),
        "dropped": len(dead),
        "bytes_before": old_bytes,
        "bytes_after": new_bytes,
        "raw_bytes": raw_bytes,
    }


# ---------- Legacy v3 migration ----------
# v3 blobs were: 0x03 marker, 1-byte dict flag (1 = 'dict', 0 = 'dict_old'
# in the now-dropped tag_dicts table), then a zstd frame of: flags byte,
# then per category a varint count and NUL-terminated names. Kept only to
# convert databases written before v4; delete once none remain.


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


def migrate_v3_blobs():
    """Convert any v3 blobs to v4 and drop tag_dicts. Idempotent; a no-op
    once tag_dicts is gone."""
    with _tag_ranks.lock:
        ranks = _tag_ranks.current()
        with db() as conn:
            if not conn.execute(
                "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'tag_dicts'"
            ).fetchone():
                return
            dctxs = {
                1 if r["label"] == "dict" else 0: zstd.ZstdDecompressor(
                    dict_data=zstd.ZstdCompressionDict(bytes(r["dict_blob"]))
                )
                for r in conn.execute("SELECT label, dict_blob FROM tag_dicts")
            }
            rows = conn.execute(
                "SELECT post_id, tags_blob FROM post_tags WHERE substr(tags_blob, 1, 1) = X'03'"
            ).fetchall()
            updates, dead = [], []
            old_bytes = new_bytes = 0
            for r in tqdm(
                rows, desc="Tag cache: migrating v3 blobs", unit="blob", leave=False,
                **TQDM_STEADY,
            ):
                blob = bytes(r["tags_blob"])
                old_bytes += len(blob)
                try:
                    dctx = dctxs.get(blob[1]) or zstd.ZstdDecompressor()
                    tags_dict, rating = _decode_raw_v3(dctx.decompress(blob[2:]))
                    new = _encode_v4(tags_dict, rating, ranks)
                except Exception as e:
                    log.warning(f"Tag cache: dropping undecodable v3 blob for post {r['post_id']}: {e}")
                    dead.append((r["post_id"],))
                    continue
                new_bytes += len(new)
                updates.append((new, r["post_id"]))
            dict_bytes = conn.execute(
                "SELECT COALESCE(SUM(length(dict_blob)), 0) FROM tag_dicts"
            ).fetchone()[0]
            conn.executemany("UPDATE post_tags SET tags_blob = ? WHERE post_id = ?", updates)
            conn.executemany("DELETE FROM post_tags WHERE post_id = ?", dead)
            conn.execute("DROP TABLE tag_dicts")
    log.info(
        f"Tag cache: migrated {len(updates)} v3 blob(s) to v4"
        + (f", dropped {len(dead)} undecodable" if dead else "")
        + f"; {old_bytes + dict_bytes} -> {new_bytes} bytes, "
        f"{(1 - new_bytes / max(old_bytes + dict_bytes, 1)) * 100:.1f}% smaller "
        f"(old side incl. the {dict_bytes}-byte dictionary, now dropped)."
    )
    if rows:
        run_vacuum()


def train_best_dict(samples, label):
    """Train a zstd dictionary sized to minimize total storage for `samples`.

    Each sample is compressed on its own, as it is stored. Candidate sizes
    double from DICT_SEARCH_MIN_BYTES, capped by DICT_SEARCH_MAX_BYTES and by
    a tenth of the training bytes (zstd's own guidance is ~100x). Every
    candidate is trained without the held-out slice and scored as

        dict bytes + held-out compressed bytes scaled to the full corpus

    so a dictionary only wins if it pays for itself. Scoring against samples
    the dictionary never saw is what stops the search from rewarding a
    dictionary that simply memorized its input. "No dictionary" competes too.

    The search stops once two sizes in a row fail to improve. The winning
    size is retrained on every sample. Returns a ZstdCompressionDict, or None
    to go dictionary-less.
    """
    if len(samples) < DICT_MIN_SAMPLES:
        log.info(
            f"{label}: only {len(samples)} sample(s) "
            f"(< {DICT_MIN_SAMPLES}), going dictionary-less."
        )
        return None

    order = list(range(len(samples)))
    random.Random(0).shuffle(order)
    n_hold = max(1, int(len(samples) * DICT_HOLDOUT_FRACTION))
    holdout = [samples[i] for i in order[:n_hold]]
    train = [samples[i] for i in order[n_hold:]]
    total_bytes = sum(len(s) for s in samples)
    hold_bytes = sum(len(s) for s in holdout)
    scale = total_bytes / hold_bytes

    def _score(cdict):
        cctx = zstd.ZstdCompressor(level=ZSTD_LEVEL, dict_data=cdict)
        packed = sum(len(cctx.compress(s)) for s in holdout)
        dict_bytes = len(cdict.as_bytes()) if cdict else 0
        return dict_bytes + packed * scale

    best_size, best_cost = 0, _score(None)
    baseline = best_cost
    cap = min(DICT_SEARCH_MAX_BYTES, sum(len(s) for s in train) // 10)
    size = DICT_SEARCH_MIN_BYTES
    misses = 0
    tried = []
    # The search is the slow step and the size count isn't fixed (it stops
    # early on two misses), so the bar's total is only the upper bound.
    n_sizes = 0
    probe = size
    while probe <= cap:
        n_sizes += 1
        probe *= 2
    with tqdm(
        total=n_sizes,
        desc=f"{label}: searching dictionary sizes",
        unit="size",
        leave=False,
        **TQDM_STEADY,
    ) as bar:
        while size <= cap and misses < 2:
            bar.set_postfix_str(f"training {size // 1024}K")
            try:
                cost = _score(zstd.train_dictionary(size, train))
            except zstd.ZstdError:
                break  # too little data for this size; larger won't train either
            tried.append(f"{size // 1024}K={cost / 1e6:.2f}MB")
            if cost < best_cost:
                best_size, best_cost, misses = size, cost, 0
            else:
                misses += 1
            size *= 2
            bar.update()

    log.info(
        f"{label}: dictionary search over {len(samples)} sample(s): "
        f"none={baseline / 1e6:.2f}MB, {', '.join(tried) or 'no sizes trainable'}."
    )
    if not best_size:
        log.info(f"{label}: no dictionary beats dictionary-less; going without.")
        return None
    log.info(f"{label}: retraining {best_size // 1024}K dictionary on all samples.")
    try:
        cdict = zstd.train_dictionary(best_size, samples)
    except zstd.ZstdError as e:
        log.warning(f"{label}: dictionary training failed ({e}); going without.")
        return None
    log.info(
        f"{label}: chose {len(cdict.as_bytes())}-byte dictionary "
        f"(projected {(1 - best_cost / baseline) * 100:.1f}% smaller than none)."
    )
    return cdict
