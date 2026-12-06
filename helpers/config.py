from pathlib import Path

# ---------- Configuration ----------

# The repository root — one level up from this package, since every data file
# (the DB, queries.txt, the CSV dumps) sits beside app.py, not beside the code.
ROOT = Path(__file__).resolve().parent.parent
DB_PATH = ROOT / "curator.db"
CREDENTIALS_FILE = ROOT / "credentials.txt"
QUERIES_FILE = ROOT / "queries.txt"
BLACKLIST_FILE = ROOT / "blacklist.txt"
ADDITIONS_ARTISTS_FILE = ROOT / "additions_artists.txt"
ADDITIONS_CHARACTERS_FILE = ROOT / "additions_characters.txt"
# Local copies of the tag exports, used instead of the network by --local-csv.
LOCAL_CSV_DIR = ROOT / "csv"

# IMPORTANT: e621 requires a descriptive User-Agent with contact info.
USER_AGENT = "e621-curator-beta/1.0 (by Vyrqel on e621)"

# Post endpoints are called with v2=true&mode=extended unconditionally and
# post objects are consumed in v2 shape (see the accessors near _v2_params).
# e621's v2 format became default in Dec 2026; legacy is removed May 2027 —
# see forum topic 63849. There is no legacy fallback path.

# e621 rate limit is 2 req/sec. We aim for 1 req/sec to stay safe.
MIN_REQUEST_INTERVAL = 1.0
_server_state = {"status": "initializing"}  # "initializing" | "scanning" | "live"

POSTS_PER_PAGE = 320  # e621 max
MAX_PRIMED_ATTEMPTS = 8
RESCAN_BATCH_TAGS = (
    20  # OR-combine up to N exhausted (artist/character) queries into one gate request
)

# Tag-cache backfill: fetch tags for locally-referenced posts (seen/favorites)
# that have no cached tags. Missing entries mostly come from posts seen
# before the tag cache existed, and from favorites synced off e621 (which only
# carry post_id + favorited_at). New browsing self-caches via
# cache_post_from_response, so this only ever has real work on the historical
# backlog and on freshly-synced favorites. Posts confirmed gone from e621 are
# purged from the db (see backfill_tag_cache). It runs as part of the
# event-driven maintenance chain (startup / post-rescan), not on a timer —
# idle passes are ~free anyway (one COUNT query, zero API calls).

# Tag data exports. e621 publishes a nightly CSV dump of its tags,
# tag_aliases and tag_implications tables, and a manifest listing every export
# with a SHA-256 checksum and the time it was generated. We poll the manifest
# (a couple of KB) and only pull a CSV when its checksum differs from the one
# we last ingested, so a no-op refresh costs one small JSON fetch instead of
# ~40 MB of gzip. The checksum doubles as download verification.
DB_EXPORT_MANIFEST = "https://e621.net/db_exports.json"
DB_EXPORT_INDEX = "https://static1.e621.net/data/db_export/"  # manual fallback
TAG_EXPORT_NAMES = ("tags", "tag_aliases", "tag_implications")
TAG_GRAPH_TIMEOUT = 900  # per-file download timeout; tags.csv.gz is ~34 MB

# Exports are stamped in the small hours and all three land together, so we
# wake 24h05m after the newest stamp we've ingested. If e621's job runs late
# the checksums still match and refresh_tag_graph returns None, so we walk a
# short retry ladder rather than sleeping another full day.
TAG_EXPORT_PERIOD = 86400 + 300  # 24h05m after the newest export stamp
TAG_EXPORT_RETRY_INTERVAL = 1800  # 30 min between retries once we're overdue
TAG_EXPORT_RETRY_ATTEMPTS = 8  # ~4h of ladder before falling back to the period

# Every connection waits this long for a lock before giving up. The default
# is 5s, which is nowhere near long enough to sit out a VACUUM — see
# run_vacuum(). This is a ceiling on how long a request can stall, not a
# target; normal contention resolves in milliseconds.
DB_BUSY_TIMEOUT = 300.0

# Tags below this post count are dropped at ingest: a tag with no posts can
# never match anything, and e621 carries a very large tail of them.
TAG_MIN_POST_COUNT = 1

# Periodic deleted-post sweeps stop after this many pages per tag.
DELETED_SWEEP_PAGE_CAP = 25  # 8000 posts; guards against a runaway walk

# Default number of tag autocomplete suggestions. static/style.css sizes the
# suggestion dropdown to fit exactly this many rows — keep the two in sync.
SUGGEST_LIMIT = 12

# ---------- Tag codec ----------
# Compact binary encoding for e621 tag dicts.
#
# Stored blob format (v4). No compression and no dictionary: tags are stored
# as their GLOBAL RANK — position in the tag store ordered by post_count
# descending, ties broken by name — so the common tags that dominate every
# post get the smallest numbers. zstd made these payloads bigger, not smaller:
# a frame header outweighs anything it can find in ~40 bytes of varints.
#   1 byte : header
#              bits 6-7 : format, 01 = v4. (A legacy v3 blob starts 0x03, so
#                         the two can never be confused.)
#              bits 3-5 : reserved, MUST be written as 0.
#              bit  2   : literals section present
#              bits 0-1 : rating — 00=s, 01=q, 10=e, 11=unknown/None.
#   if literals present:
#     varint : number of ranks that follow
#   varints (LEB128) : the post's tag ranks, sorted ascending, delta-coded
#                      (first value is the rank itself). Without literals they
#                      run to the end of the blob.
#   literals, to the end of the blob, each:
#     1 byte : category index (TAG_CATEGORIES)
#     NUL-terminated UTF-8 name
#
# Category is not stored per ranked tag: the store holds each tag's category
# and a post that disagrees with it (or a tag the store doesn't have at all,
# e.g. below TAG_MIN_POST_COUNT) goes into the literals instead, so decoding
# is lossless. Within-category order is not stored; decode sorts each list by
# name, which is the order e621 returns them in.
#
# Ranks move on every tag ingest, and a blob only decodes against the exact
# ranks it was written with. The ingest therefore re-encodes every blob in the
# same transaction that rewrites the tag store, under _tag_ranks.lock (see
# tagcodec.py) — there is no per-blob rank version to fall back on.
#
# Category membership is stored BY INDEX, not by name. NEVER reorder
# TAG_CATEGORIES — it would silently corrupt every existing blob. Any future
# change must be append-only.
#
# Second reason the order is load-bearing: it matches e621's own category
# numbering, so the integer `category` column in tags.csv indexes straight
# into this tuple with no mapping table (dragon=5=species, cbee=1=artist).
# The tags table stores that integer as-is.

TAG_CATEGORIES = (
    "general",
    "artist",
    "contributor",
    "copyright",
    "character",
    "species",
    "invalid",
    "meta",
    "lore",
)

ZSTD_LEVEL = 19
# Long-distance matching window for the whole-blob tag graph (see
# _TagGraph._pack). Level 19's default window is 8 MB (log 23); the graph
# payloads are ~2 MB today, so this buys nothing yet — it's headroom for the
# day the alias/implication exports outgrow that window. Decompression of a
# window this size needs max_window_size raised to match (see _unpack).
ZSTD_LONG_WINDOW_LOG = 27  # 128 MiB
DICT_MIN_SAMPLES = 64  # below this, training is pointless — go dictionary-less

# Dictionary size is searched, not fixed (see train_best_dict in tagcodec.py).
# Candidates double from MIN to MAX; each is trained on the samples minus a
# held-out slice and scored by projected total storage (dictionary included)
# when compressing that slice at ZSTD_LEVEL. Don't score at a faster level:
# higher levels get more out of a large dictionary, so a fast-level search
# picks sizes that are too small.
DICT_SEARCH_MIN_BYTES = 4 * 1024
DICT_SEARCH_MAX_BYTES = 1024 * 1024
DICT_HOLDOUT_FRACTION = 0.2

_BLOB_FMT_MASK = 0xC0  # header bits 6-7: blob format
_BLOB_FMT_V4 = 0x40
_BLOB_HAS_LITERALS = 0x04

# Tag cache chunk ceiling, compressed bytes (see tagchunks.py). Sized so one
# chunk fills one 4096-byte SQLite page without spilling to an overflow page:
# a table leaf cell holds at most page_size - 35 bytes of record before it
# spills, and the record header and first_post take a few of those. Revisit
# if the database page size ever changes.
TAG_CACHE_CHUNK_BYTES = 4000

# 2-bit rating codes. NEVER renumber — these are baked into stored blobs.
_RATING_BITS = {"s": 0b00, "q": 0b01, "e": 0b10}
_BITS_RATING = {0b00: "s", 0b01: "q", 0b10: "e", 0b11: None}

_RATING_MASK = 0b11

# ---------- Tag store ----------
# Chunked, zstd-compressed tag list (see _TagStore in taggraph.py).
# Packed (pre-compression) bytes per chunk. Bounds the work of one lookup
# regardless of how long the tag names in that stretch of the list are.
TAG_CHUNK_BYTES = 64 * 1024
# Decoded-chunk LRU budget, as a fraction of installed RAM (0.25% of 8 GB is
# ~20 MB). Measured as Python heap footprint of the decoded rows, which runs
# several times the packed size. The floor keeps small machines usable.
TAG_STORE_CACHE_FRACTION = 0.0025
TAG_STORE_CACHE_MIN_BYTES = 4 * 1024 * 1024

# ---------- Progress bars / downloads ----------
# right knob for a bar stepped per item.
TQDM_STEADY = {"miniters": 1, "mininterval": 0.1}

# Streaming-download read size. Doubles as the progress-bar resolution.
DOWNLOAD_CHUNK = 1 << 16  # 64 KiB
