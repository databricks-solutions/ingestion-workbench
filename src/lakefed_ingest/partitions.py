"""Size-bounded partition planning for the partitioned seed.

Strategy (kept from the accelerator's original Python partitioning, ``main.py``
``get_partition_list`` & friends, which the production ``generate_partition_list`` UDTF also
mirrors): bound each partition's SIZE with ``partition_size_mb`` rather than tying the partition
count to cluster cores. A large table therefore yields many small range queries, which the seed
runs N at a time through the same thread pool + FAIR scheduler-pool engine as the sweep
(``parallel.run_parallel``) at a configurable degree of concurrency. This is deliberately NOT
Spark's native JDBC partitioning (``numPartitions`` there also caps concurrency at the core count).

Partition math is derived from Spark's JDBC partitioning
(JDBCRelation.columnPartition): ``stride = int(upper / N - lower / N)``; the first partition also
takes NULLs (``< ub OR col IS NULL``) and the last is open-ended (``>= lb``), so every row lands in
exactly one partition even if the bounds are stale. Numeric, date, and datetime columns are
supported (date/datetime via UTC epoch seconds).

String columns (SQL Server char / varchar / nchar / nvarchar, and uniqueidentifier) have no stride:
their order is the column's collation, which Python can't reproduce. So the SOURCE orders them: a
small page sample of the table (``TABLESAMPLE``) is split into tiles by ``NTILE`` over the column,
and each tile's first key becomes a boundary (``string_boundaries``). The ranges are then
``< b1 or is null``, ``>= b1 and < b2``, ..., ``>= bk``, compared by the source in the column's own
collation. Two things keep that exactly-once:

* the boundaries are non-decreasing in the column's order (the source sorted them into tiles; they're
  read back in tile order; Python never sorts strings), so the ranges can't overlap or leave gaps,
  whatever the sample was; a stale or skewed sample changes only how even the partitions are;
* a boundary is used only if its literal means exactly the value the source sent: printable ASCII
  (``exact_string_literal``), which every SQL Server code page and UTF-8 collation encodes the same.
  A key with any other character is skipped as a boundary (the tile's next candidate is tried); it
  still lands in its range like every other row.

Dialect-specific SQL (quoting, literals, size/bounds queries) comes from ``source_adapters``.
Pure Python — no Spark/dbutils imports — so it is unit-tested off-cluster.
"""

from __future__ import annotations

from datetime import date, datetime, timezone
from decimal import Decimal
from typing import List, Optional


def num_partitions_for(table_size_mb, partition_size_mb) -> int:
    """Number of partitions for a table: ``max(table_size_mb / partition_size_mb, 2)`` (same
    formula as the production ``generate_partitions.sql``)."""
    size = float(table_size_mb or 0)
    per = float(partition_size_mb)
    if per <= 0:
        raise ValueError("partition_size_mb must be > 0")
    return max(int(size / per), 2)


def table_size_mb_query(src_schema: str, src_table: str, adapter=None) -> str:
    """Query returning one row ``table_size_mb`` for the table (data + indexes), in the source's
    dialect (``adapter``, default SQL Server — the original ``_get_table_size_sqlserver``)."""
    return _adapter(adapter).table_size_mb_query(src_schema, src_table)


def bounds_query(src_schema: str, src_table: str, partition_col: str, adapter=None) -> str:
    """Query returning one row ``(lb, ub)`` = MIN/MAX of the partition column."""
    return _adapter(adapter).bounds_query(src_schema, src_table, partition_col)


def _adapter(adapter):
    if adapter is not None:
        return adapter
    import source_adapters
    return source_adapters.get_adapter(source_adapters.SQLSERVER)


def get_internal_bound_value(bound_value) -> int:
    """Numeric representation of a bound value for the stride calculation."""
    if isinstance(bound_value, bool):
        raise ValueError(f"Unsupported data type: {type(bound_value)}")
    if isinstance(bound_value, (int, float, Decimal)):
        return int(bound_value)
    if isinstance(bound_value, datetime):  # check datetime before date (datetime is a date)
        return int(bound_value.replace(tzinfo=timezone.utc).timestamp())
    if isinstance(bound_value, date):
        dt = datetime(year=bound_value.year, month=bound_value.month, day=bound_value.day)
        return int(dt.replace(tzinfo=timezone.utc).timestamp())
    raise ValueError(
        f"Unsupported data type: {type(bound_value)}. Only numeric, date, and datetime are supported"
    )


def bound_value_to_str(bound_value: int, bound_value_orig, adapter=None) -> str:
    """Render an internal (int) bound back to a SQL literal of the original column type."""
    return _adapter(adapter).render_bound(bound_value, bound_value_orig)


def get_partition_list(partition_col: str, lower_bound, upper_bound, num_partitions: int,
                       adapter=None) -> List[dict]:
    """WHERE clauses for ``num_partitions`` partitions that together cover every row exactly once.

    Faithful port of the original ``get_partition_list`` (Spark-JDBC-derived stride; NULLs in the
    first partition). The column is quoted and bounds rendered in the source's dialect (``adapter``,
    default SQL Server: ``[col]`` and plain string date/datetime literals). Returns
    ``[{"id": i, "where_clause": "..."}]``.
    """
    if type(lower_bound) is not type(upper_bound):
        raise TypeError(
            f"Bound values must have the same type. Lower bound: {type(lower_bound)}, "
            f"Upper bound: {type(upper_bound)}"
        )
    num_partitions = int(num_partitions)
    if num_partitions < 1:
        raise ValueError("num_partitions must be >= 1")
    dialect = _adapter(adapter)
    lower_bound_orig = lower_bound
    lower = get_internal_bound_value(lower_bound)
    upper = get_internal_bound_value(upper_bound)

    if num_partitions == 1:
        return [{"id": 0, "where_clause": "1=1"}]

    stride = int(upper / num_partitions - lower / num_partitions)
    literals = [dialect.render_bound(lower + i * stride, lower_bound_orig) for i in range(1, num_partitions)]
    return range_partitions(dialect.quote_ident(partition_col), literals)


def range_partitions(col: str, literals: List[str]) -> List[dict]:
    """``k`` boundary literals (non-decreasing in the source's order) -> ``k + 1`` WHERE clauses on the
    quoted column ``col``: ``< b1 or is null``, ``>= b1 and < b2``, ..., ``>= bk``. Each non-NULL value
    is in exactly one of them (the one whose range holds it), NULL only in the first. No literals: one
    partition, everything."""
    if not literals:
        return [{"id": 0, "where_clause": "1=1"}]
    out = []
    for i in range(len(literals) + 1):
        lb = f"{col} >= {literals[i - 1]}" if i > 0 else None
        ub = f"{col} < {literals[i]}" if i < len(literals) else None
        if ub is None:
            where = lb
        elif lb is None:
            where = f"{ub} or {col} is null"
        else:
            where = f"{lb} and {ub}"
        out.append({"id": i, "where_clause": where})
    return out


def effective_num_partitions(lower_bound, upper_bound, num_partitions: int) -> int:
    """Clamp the partition count to the bound range, as Spark's JDBC partitioning does: when the
    column spans fewer distinct steps than ``num_partitions`` the stride would be 0 and all rows
    would land in the last partition. Never below 1."""
    span = get_internal_bound_value(upper_bound) - get_internal_bound_value(lower_bound)
    return max(1, min(int(num_partitions), span)) if span > 0 else 1


# ---- does a range read seek? -----------------------------------------------------------------------------
def range_read_access(info) -> tuple:
    """``(ok, why)`` for a partitioned seed's column, from the source's metadata row (``partition_column_query``):
    whether a range read on it reads only its own rows. True when the column leads the clustered index, or is
    the column the table is partitioned on (the source skips the other partitions). Otherwise each partition
    may scan the whole table, so N partitions read it N times: a clustered columnstore (not verified), a column
    that leads only a nonclustered index (a big range is read by a scan anyway), or one with no index. The
    same for every column type: the type decides only how the boundaries are found."""
    def flag(name):
        return bool(int(info[name] or 0))
    if flag("clustered_lead"):
        return True, "leads the clustered index"
    if flag("partitioning"):
        return True, "is the table's partitioning column"
    if flag("columnstore"):
        return False, "is on a clustered columnstore table (range reads may scan it)"
    if flag("index_lead"):
        return False, "leads only a nonclustered index (each partition may scan the table)"
    return False, "has no index (each partition scans the table)"


# ---- string partition columns ------------------------------------------------------------------------
# Candidate keys the sample returns per boundary: the first that ``exact_string_literal`` accepts is used.
STRING_SAMPLE_WINDOW = 8
# At most this many text-column partitions: the sample brings (partitions x window) keys back to the driver.
STRING_MAX_PARTITIONS = 10_000
# Pages the sample reads: this many per partition, at least SAMPLE_MIN_PAGES (8 KB pages: 1024 = 8 MB).
# Only how even the partitions are depends on it, never which rows they get.
SAMPLE_PAGES_PER_PARTITION = 32
SAMPLE_MIN_PAGES = 1024
# A sample that gives fewer boundaries than this share of the partitions asked for is taken once more, this
# many times larger (a page sample of a few pages can come back short or empty).
SAMPLE_SHORT_SHARE, SAMPLE_GROWTH = 0.5, 10


def is_string_bound(value) -> bool:
    return isinstance(value, str)


def sample_percent(table_size_mb, num_partitions: int) -> float:
    """Percent of the table's pages to sample for ``num_partitions`` string boundaries; 100 = the whole
    table (no TABLESAMPLE)."""
    pages = float(table_size_mb or 0) * 128          # 8 KB pages
    want = max(SAMPLE_MIN_PAGES, int(num_partitions) * SAMPLE_PAGES_PER_PARTITION)
    if pages <= want:
        return 100.0
    return max(round(100.0 * want / pages, 6), 0.000001)


def exact_string_literal(value) -> bool:
    """Whether ``value`` can be written back as a plain ``'...'`` literal that means exactly the key the
    source sent: printable ASCII only (space to ``~``). Those characters have the same bytes in every
    SQL Server code page and in UTF-8, and convert to nchar / nvarchar / uniqueidentifier unchanged, so
    the literal compares in the column's collation exactly as the key itself. Anything else (accents,
    other scripts, control characters) could change on the way back: never a boundary."""
    return isinstance(value, str) and all(" " <= ch <= "~" for ch in value)


def string_boundaries(rows) -> List[str]:
    """Boundaries from the sample query's rows ``(tile, pos, key)``: for each tile, in tile order, the
    first key (by ``pos``) that ``exact_string_literal`` accepts; a tile with none gives no boundary, and
    a boundary equal to the one before it is dropped. Tiles and positions are the source's own order of
    the column, so the result is non-decreasing in its collation (sorted on integers here, never on the
    strings)."""
    first = {}
    for tile, pos, key in sorted(((int(t), int(p), k) for t, p, k in rows), key=lambda r: (r[0], r[1])):
        if tile not in first and exact_string_literal(key):
            first[tile] = key
    out: List[str] = []
    for tile in sorted(first):
        if not out or out[-1] != first[tile]:
            out.append(first[tile])
    return out


def string_partition_list(partition_col: str, boundaries: List[str], adapter=None) -> List[dict]:
    """Range WHERE clauses for string ``boundaries`` (from ``string_boundaries``), in the source's dialect."""
    dialect = _adapter(adapter)
    bad = [b for b in boundaries if not exact_string_literal(b)]
    if bad:
        raise ValueError(f"string partition boundary {bad[0]!r} is not printable ASCII")
    return range_partitions(dialect.quote_ident(partition_col), [dialect.string_literal(b) for b in boundaries])


# ---- change sets (split_changes_mb) ------------------------------------------------------------
# A later load (a Change Tracking increment of a load_partitioned table) splits by its own change list, read once
# (ct_engine.change_list_read): the changed keys, their operation and version, never the base rows. From that list,
# in Spark, come the count, the key range and part boundaries at equal numbers of changed keys; then each part's base
# rows are fetched as a key range (when its changes are dense) or by their keys (when sparse). These pure helpers
# make those decisions; ct_engine runs them.
DEFAULT_PART_MB = 2048   # the operations app's DEFAULT_PARTITION_SIZE_MB, used when a row sets no partition_size_mb
# At most this many parts. Each part is one source connection at a time, a Spark job and a staging commit; past
# what one source serves at once more parts only add those. 32 is the repo's figure for reads against sources at
# once (discover_workers, check_parallelism). Past it the parts widen instead.
MAX_CHANGE_PARTS = 32
# A part is fetched as a key range when at least this share of the rows in its range changed; below it, by its keys.
# A range read costs about a page per rows-per-page rows read, changed or not; a key read about the index depth (3
# to 4 pages) per changed row. For rows of a few hundred bytes the two meet near 1 to 2% changed; 5% leaves room
# for wide rows (fewer rows per page) and for the cost of compiling key-list queries. The lab is to tune it.
DENSITY_FLOOR = 0.05
# Up to this many changed keys are fetched by key without first counting the target's rows per part (or sizing the
# change set): a handful of key-list queries cost less than the counts.
KEY_LIST_DIRECT = 10_000
KEY_LIST_CHUNK = 1_000   # keys per key-list query (one IN list, or one OR of key matches for a composite key)
KEY_LIST_BATCH = 50      # key-list queries read one after another into one staging commit
# A part fetched by key holds at most this many keys: its keys come to the driver to be written into the queries, so a
# larger part is cut into more parts (by hash), which run at once like any others (at most parallelism at a time).
# Key-list parts are not under MAX_CHANGE_PARTS: that cap is for range reads, which each cost a source connection's
# scan of its range; a key-list part costs its own keys only.
KEY_LIST_MAX_PER_PART = 50_000
RANGE, KEYS = "range", "keys"


def change_parts_wanted(fetch_rows: int, bytes_per_row: Optional[float], threshold_mb: float,
                        part_mb: Optional[float]) -> tuple:
    """(parts, estimate MB) for a change list of ``fetch_rows`` rows to fetch (its inserts and updates; a delete
    needs no base row). The estimate is those rows times ``bytes_per_row`` (the target's own: its files' size over
    its rows), None when that is unknown. Under ``threshold_mb`` (or no estimate, or splitting off) it is one part;
    from it, parts of about ``part_mb`` (2,048 when unset), at least 2, at most ``MAX_CHANGE_PARTS``, and never more
    than there are rows."""
    if not fetch_rows or fetch_rows <= 0:
        return 0, 0.0 if bytes_per_row else None
    estimate = float(fetch_rows) * float(bytes_per_row) / 1048576.0 if bytes_per_row else None
    if not threshold_mb or threshold_mb <= 0 or estimate is None or estimate < threshold_mb:
        return 1, estimate
    per = float(part_mb or DEFAULT_PART_MB)
    if per <= 0:
        raise ValueError("partition_size_mb must be > 0")
    return int(min(MAX_CHANGE_PARTS, int(fetch_rows), max(2, -(-estimate // per)))), estimate


def change_ranges(lo, hi, cuts) -> List[tuple]:
    """The parts' key ranges over the changed keys ``lo`` .. ``hi`` (inclusive), cut at ``cuts`` (changed keys at
    equal steps through the list, e.g. Spark's ``percentile_approx``): [(start, end, last)], each covering
    ``start <= key < end``, the last ``start <= key <= end``. Cuts outside (lo, hi] or repeated are dropped, so
    together the ranges cover every changed key once."""
    points = sorted({c for c in (cuts or []) if c is not None and lo < c <= hi})
    edges = [lo] + points
    out = []
    for i, start in enumerate(edges):
        last = i == len(edges) - 1
        out.append((start, hi if last else edges[i + 1], last))
    return out


def fetch_hows(changed: List[int], stored: Optional[List[Optional[int]]], floor: float = DENSITY_FLOOR) -> List[str]:
    """How each part's base rows are fetched: ``RANGE`` (one range read with a seek, unchanged rows in it read too)
    when its changed rows are at least ``floor`` of the target's rows in its range (``stored``), else ``KEYS``
    (only the changed rows, by key). With no counts (``stored`` None), by key. A part with no target rows counted
    is all new rows: a range."""
    if stored is None:
        return [KEYS] * len(changed)
    out = []
    for n, rows in zip(changed, stored):
        dense = not rows or n / float(rows) >= floor
        out.append(RANGE if dense else KEYS)
    return out


def key_list_parts(keys: int) -> int:
    """How many parts ``keys`` keys fetched by key take, about ``KEY_LIST_MAX_PER_PART`` each (cut by hash, so a
    part can hold a little more)."""
    return max(1, -(-int(keys) // KEY_LIST_MAX_PER_PART))


def size_text(mb: float) -> str:
    """A size for the run page: GB with one decimal from 1 GB up, else MB."""
    return f"{mb / 1024:,.1f} GB" if mb >= 1024 else f"{mb:,.0f} MB"


def seed_split_basis(table_mb, parts: int, column: str) -> str:
    """Why a partitioned first load has its parts, for the run page: '24.0 GB table: 12 parts on OrderID'."""
    return f"{size_text(float(table_mb or 0))} table: {int(parts)} parts on {column}"


def change_split_basis(changed: int, deleted: int, estimate_mb: Optional[float], column: str, hows: List[str]) -> str:
    """How a change list was fetched, for the run page: '3,104,227 changed rows (1,200 deletes), about 12.4 GB:
    6 parts on OrderID (5 key ranges, 1 by key)'."""
    head = f"{int(changed):,} changed rows"
    head += f" ({int(deleted):,} deletes)" if deleted else ""
    head += f", about {size_text(estimate_mb)}" if estimate_mb is not None else ""
    if not hows:
        return f"{head}: only deletes, no rows to fetch"
    ranges, keys = hows.count(RANGE), hows.count(KEYS)
    how = ", ".join(t for t in (f"{ranges} key range{'s' if ranges != 1 else ''}" if ranges else "",
                                 f"{keys} by key" if keys else "") if t)
    if len(hows) == 1:
        return f"{head}: one part on {column} ({how})"
    return f"{head}: {len(hows)} parts on {column} ({how})"
