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
# A later load splits by the size of its change set, never by the table's: discovery's size decides only
# the first load (load_partitioned). planner.change_split makes the decision from these.
DEFAULT_PART_MB = 2048   # the operations app's DEFAULT_PARTITION_SIZE_MB, used when a row sets no partition_size_mb


def change_size_mb(changed_rows, data_mb, table_rows) -> Optional[float]:
    """Estimated size of a change set: its rows times the table's average row size (data MB / rows,
    from the catalog); 0 for no rows. None when the table reports no rows or no size, or the rows are
    unknown: there is no estimate."""
    if changed_rows is None or not data_mb or not table_rows or table_rows <= 0 or data_mb <= 0:
        return None
    return float(changed_rows) * float(data_mb) / float(table_rows)


def size_text(mb: float) -> str:
    """A size for the run page: GB with one decimal from 1 GB up, else MB."""
    return f"{mb / 1024:,.1f} GB" if mb >= 1024 else f"{mb:,.0f} MB"


def seed_split_basis(table_mb, parts: int, column: str) -> str:
    """Why a partitioned first load has its parts, for the run page: '24.0 GB table: 12 parts on OrderID'."""
    return f"{size_text(float(table_mb or 0))} table: {int(parts)} parts on {column}"
