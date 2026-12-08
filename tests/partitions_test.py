"""Unit tests for size-bounded partition planning (partitions.py).

Mirrors the expectations of tests/udtf_test.py (the production GeneratePartitionList UDTF), which
implements the same Spark-JDBC-derived stride; here columns are bracket-quoted for SQL Server.
"""
import re
from datetime import date, datetime
from decimal import Decimal

import pytest

import partitions as p


# ---- num_partitions_for: size-bounded, floor of 2 -------------------------------------------
def test_num_partitions_is_size_over_partition_size():
    assert p.num_partitions_for(10_240, 256) == 40


def test_num_partitions_floor_is_two():
    assert p.num_partitions_for(10, 256) == 2
    assert p.num_partitions_for(None, 256) == 2


def test_num_partitions_accepts_decimal_size():
    assert p.num_partitions_for(Decimal("1024.75"), 512) == 2
    assert p.num_partitions_for(Decimal("5120.00"), 512) == 10


def test_num_partitions_rejects_non_positive_partition_size():
    with pytest.raises(ValueError):
        p.num_partitions_for(1024, 0)


def test_partition_count_is_not_tied_to_cores():
    # The whole point: a big table yields many partitions (run N at a time), not ~#cores.
    assert p.num_partitions_for(1_000_000, 64) == 15_625


# ---- get_partition_list: same results as the production UDTF (bracket-quoted) ----------------
def test_int_partitions_match_udtf():
    got = p.get_partition_list("customer_id", 1, 1000, 5)
    assert [x["where_clause"] for x in got] == [
        "[customer_id] < 200 or [customer_id] is null",
        "[customer_id] >= 200 and [customer_id] < 399",
        "[customer_id] >= 399 and [customer_id] < 598",
        "[customer_id] >= 598 and [customer_id] < 797",
        "[customer_id] >= 797",
    ]
    assert [x["id"] for x in got] == [0, 1, 2, 3, 4]


def test_datetime_partitions_match_udtf():
    # The UDTF's bounds, in SQL Server's ISO 8601 form (a T, so no session DATEFORMAT can misread them).
    got = p.get_partition_list("dt_col", datetime(2024, 1, 1), datetime(2024, 3, 31, 23, 55, 59), 5)
    assert [x["where_clause"] for x in got] == [
        "[dt_col] < '2024-01-19T04:47:11' or [dt_col] is null",
        "[dt_col] >= '2024-01-19T04:47:11' and [dt_col] < '2024-02-06T09:34:22'",
        "[dt_col] >= '2024-02-06T09:34:22' and [dt_col] < '2024-02-24T14:21:33'",
        "[dt_col] >= '2024-02-24T14:21:33' and [dt_col] < '2024-03-13T19:08:44'",
        "[dt_col] >= '2024-03-13T19:08:44'",
    ]


def test_date_partitions_match_udtf():
    got = p.get_partition_list("date_col", date(2024, 1, 1), date(2024, 3, 31), 5)
    assert [x["where_clause"] for x in got] == [
        "[date_col] < '2024-01-19' or [date_col] is null",
        "[date_col] >= '2024-01-19' and [date_col] < '2024-02-06'",
        "[date_col] >= '2024-02-06' and [date_col] < '2024-02-24'",
        "[date_col] >= '2024-02-24' and [date_col] < '2024-03-13'",
        "[date_col] >= '2024-03-13'",
    ]


def _matches(clause, v):
    """Evaluate a generated integer WHERE clause against a value (None = NULL)."""
    expr = re.sub(r"\[\w+\]", "x", clause).replace(" is null", " is None").replace(" or ", " or ").replace(" and ", " and ")
    return bool(eval(expr, {}, {"x": v})) if v is not None else "is None" in expr


@pytest.mark.parametrize("lb,ub,n", [(1, 1000, 5), (0, 9_999_999, 37), (-500, 500, 9), (17, 3_000_016, 50)])
def test_every_value_lands_in_exactly_one_partition(lb, ub, n):
    clauses = [x["where_clause"] for x in p.get_partition_list("pk", lb, ub, n)]
    samples = list(range(lb, ub + 1, max(1, (ub - lb) // 997))) + [lb, ub, lb - 10, ub + 10]
    for v in samples:
        assert sum(_matches(c, v) for c in clauses) == 1, v
    assert sum(_matches(c, None) for c in clauses) == 1   # NULLs only in the first partition


def test_single_partition_covers_everything():
    assert p.get_partition_list("pk", 1, 10, 1) == [{"id": 0, "where_clause": "1=1"}]


def test_mismatched_bound_types_raise():
    with pytest.raises(TypeError):
        p.get_partition_list("pk", 1, datetime(2024, 1, 1), 4)


def test_unsupported_bound_type_raises():
    with pytest.raises(ValueError):
        p.get_partition_list("pk", "a", "z", 4)


def test_effective_partitions_clamped_to_range():
    assert p.effective_num_partitions(1, 5, 40) == 4      # only 4 integer steps
    assert p.effective_num_partitions(7, 7, 40) == 1      # single value
    assert p.effective_num_partitions(1, 10_000, 40) == 40


# ---- metadata queries ------------------------------------------------------------------------
def test_table_size_query_targets_catalog_and_filters():
    q = p.table_size_mb_query("dbo", "orders")
    for frag in ("sys.allocation_units", "total_pages", "table_size_mb",
                 "s.name = 'dbo'", "t.name = 'orders'"):
        assert frag in q


def test_table_size_query_escapes_quotes():
    assert "t.name = 'o''brien'" in p.table_size_mb_query("dbo", "o'brien")


def test_bounds_query_brackets_identifiers():
    assert p.bounds_query("dbo", "orders", "order_id") == \
        "SELECT MIN([order_id]) AS lb, MAX([order_id]) AS ub FROM [dbo].[orders]"


# ---- string partition columns: boundaries sampled in the source's order ------------------------------
import random


def _collation_key(v):
    """A stand-in for a case-insensitive SQL Server collation with trailing-space padding: 'abc', 'ABC' and
    'abc ' compare equal. The source's real order is unknown to Python; the planner must not depend on it."""
    return v.rstrip(" ").casefold()


def _string_matches(clause, v, key=_collation_key):
    """Evaluate a generated string WHERE clause (SQL Server dialect) against a value under ``key``."""
    if v is None:
        return clause == "1=1" or clause.endswith(" is null")
    if clause == "1=1":
        return True
    ok = True
    for op, lit in re.findall(r"\[\w+\] (>=|<) '((?:[^']|'')*)'", clause):
        lit = lit.replace("''", "'")
        ok = ok and (key(v) >= key(lit) if op == ">=" else key(v) < key(lit))
    return ok


def _sample_rows(keys, n, window, key=_collation_key):
    """What the SQL Server sample query returns for ``keys``: NTILE(n) in the collation's order, then the
    first ``window`` keys of each tile after the first, as (tile, pos, key)."""
    ordered = sorted(keys, key=key)
    total, rows = len(ordered), []
    big, per = total % n, total // n             # NTILE: the first `big` tiles get one row more
    i = 0
    for tile in range(1, n + 1):
        size = per + (1 if tile <= big else 0)
        chunk, i = ordered[i:i + size], i + size
        if tile > 1:
            rows += [(tile, pos, k) for pos, k in enumerate(chunk[:window], start=1)]
    return rows


def test_exact_string_literal_is_printable_ascii_only():
    for ok in ("", "K0001", "O'Brien", "a b ~!", "6F9619FF-8B86-D011-B42D-00C04FC964FF", "abc   "):
        assert p.exact_string_literal(ok), ok
    for bad in ("café", "ß", "キー", "tab\there", "nl\n", "\x00", None, 5):
        assert not p.exact_string_literal(bad), bad


def test_string_boundaries_take_each_tiles_first_ascii_key_in_tile_order():
    rows = [(3, 2, "M2"), (2, 1, "café"), (2, 2, "D1"), (3, 1, "M1"), (4, 1, "ñ"), (4, 2, "ü"), (5, 1, "X1")]
    random.Random(1).shuffle(rows)               # the order rows arrive in doesn't matter
    assert p.string_boundaries(rows) == ["D1", "M1", "X1"]   # tile 4 has no ASCII candidate: no boundary


def test_string_boundaries_drop_a_repeat_and_never_sort_strings():
    # Tiles come back in the SOURCE's order, which Python's string order needn't match ('b' < 'B' here).
    rows = [(2, 1, "b"), (3, 1, "b"), (4, 1, "B"), (5, 1, "a_")]
    assert p.string_boundaries(rows) == ["b", "B", "a_"]
    assert p.string_boundaries([]) == []


def test_string_partition_list_quotes_and_covers_nulls():
    got = p.string_partition_list("code", ["D1", "O'Brien"])
    assert [x["where_clause"] for x in got] == [
        "[code] < 'D1' or [code] is null",
        "[code] >= 'D1' and [code] < 'O''Brien'",
        "[code] >= 'O''Brien'",
    ]
    assert p.string_partition_list("code", []) == [{"id": 0, "where_clause": "1=1"}]
    with pytest.raises(ValueError, match="printable ASCII"):
        p.string_partition_list("code", ["café"])


def test_sample_percent_reads_the_whole_small_table_and_a_slice_of_a_big_one():
    assert p.sample_percent(5, 2) == 100.0                       # 640 pages < the 1024-page minimum
    assert p.sample_percent(None, 2) == 100.0
    tb = 1024 * 1024                                             # 1 TB in MB
    pct = p.sample_percent(tb, 100)                              # 100 partitions x 32 pages = 3200 pages
    assert pct == pytest.approx(100.0 * 3200 / (tb * 128), rel=1e-3) and pct < 0.01
    assert p.sample_percent(tb * 1000, 2) > 0


@pytest.mark.parametrize("seed", range(6))
def test_string_partitions_cover_every_key_exactly_once(seed):
    rnd = random.Random(seed)
    alphabet = "abcXYZ019 -_'%[]é漢"
    keys = {"".join(rnd.choice(alphabet) for _ in range(rnd.randint(0, 6))) for _ in range(3000)}
    # A sample of the keys (a page sample is a subset), possibly tiny or skewed.
    sample = rnd.sample(sorted(keys), min(len(keys), rnd.choice([3, 50, 400, 2000])))
    n = rnd.choice([2, 7, 40, 300])
    bounds = p.string_boundaries(_sample_rows(sample, n, p.STRING_SAMPLE_WINDOW))
    assert all(_collation_key(a) <= _collation_key(b) for a, b in zip(bounds, bounds[1:]))
    clauses = [x["where_clause"] for x in p.string_partition_list("pk", bounds)]
    probes = sorted(keys) + ["", " ", "zzzz", "~~~", "ÿ", "￿"]   # keys the sample never saw too
    for v in probes:
        assert sum(_string_matches(c, v) for c in clauses) == 1, (v, bounds)
    assert sum(_string_matches(c, None) for c in clauses) == 1


# ---- range_read_access: does a range read seek? The same for every column type ---------------------------
def _info(**kw):
    return {"clustered_lead": 0, "index_lead": 0, "partitioning": 0, "columnstore": 0, **kw}


@pytest.mark.parametrize("info,ok,why", [
    (_info(clustered_lead=1, index_lead=1), True, "leads the clustered index"),
    (_info(partitioning=1), True, "is the table's partitioning column"),
    (_info(partitioning=1, columnstore=1), True, "is the table's partitioning column"),
    (_info(columnstore=1, index_lead=1), False, "clustered columnstore"),
    (_info(index_lead=1), False, "leads only a nonclustered index"),
    (_info(), False, "has no index"),
    (_info(clustered_lead=None, index_lead=None, partitioning=None, columnstore=None), False, "has no index"),
])
def test_range_read_access(info, ok, why):
    got_ok, got_why = p.range_read_access(info)
    assert got_ok is ok and why in got_why


# ---- change sets (split_changes_mb) ------------------------------------------------------------------
def test_split_basis_texts():
    assert p.size_text(12_697.6) == "12.4 GB" and p.size_text(512) == "512 MB"
    assert p.seed_split_basis(24_576, 12, "OrderID") == "24.0 GB table: 12 parts on OrderID"
    assert p.DEFAULT_PART_MB == 2048


def test_the_default_part_size_is_the_apps_first_load_partition_size():
    # A row with no partition_size_mb splits its change reads into the parts the app gives a first load.
    from pathlib import Path
    queries = (Path(__file__).resolve().parents[1] / "app" / "src" / "queries.py").read_text()
    assert re.search(rf"^DEFAULT_PARTITION_SIZE_MB = {p.DEFAULT_PART_MB}$", queries, re.M)


# ---- a change list's parts (split_changes_mb) ---------------------------------------------------------------
MB = 1048576


def test_a_change_list_splits_from_the_threshold_into_parts_of_the_rows_size():
    assert p.change_parts_wanted(1_000, 1024, 2048, 2048) == (1, 1_000 * 1024 / MB)    # about 1 MB: one part
    n, est = p.change_parts_wanted(10_000, MB, 2048, 2048)                              # 10,000 MB of rows to fetch
    assert (n, est) == (5, 10_000.0)
    assert p.change_parts_wanted(2_048, MB, 2048, 2048)[0] == 2                        # at the threshold: at least 2
    assert p.change_parts_wanted(10_000, MB, 2048, None)[0] == 5                        # partition_size_mb unset: 2 GB
    assert p.change_parts_wanted(10_000, MB, 0, 2048) == (1, 10_000.0)                  # splitting off
    assert p.change_parts_wanted(10_000, None, 2048, 2048) == (1, None)                 # no bytes per row: one part
    assert p.change_parts_wanted(0, MB, 2048, 2048) == (0, 0.0)                         # only deletes
    with pytest.raises(ValueError):
        p.change_parts_wanted(10_000, MB, 2048, -1)


def test_a_change_list_has_at_most_32_parts_and_never_more_than_its_rows():
    assert p.MAX_CHANGE_PARTS == 32
    assert p.change_parts_wanted(500 * 1024, MB, 2048, 2048)[0] == 32                   # 500 GB: 32 wider parts
    assert p.change_parts_wanted(3, 4096 * MB, 2048, 2048)[0] == 3


def test_change_ranges_cover_every_changed_key_once():
    assert p.change_ranges(1, 100, [26, 51, 76]) == [(1, 26, False), (26, 51, False), (51, 76, False), (76, 100, True)]
    assert p.change_ranges(1, 100, [1, 26, 26, None, 500]) == [(1, 26, False), (26, 100, True)]   # dropped
    assert p.change_ranges(7, 7, []) == [(7, 7, True)]
    assert p.change_ranges(1, 100, [100]) == [(1, 100, False), (100, 100, True)]


def test_a_part_is_a_range_when_its_changes_are_dense_else_by_key():
    assert p.DENSITY_FLOOR == 0.05
    assert p.fetch_hows([50, 4, 5, 9], [100, 100, 100, 0]) == [p.RANGE, p.KEYS, p.RANGE, p.RANGE]   # 0: new rows
    assert p.fetch_hows([50, 50], None) == [p.KEYS, p.KEYS]                             # not counted: by key
    assert p.key_list_parts(1) == 1 and p.key_list_parts(p.KEY_LIST_MAX_PER_PART + 1) == 2


def test_change_split_basis_texts():
    assert p.change_split_basis(3_104_227, 1_200, 12_697.6, "OrderID", [p.RANGE] * 5 + [p.KEYS]) == \
        "3,104,227 changed rows (1,200 deletes), about 12.4 GB: 6 parts on OrderID (5 key ranges, 1 by key)"
    assert p.change_split_basis(3, 0, 0.1, "id", [p.KEYS]) == "3 changed rows, about 0 MB: one part on id (1 by key)"
    assert p.change_split_basis(40, 40, None, "id", []) == "40 changed rows (40 deletes): only deletes, no rows to fetch"
