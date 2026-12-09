"""A new ingestion job, made in one go: the tables it ingests (from a CSV of where each table is), how it writes them,
and its groups, each of the job's servers split into a few groups by a stable hash of the database name.

A CSV line says only where a table is: its UC connection or host, database, schema and table, and optionally its key,
columns and identity values. How to ingest and write it is the job's, as in the Edit view: load type, fan-in, write
modes, target names (templates over {server} {database} {schema} {table}), client_id and identity columns. Pure: no
database access, so main.py writes the plan in one transaction."""
import csv
import io
import json
import re
from collections import Counter
from typing import Callable, Dict, List, Optional, Tuple, Union

import config_import as ci
import job_settings as js
import mixed_load
import placement
import queries as q
import table_removal

LOAD_TYPES = ("ct", "cursor", "full")
DEFAULT_GROUPS_PER_SERVER = 4
MERGED_SHOWN = 20             # the targets whose change-tracked tables merge that a preview lists
# A whole server at once: the 100 lab databases of 1,000 tables each, with room to spare. Import CSV keeps its own
# 5,000-line cap (config_import.MAX_LINES).
MAX_LINES = 120_000
MAX_GROUPS_PER_SERVER = 64
# A new job appends its change-tracked tables as change logs into shared target tables (fan-in): the engine then puts
# several databases' copies of a table in one Delta commit (batch_append), the setup behind the fastest loads. Full
# reloads still merge, as an append would add a whole copy of the table each run.
DEFAULTS = {"src_type": "sqlserver", "load_type": "ct", "fan_in": True, "write_mode_changes": "append",
            "write_mode_full": "merge", "sink_catalog": "", "sink_schema": "", "sink_table": "{table}",
            "client_id": js.SHARED_CLIENT_ID, "identity": {}, "freshness_sla_minutes": None}
# What an existing job takes for a setting its tables don't give and its record doesn't keep (job_inputs): the defaults
# every job had before the new-job ones changed, so adding tables to a job never changes how it writes.
EXISTING_JOB_DEFAULTS = {"fan_in": False, "write_mode_changes": "merge", "client_id": js.LEGACY_CLIENT_ID}
# The settings a job's tables give no value for only while it has no table of that kind (a job of full reloads says
# nothing of change-tracked tables): tables added to it take them from what Create was asked for.
WRITE_MODE_SETTINGS = ("write_mode_changes", "write_mode_full")


BOOLEAN_SETTINGS = ("fan_in",)


def given_errors(given: dict) -> List[str]:
    """What is wrong with the settings as given: a name the job has no setting for (a typo would otherwise be
    ignored), or a yes or no setting that is neither."""
    errors = [f"unknown setting {name}" for name in (given or {})
              if name not in DEFAULTS and name not in js.RETIRED_SETTINGS]
    for name in BOOLEAN_SETTINGS:
        if (given or {}).get(name) is not None:
            try:
                q.parse_bool(given[name])
            except ValueError as e:
                errors.append(f"{name}: {e}")
    return errors


def settings_of(given: dict, new_job: bool = False) -> dict:
    """The job's settings as given, each blank or missing one at its default. Only a new job takes the new defaults
    (append with fan-in, and the server in the client_id); an existing job keeps those it was made with
    (EXISTING_JOB_DEFAULTS)."""
    defaults = DEFAULTS if new_job else {**DEFAULTS, **EXISTING_JOB_DEFAULTS}
    out = dict(defaults)
    out.update({k: v for k, v in (given or {}).items() if k in DEFAULTS and v is not None})
    if not str(out["client_id"] or "").strip():
        out["client_id"] = defaults["client_id"]
    for name in BOOLEAN_SETTINGS:
        try:
            out[name] = q.parse_bool(out[name])
        except ValueError:
            out[name] = defaults[name]      # given_errors reports it, and nothing is written while it does
    # Only an identity left out takes the defaults: an empty one is the user removing them.
    if new_job and out["fan_in"] and (given or {}).get("identity") is None:
        out["identity"] = dict(js.SHARED_IDENTITY)
    out["identity"] = {str(k).strip(): str(v).strip() for k, v in (out.get("identity") or {}).items() if str(k).strip()}
    return out


def _placer(job_name: str, lines: List[dict], groups_per_server: placement.Groups,
            group_of: Optional[Callable[[str, str], Union[str, placement.Spread, placement.Within, None]]],
            join: Optional[placement.Lightest] = None) -> Callable[[str, str, tuple], str]:
    """Where each line's table goes: its database's group if the job has it already (group_of; a placement.Spread for a
    database spread over several groups, a placement.Within for one the job holds in several, whose new tables each go to
    the lightest of those groups); the lightest group of its server if the job has that server (join);
    else an even placement over its server's new groups, by the tables the file gives each database. A database with
    more tables than a group holds goes to several groups, each table to one of them by its place among the database's
    tables in name order (placement.Spread.group_for), so a resumed write places every table again the same way."""
    known = group_of or (lambda server, database: None)
    sizes: Dict[tuple, int] = {}
    tables_of: Dict[tuple, set] = {}
    for line in lines:
        row = dict(line["row"])
        row["use_remote_query"] = bool(row.get("src_connection")) and not row.get("src_host")
        server, database = js.server_of(row), str(row.get("src_database") or "")
        tables_of.setdefault((server, database.lower()), set()).add(name_in_database(row))
        if known(server, database) is None and not (join and join.knows(server)):
            sizes[(server, database.lower())] = sizes.get((server, database.lower()), 0) + 1
    ordinals = {key: {table: at for at, table in enumerate(sorted(tables))} for key, tables in tables_of.items()}
    per_server: Dict[str, int] = {}
    for (server, _), tables in sizes.items():
        per_server[server] = per_server.get(server, 0) + tables
    groups = {server: placement.group_count(tables, groups_per_server) for server, tables in per_server.items()}
    placements = placement.server_placements(((s, d, n) for (s, d), n in sizes.items()), groups,
                                             placement.split_size(groups_per_server))

    def name(server: str, index: int) -> str:
        return f"{q.identifier(job_name)}_{q.identifier(server)}_c{index + 1:02d}"

    def database_groups(server: str, database: str) -> Union[str, placement.Spread, placement.Within]:
        existing = known(server, database)
        if existing is not None:
            return existing
        if join and join.knows(server):
            tables = len(tables_of.get((server, database.lower()), ()))
            if join.parts(server, tables) > 1:
                return join.spread(server, database, tables)
            return join.place(server, database)
        return placement.named(placements.get(server, {}).get(database.lower(), 0), lambda index: name(server, index))

    def place(server: str, database: str, table: tuple = ("", "")) -> str:
        groups = database_groups(server, database)
        if isinstance(groups, str):
            return groups
        if isinstance(groups, placement.Within):
            return join.place_within(server, database, groups.groups, table) if join else groups.groups[0]
        ordinal = ordinals.get((server, database.lower()), {})
        return groups.group_for(ordinal.get(table, 0), len(ordinal))
    return place


def name_in_database(row: dict) -> tuple:
    """A table's name within its database, for ordering a database's tables by name: (schema, table), lower case."""
    return str(row.get("src_schema") or "").lower(), str(row.get("src_table") or "").lower()


def group_name(job_name: str, server: str, database: str, groups_per_server: int) -> str:
    """The group a database of a new job joins: its server's group by a stable hash of its name, as Add databases does."""
    return f"{q.identifier(job_name)}_{q.identifier(server)}_c{js._bucket(database, groups_per_server) + 1:02d}"


def group_names(job_name: str, server: str, groups_per_server: int) -> List[str]:
    """Every group of one server in a new job, in order: the names group_name gives its databases."""
    return [f"{q.identifier(job_name)}_{q.identifier(server)}_c{number:02d}" for number in range(1, groups_per_server + 1)]


def key_errors(server: str, database: str, key: Optional[str]) -> List[str]:
    """Why a new job's client_id for one database would be refused, naming the server and database; none when the key
    is allowed. A named instance (host\\instance) keeps its backslash in the server, which the key can't carry."""
    if key is None or re.match(q.CLIENT_ID_PATTERN, str(key)):
        return []
    instance = " (a named instance, host\\instance, can't be in the key: give the host and port)" if "\\" in server else ""
    return [f"server {server} and database {database} would get the client_id {key!r}: letters, digits and _ . : - "
            f"only, 1 to 128 characters{instance}"]


# What a blank target field of a previewed row is checked as, so the row check has a target to look at while the real
# one is not typed yet (as plan_import checks a file against placeholder settings).
PREVIEW_TARGET = {"sink_catalog": "catalog", "sink_schema": "schema", "sink_table": "table"}


def target_errors(settings: dict) -> List[str]:
    """The target fields left blank: needed to create the job, never to preview what it would take."""
    return [f"set the {label}" for key, label in js.TARGET_SETTINGS if not str(settings[key] or "").strip()]


def setting_errors(settings: dict, require_target: bool = True, unity_catalog: bool = True) -> List[str]:
    """What is wrong with the job's settings. A preview passes require_target False: a blank target is a check on
    Create, so the preview still shows what the selection takes. unity_catalog is the naming rule the names will follow."""
    errors = []
    if settings["load_type"] not in LOAD_TYPES:
        errors.append(f"load type must be one of {', '.join(LOAD_TYPES)}")
    if require_target:
        errors += target_errors(settings)
    return errors + js.typed_name_errors(settings, unity_catalog) + js.check_templates(settings, bool(settings["fan_in"]))


def _write_mode(load_type: str, settings: dict) -> str:
    if load_type == "full":
        return settings["write_mode_full"]
    return settings["write_mode_changes"] if load_type in js.CHANGE_LOAD_TYPES else "merge"


LOAD_TYPE_NAMES = {"ct": "change-tracked", "full": "full-reload", "cursor": "cursor"}


def _mode_of(row: dict) -> str:
    return str(row.get("write_mode") or "merge")


def target_of(row: dict) -> str:
    """A row's target as a plan line's sink names it: catalog.schema.table, lower case."""
    return ".".join(str(row.get(k) or "").lower() for k, _ in js.TARGET_SETTINGS)


def modes_by_target(rows: List[dict]) -> Dict[str, set]:
    """{target: the write modes its rows have}: what a table added to a target must agree with. A target of append rows
    is a change log, and a merge into it fails on every run (ct_engine.check_sink_mode)."""
    out: Dict[str, set] = {}
    for row in rows:
        out.setdefault(target_of(row), set()).add(_mode_of(row))
    return out


def _own_change_modes(rows: List[dict]) -> List[dict]:
    """The change-tracked rows that show the job's own choice of write mode for them: not those that merge only
    because their target also holds a full reload or cursor table that merges (_settle_write_modes made them so)."""
    merging = {target_of(r) for r in rows if r.get("load_type") not in js.CHANGE_LOAD_TYPES and _mode_of(r) == "merge"}
    return [r for r in rows if r.get("load_type") in js.CHANGE_LOAD_TYPES
            and not (_mode_of(r) == "merge" and target_of(r) in merging)]


def _settle_write_modes(lines: List[dict], held: Dict[str, set]) -> List[dict]:
    """A change log (append) and a current-state table (merge) can't be the same target: the engine would refuse one of
    them on every run. So the tables a plan writes to one target are made to agree, with what the target already holds
    (held: {target: write modes}, the job's own rows and the lines planned before this plan, updated here):
      - a target that holds change logs takes only change logs: a table that would merge into it is refused, with why;
      - any other target merges: a change-tracked table that would append merges instead, and a full reload set to
        append is refused (it can't be made to merge without changing what the job was asked for).
    Returns one note per target that made tables merge, for the preview. A target whose tables already disagree is left
    as it is (Edit fixes it). Only the tables this plan and the job's rows show are checked: other jobs' tables on the
    same target are not read, so the preview can't promise what they would do (PR 53's warning has the same limit).
    Databases planned apart (by_database) are not settled one after another, which would let the first to reach a
    target set its mode: WriteModeNotes decides each shared target over all of them first, and each database is then
    settled against that finished registry (tables of a database already written can't be changed, so those are held).
    The refusals name the target and what to change, as Catalog Explorer's refusal of a table that already exists does."""
    by_target: Dict[str, List[dict]] = {}
    for line in lines:
        if line["status"] == "valid":
            by_target.setdefault(line["sink"], []).append(line)
    made_merge: Counter = Counter()
    for sink, group in by_target.items():
        known = held.setdefault(sink, set())
        if len(known) < 2 and len(known | {_mode_of(line["row"]) for line in group}) > 1:
            change_log = known == {"append"}
            for line in group:
                row, kind = line["row"], LOAD_TYPE_NAMES.get(line["row"]["load_type"], line["row"]["load_type"])
                if change_log and _mode_of(row) == "merge":
                    line["errors"].append(f"{sink} is a change log (its tables append): this {kind} table would "
                                          f"merge into it and fail on every run. Write it to another target, or set Change-tracked "
                                          f"tables to Merge: current state")
                    line["status"] = "invalid"
                elif not change_log and _mode_of(row) == "append":
                    if row["load_type"] in js.CHANGE_LOAD_TYPES:
                        row["write_mode"] = "merge"
                        made_merge[sink] += 1
                    else:
                        line["errors"].append(f"{sink} holds tables that merge: this {kind} table can't append to it. "
                                              f"Set Full-reload tables to Merge: current state, or write it to "
                                              f"another target")
                        line["status"] = "invalid"
        known.update(_mode_of(line["row"]) for line in group if line["status"] == "valid")
    return [{"target": sink, "tables": n,
             "message": f"{sink}: {n} change-tracked {'table merges' if n == 1 else 'tables merge'} instead of append, "
                        f"because the target also holds tables that merge (full reloads or cursor tables), and a "
                        f"change log and a current-state table can't share a target"}
            for sink, n in made_merge.items()]


def settle_plan(plan: dict, held: Dict[str, set]) -> dict:
    """A plan made without settling (plan's settle=False) settled now, against held ({target: write modes}, updated as
    _settle_write_modes updates it): what plan does itself when it settles. Only a fan-in job has a shared target."""
    if plan["settings"]["fan_in"] and plan["lines"]:
        plan["merged"] = _settle_write_modes(plan["lines"], held)
    return plan


class WriteModeNotes:
    """What every target of a job is asked to hold, over all the databases of a selection, which are planned apart: for
    each target, the write modes its tables were given and whether each is change-tracked (a table's configured load type
    decides that, _write_mode), noted from plans made without settling. settled() then decides the shared targets once,
    by _settle_write_modes itself, so the same selection gives the same job in whatever order its databases are read, and
    no database is set aside because another reached its target first. A database with a line that can't be taken is set
    aside whole, so it asks nothing."""
    _KINDS = (("append", True), ("append", False), ("merge", True), ("merge", False))      # each kind is one bit

    def __init__(self) -> None:
        self._asked: Dict[str, int] = {}

    def note(self, plan: dict) -> None:
        """Notes what a plan made without settling asks of each target, unless it has an invalid line."""
        if not plan["settings"]["fan_in"] or any(line["status"] == "invalid" for line in plan["lines"]):
            return
        for line in plan["lines"]:
            if line["status"] == "valid":
                kind = (_mode_of(line["row"]), line["row"]["load_type"] in js.CHANGE_LOAD_TYPES)
                self._asked[line["sink"]] = self._asked.get(line["sink"], 0) | 1 << self._KINDS.index(kind)

    def settled(self, held: Dict[str, set]) -> Dict[str, set]:
        """The registry of finished write modes: held (the targets the job already writes) and each target whose tables
        disagree, settled as one plan's would be. A target all its tables agree on, and the job doesn't write yet, needs
        no entry: any plan of those tables agrees with it. Planning a database against it (settle_plan on a copy of each
        entry) gives each line the same verdict whichever database is planned first."""
        finished = {target: set(modes) for target, modes in held.items()}
        lines = []
        for target, bits in self._asked.items():
            kinds = [kind for at, kind in enumerate(self._KINDS) if bits >> at & 1]
            if target not in finished and len({mode for mode, _ in kinds}) < 2:
                continue
            lines += [{"sink": target, "status": "valid", "errors": [],
                       "row": {"write_mode": mode, "load_type": "ct" if changes else "full"}} for mode, changes in kinds]
        _settle_write_modes(lines, finished)
        return finished


# Why a discovered table the connection's login can't read is refused (discovered_table.can_read false). Listing a
# table takes only metadata rights, so a login may list tables it can't read; a job made from them fails on each.
UNREADABLE_TABLE = ("the connection's login can't read this table (SQL Server gives it no SELECT on it), so every "
                    "run would fail on it: leave it out, or ask the server's admin to grant the login SELECT on it "
                    "and read its database again")


def _line_columns(text: str, names) -> tuple:
    """(the file without the columns ``names``, {line number: {column: value}} of those it has). Lines are numbered as
    config_import.plan_import numbers the file it is given: from 2, counting only the lines with a value left once the
    columns are gone, so a blank or all-empty line shifts no table onto another's values."""
    reader = csv.reader(io.StringIO(text.lstrip("\ufeff")))
    rows = list(reader)
    header = [h.strip() for h in rows[0]] if rows else []
    at = [i for i, h in enumerate(header) if h in names]
    if not at:
        return text, {}
    taken = set(at)
    values, number = {}, 1
    for row in rows[1:]:
        if not any(cell.strip() for i, cell in enumerate(row) if i not in taken):
            continue
        number += 1
        found = {header[i]: row[i].strip() for i in at if i < len(row) and row[i].strip()}
        if found:
            values[number] = found
    out = io.StringIO()
    # Every other cell stays, a line's extra cells too, so the import still sees a line longer than its header.
    csv.writer(out, lineterminator="\n").writerows([[cell for i, cell in enumerate(row) if i not in taken] for row in rows])
    return out.getvalue(), values


def _line_load_types(text: str):
    """(the file without its load_type column, {line number: load type}). A discovered table carries the load type
    discovery recommends for it; a plain CSV has none, and every line takes the job's."""
    plain, values = _line_columns(text, ("load_type",))
    return plain, {line: found["load_type"] for line, found in values.items()}


def _partitioning(found: dict) -> Tuple[Optional[dict], List[str]]:
    """A line's partitioning (load_partitioned, partition_col, partition_size_mb) from its partition columns, or None
    for none, and why the columns can't be taken. A blank load_partitioned with a column or size given, or a size that
    isn't a whole number, is refused, never read as no partitioning. (A discovered table's columns are written by
    csv_of, from its recommendation.)"""
    flag = str(found.get("load_partitioned") or "").strip()
    column = str(found.get("partition_col") or "").strip() or None
    size = str(found.get("partition_size_mb") or "").strip()
    if not flag:
        if column or size:
            return None, ["load_partitioned is blank: set it to true to partition on partition_col, or leave "
                          "partition_col and partition_size_mb blank"]
        return None, []
    if not q._truthy(flag):
        return None, []
    if size and not size.isdigit():
        return None, [f"partition_size_mb must be a whole number of MB, not {size!r}"]
    return {"load_partitioned": True, "partition_col": column, "partition_size_mb": int(size) if size else None}, []


def _repeated(text: str, names) -> List[str]:
    """The columns among names the file's header gives more than once (config_import refuses the rest)."""
    header = [h.strip() for h in next(csv.reader(io.StringIO(text.lstrip("\ufeff"))), [])]
    return [f"column {c} is given twice" for c in names if header.count(c) > 1]


def unreadable(value: Optional[str]) -> bool:
    """Whether a line's can_read value says the login can't read its table. Blank (an uploaded line, or a discovery
    made before the check) says nothing."""
    return str(value or "").strip().lower() in ("false", "f", "0")


def plan(job_name: str, text: str, given: dict, groups_per_server: Optional[int] = None,
         taken_groups: Optional[set] = None, group_of: Optional[Callable[[str, str], str]] = None,
         have: Optional[set] = None, require_target: bool = True, join: Optional[placement.Lightest] = None,
         new_job: bool = False, unity_catalog: bool = True, targets: Optional[Dict[str, set]] = None,
         settle: bool = True) -> dict:
    """What creating the job writes: {"errors": problems with the file or the settings (nothing is written while there
    are any), "lines": one per CSV line with its control row, status (valid, invalid, or in_job for a table the job
    already has) and errors, "groups": the groups its lines go to, "settings": the job's settings}. taken_groups are
    names other jobs or tables already use; group_of(server, database) is the group of a database an existing job has
    (None for any other), and join places a new database on one of that job's servers (its lightest group). Every
    other database is spread evenly over its server's new groups by tables (placement): groups_per_server of them, or
    by default as many as the server's tables in the file need. have holds the (target, client_id) pairs a job already
    writes. new_job gives a fan-in job the server-and-database key and checks each key's characters; an existing job
    keeps its own key format (Add databases and Add tables). unity_catalog is the job's naming rule: a new job takes
    Unity Catalog's, an existing one its own (job_settings.unity_catalog_of). targets is {target: write modes} of what
    the job already writes (modes_by_target) and is only read: a table that can't share a target with those is
    refused, and a change-tracked table made to merge is listed in "merged" (_settle_write_modes). A job planned in
    parts decides each shared target over all of them (WriteModeNotes), not by the order the parts are planned in. settle=False leaves the write modes as each table's
    load type gives them (WriteModeNotes notes them; settle_plan settles the plan later)."""
    settings = settings_of(given, new_job)
    out = {"errors": given_errors(given) + setting_errors(settings, require_target, unity_catalog), "lines": [],
           "groups": [], "settings": settings, "merged": []}
    # A preview is asked for before the target is typed: a blank target field is checked as a placeholder, so no line is
    # judged by that field. Create checks the target itself (target_errors). With no table name every line would write
    # the same blank table, so only then is no line said to clash with another.
    previewed_target = {key: PREVIEW_TARGET[key] for key, _ in js.TARGET_SETTINGS
                        if not require_target and not str(settings[key] or "").strip()}
    table_unset = not str(settings["sink_table"] or "").strip()
    if not str(job_name or "").strip():
        out["errors"].insert(0, "name the job")
    if isinstance(groups_per_server, int) and not 1 <= groups_per_server <= MAX_GROUPS_PER_SERVER:
        out["errors"].append(f"groups per server must be from 1 to {MAX_GROUPS_PER_SERVER}")
    if out["errors"]:
        return out
    # A discovered table carries discovery's load type, partitioning (csv_of decides it) and whether the login could
    # read it; a plain CSV has none of them, and every line takes the job's load type and no partitioning. They're
    # read here, not by config_import, which has no such columns.
    repeated = _repeated(text, LINE_COLUMNS)
    if repeated:
        out["errors"] = repeated
        return out
    text, extras = _line_columns(text, LINE_COLUMNS)
    line_types = {line: found["load_type"] for line, found in extras.items() if found.get("load_type")}
    # The file is read as Import CSV reads it; its sink names are made again below, with the job's templates.
    read = ci.plan_import(text, "_new", {"src_type": settings["src_type"], "load_type": settings["load_type"],
                                         "use_remote_query": False, "write_mode": "merge", "fan_in": False,
                                         "sink_catalog": "c", "sink_schema": "s", "sink_table": "{table}_{database}",
                                         "freshness_sla_minutes": settings["freshness_sla_minutes"]}, [],
                         max_lines=MAX_LINES, check_rows=False,
                         unity_catalog=unity_catalog)
    if read["errors"]:
        out["errors"] = read["errors"]
        return out
    place = _placer(job_name, read["lines"], groups_per_server, group_of, join)
    seen: Dict[tuple, int] = {}
    groups = set()
    for line in read["lines"]:
        row = dict(line["row"])
        # The reader judges client_id against its placeholder settings, not this job's fan-in, so its client_id
        # messages are left out; the row is checked once, below, with the job's settings applied.
        problems = [e for e in line["errors"] if not e.startswith("client_id ")]
        if unreadable(extras.get(line["line"], {}).get("can_read")):
            problems.append(UNREADABLE_TABLE)
        row["use_remote_query"] = bool(row.get("src_connection")) and not row.get("src_host")
        if row.get("src_connection") and row.get("src_host"):
            problems.append("give the UC connection or the host, not both")
        if line["line"] in line_types:
            row["load_type"] = line_types[line["line"]]
            if row["load_type"] not in LOAD_TYPES:
                problems.append(f"load_type must be one of {', '.join(LOAD_TYPES)}")
        partitioning, partition_errors = _partitioning(extras.get(line["line"], {}))
        problems += partition_errors
        if partitioning:
            row.update(partitioning)
        server = js.server_of(row)
        row["task_collection"] = place(server, row.get("src_database") or "", name_in_database(row))
        row["write_mode"] = _write_mode(row["load_type"], settings)
        for key, _ in js.TARGET_SETTINGS:
            row[key] = js.render(settings[key], row, target=True, unity_catalog=unity_catalog)
        shared = new_job and bool(settings["fan_in"])
        if settings["fan_in"]:
            row["client_id"] = row.get("client_id") or js.render(settings["client_id"], row)
            if shared:
                problems += key_errors(server, str(row.get("src_database") or ""), row["client_id"])
        elif row.get("client_id"):
            problems.append("client_id must be blank: this job has no fan-in")
        file_attrs = json.loads(row["client_attrs"]) if row.get("client_attrs") else {}
        if shared:
            problems += [f"client_attrs may not set {name}: the job fills it from the server and database"
                         for name in js.SHARED_IDENTITY if name in file_attrs]
        identity = {name: js.render(template, row) for name, template in settings["identity"].items()}
        identity.update(file_attrs)                                                           # the file's own values win
        row["client_attrs"] = json.dumps(identity) if identity else None
        problems += [e for e in q.validate_control_row({**row, **previewed_target})
                     if e not in problems and not (shared and e.startswith("client_id "))]
        if taken_groups and row["task_collection"] in taken_groups:
            problems.append(f"group {row['task_collection']} is already in use: give the job another name")
        sink = ".".join(str(row.get(k) or "").lower() for k, _ in js.TARGET_SETTINGS)
        key = (sink, str(row.get("client_id") or ""))
        if key in seen and not table_unset:
            problems.append(f"line {seen[key]} already writes {sink}" + (f" for {key[1]}" if key[1] else
                            ": turn fan-in on, or put {database} in the target names"))
        seen.setdefault(key, line["line"])
        in_job = bool(have) and key in have
        if not in_job:
            groups.add(row["task_collection"])
        out["lines"].append({"line": line["line"], "table": line["table"], "server": server, "sink": sink, "row": row,
                             "group": row["task_collection"],
                             "status": "invalid" if problems else "in_job" if in_job else "valid", "errors": problems})
    if not out["lines"]:
        out["errors"].append("the file has no tables")
    if settle:      # only a fan-in job has a shared target to hold tables that disagree (settle_plan)
        settle_plan(out, targets if targets is not None else {})
    out["groups"] = sorted(groups)
    return out


# The job's settings a CSV's tables take, from what its tables share (job_settings.read), with the defaults where it has
# none (no full-reload tables yet, say).
_JOB_SETTINGS = ("fan_in", "write_mode_changes", "write_mode_full", "sink_catalog", "sink_schema", "sink_table",
                 "client_id", "identity", "freshness_sla_minutes")


def job_inputs(job_name: str, job_rows: List[dict], groups_per_server: placement.Groups = None,
               unity_catalog: bool = False, created_with: Optional[dict] = None) -> dict:
    """What a job's own rows say about the tables added to it: {"errors": the job's settings differ between its tables
    (nothing is planned while there are any), "given": the settings each table takes, "group_of": where a database
    goes (a database the job has keeps its group, or for one held in several groups each new table goes to the lightest
    of them; a new one joins its server's groups, a new server gets new groups),
    "have": the (target, client_id) pairs the job already writes, "targets": the write modes of each target
    (modes_by_target; plan checks the tables it adds against them), "known": its groups}. created_with is what Create
    was asked for (the job's record): a write mode no table of the job gives comes from it (WRITE_MODE_SETTINGS)."""
    read = js.read(job_rows, unity_catalog)
    # A change-tracked table that merges because its target also holds a full reload or cursor table is not a second
    # write mode of the job: only the others show what the job writes change-tracked tables by.
    if "mixed" in read.get("write_mode_changes", {}):
        modes = Counter(_mode_of(r) for r in _own_change_modes(job_rows))
        read["write_mode_changes"] = {"value": next(iter(modes), None)} if len(modes) <= 1 else {"mixed": dict(modes)}
    mixed = [name for name in _JOB_SETTINGS if "mixed" in read.get(name, {})]
    if mixed:
        return {"errors": [f"the job's {name.replace('_', ' ')} differs between its tables: set it in Edit first"
                           for name in mixed], "given": {}, "group_of": None, "join": None, "have": set(), "targets": {},
                "known": set()}
    given = {name: (created_with or {})[name] for name in WRITE_MODE_SETTINGS if (created_with or {}).get(name)}
    given.update({name: read[name]["value"] for name in _JOB_SETTINGS if read.get(name, {}).get("value") is not None})
    database_groups: Dict[tuple, List[str]] = {}
    server_groups: Dict[str, set] = {}
    tables_by_group: Dict[str, Dict[str, int]] = {}
    for r in job_rows:
        server = js.server_of(r)
        held = database_groups.setdefault((server, str(r.get("src_database") or "").lower()), [])
        if r["task_collection"] not in held:
            held.append(r["task_collection"])
        server_groups.setdefault(server, set()).add(r["task_collection"])
        loads = tables_by_group.setdefault(server, {})
        loads[r["task_collection"]] = loads.get(r["task_collection"], 0) + 1

    def group_of(server: str, database: str) -> Union[str, placement.Within, None]:
        held = database_groups.get((server, database.lower()))
        if not held:
            return None
        return held[0] if len(held) == 1 else placement.Within(tuple(held))

    have = {(target_of(r), str(r.get("client_id") or "")) for r in job_rows}
    join = placement.Lightest(tables_by_group, placement.split_size(groups_per_server))
    for r in job_rows:
        join.hold(js.server_of(r), str(r.get("src_database") or ""), name_in_database(r), r["task_collection"])
    return {"errors": [], "given": given, "group_of": group_of, "join": join, "have": have,
            "targets": modes_by_target(job_rows), "known": {g for gs in server_groups.values() for g in gs}}


def plan_for_job(job_name: str, text: str, load_type: str, job_rows: List[dict],
                 groups_per_server: Optional[int] = None, taken_groups: Optional[set] = None,
                 unity_catalog: bool = False, created_with: Optional[dict] = None) -> dict:
    """What importing a CSV of tables into an existing job writes, as plan() does for a new one, plus "new_groups".
    Each table takes the job's settings. A database already in the job keeps its group; a new database on one of the
    job's servers joins one of that server's groups by a stable hash of its name, as Add databases does; a new server
    gets groups_per_server new groups. A table the job already writes is left as it is (in_job)."""
    inputs = job_inputs(job_name, job_rows, groups_per_server, unity_catalog, created_with)
    if inputs["errors"]:
        return {"errors": inputs["errors"], "lines": [], "groups": [], "new_groups": [], "settings": {}}
    given = {**inputs["given"], "load_type": load_type}
    known = inputs["known"]
    out = plan(job_name, text, given, groups_per_server, (taken_groups or set()) - known, inputs["group_of"],
               inputs["have"], join=inputs["join"], unity_catalog=unity_catalog, targets=inputs["targets"])
    out["new_groups"] = sorted(set(out["groups"]) - known)
    return out


def summary(planned: dict) -> dict:
    """What the page shows before Create: tables, databases and groups per server, the invalid lines (a line of the
    file, or a database that could not be read, named with why), and what the file's database lines came to. Lines
    left out (tables the job removed, not named again) are not written, so they count in left_out alone. warnings is
    what the lines would do to the targets they share (mixed_load.preview_warnings), shown before anything is written."""
    servers: Dict[str, dict] = {}
    written = [line for line in planned["lines"] if line["status"] not in ("in_job", table_removal.LEFT_OUT)]
    for line in written:
        s = servers.setdefault(line["server"], {"server": line["server"], "databases": set(), "tables": 0, "groups": set(),
                                                "read_through": "UC connection" if line["row"].get("use_remote_query") else "JDBC",
                                                "load_types": {}})
        s["load_types"][line["row"]["load_type"]] = s["load_types"].get(line["row"]["load_type"], 0) + 1
        s["databases"].add(line["row"].get("src_database"))
        s["tables"] += 1
        s["groups"].add(line["group"])
    return {"servers": [{**s, "databases": len(s["databases"]), "groups": sorted(s["groups"])}
                        for s in sorted(servers.values(), key=lambda s: s["server"])],
            "tables": len(written), "groups": planned["groups"],
            "left_out": sum(line["status"] == table_removal.LEFT_OUT for line in planned["lines"]),
            "in_job": sum(line["status"] == "in_job" for line in planned["lines"]), "new_groups": planned.get("new_groups", []),
            "merged": planned.get("merged", [])[:MERGED_SHOWN], "merged_targets": len(planned.get("merged", [])),
            "covered": planned.get("covered", 0), "discovered": planned.get("discovered", 0),
            "warnings": mixed_load.preview_warnings(planned["lines"]),
            "invalid": [{k: line[k] for k in ("line", "table", "errors")} for line in planned["lines"] if line["status"] == "invalid"]
                       + [{"line": u["line"], "table": u["database"], "errors": [u["error"]]} for u in planned.get("unreadable", [])]}


# ---- a CSV kept in Lakebase (an upload), and the CSV a plan reads from what a selection takes ---------------------

UPLOAD_COLUMNS = ci.CSV_COLUMNS + ("load_type",)
# A file reads through the connection chosen before it, and the job sets its groups: these columns are not accepted.
UPLOAD_REFUSED_COLUMNS = ("src_host", "src_port", "secret_key", "task_collection")
# An upload line's kind: a table (ok), a database alone, every table of which is discovered by name at Create
# (database), or one that can't be taken (invalid). Only ok lines are read as tables (queries.source_rows_sql).
TABLE_LINE, DATABASE_LINE, INVALID_LINE = "ok", "database", "invalid"


def read_upload(text: str, connection: str, max_lines: int = MAX_LINES) -> dict:
    """An uploaded CSV, read line by line for table_upload_line: {"errors": the file's own problems (nothing is kept
    while there are any), "columns": its header, "lines": [{line, server, src_database, src_schema, src_table,
    load_type, fields, status, errors}]}. The file is read through the connection chosen before it: a src_connection
    column is accepted only when every row names that connection, else the lines are named in the errors. A line with
    src_database alone is a database: every table of it, found by discovery at Create. A line that can't be taken
    (no table where a schema is given, a database named twice) is kept as invalid with why; the job's settings are
    checked later, when Create or Add tables plans what it takes."""
    connection = str(connection or "").strip()
    reader = csv.DictReader(io.StringIO(text.lstrip("\ufeff")))
    header = [h.strip() for h in (reader.fieldnames or [])]
    reader.fieldnames = header
    # load_type and the partition columns are per-line extras the plan reads itself (_line_columns), not the import's.
    extras = ("load_type",) + PARTITION_COLUMNS
    errors = ci._header_errors([h for h in header if h not in extras]) if header else ["the file is empty"]
    errors += [f"column {c} is given twice" for c in extras if header.count(c) > 1]
    errors += [f"column {c} is not accepted: the file reads through the connection chosen before it, and the job sets "
               f"its groups" for c in header if c in UPLOAD_REFUSED_COLUMNS]
    if header and "src_database" not in header:
        errors.append("the file has no src_database column")
    if not connection:
        errors.append("choose the connection the file reads through")
    if errors:
        return {"errors": errors, "columns": header, "connection": connection, "lines": []}
    out, mismatched, named = [], [], {}
    for number, raw in enumerate((r for r in reader if any(str(v or "").strip() for v in r.values())), start=2):
        if len(out) >= max_lines:
            return {"errors": [f"more than {max_lines:,} lines: at most {max_lines:,} in one file"], "columns": header,
                    "connection": connection, "lines": []}
        problems = ["this line has more cells than the header has columns"] if None in raw else []
        fields = {k: str(v or "").strip() for k, v in raw.items() if k is not None}
        given = fields.get("src_connection", "")
        if given and given.lower() != connection.lower():
            mismatched.append(f"line {number} names {given}, not {connection}")
        fields["src_connection"] = connection
        database, schema, table = (fields.get(k) or "" for k in ("src_database", "src_schema", "src_table"))
        if not database:
            problems.append("src_database is required")
        if bool(schema) != bool(table):
            problems.append("src_table is required with src_schema" if schema else "src_schema is required with src_table")
        kind = TABLE_LINE if schema and table else DATABASE_LINE if database and not schema else INVALID_LINE
        if kind == DATABASE_LINE and database.lower() in named:
            problems.append(f"database {database} is already named on line {named[database.lower()]}: it is taken once")
            kind = INVALID_LINE
        if kind == DATABASE_LINE:
            named.setdefault(database.lower(), number)
        if problems:
            kind = INVALID_LINE
        out.append({"line": number, "server": js.server_of({"src_connection": connection, "use_remote_query": True}),
                    "src_database": database or None, "src_schema": schema or None, "src_table": table or None,
                    "load_type": fields.get("load_type") or None, "fields": fields,
                    "status": kind, "errors": problems or None})
    if mismatched:
        return {"errors": [f"{len(mismatched)} {plural(len(mismatched), 'line')} "
                           f"{'names' if len(mismatched) == 1 else 'name'} another connection: "
                           + "; ".join(mismatched[:20]) + (f"; and {len(mismatched) - 20} more" if len(mismatched) > 20 else "")],
                "columns": header, "connection": connection, "lines": []}
    if not out:
        errors.append("the file has no tables or databases")
    return {"errors": errors, "columns": header, "connection": connection, "lines": out if not errors else []}


def plural(count: int, word: str) -> str:
    return word if count == 1 else f"{word}s"


def discovered_tables(found: List[dict], explicit: set) -> Tuple[List[dict], int]:
    """The discovered tables a plan takes, and how many were left out: a table the file names in a row of its own wins
    over the one discovery recommends for it, so a discovered table with the same server, database, schema and table
    as an explicit one is left out (the explicit row's settings are used). ``found`` are discovered rows (fields: the
    CSV fields they take); ``explicit`` holds the (server, database, schema, table) keys of the file's table rows."""
    kept, covered = [], 0
    for row in found:
        if table_key(row) in explicit:
            covered += 1
        else:
            kept.append(row)
    return kept, covered


def table_key(row: dict) -> tuple:
    """A row's (server, database, schema, table) key, lower case, as discovered_tables compares them."""
    return tuple(str(part or "").lower() for part in (row["server"], row["src_database"], row["src_schema"], row["src_table"]))


def csv_of(columns: List[str], rows: List[dict]) -> str:
    """The CSV a plan reads: the columns, then each row's fields in their order (a discovered table's with its
    partitioning decided, plan_fields)."""
    out = io.StringIO()
    writer = csv.writer(out, lineterminator="\n")
    writer.writerow(columns)
    writer.writerows([[("" if row.get(c) is None else row.get(c)) for c in columns] for row in map(plan_fields, rows)])
    return out.getvalue()


def plan_fields(fields: dict) -> dict:
    """A source row's fields as a plan reads them. A discovered table's (queries.source_rows_sql gives it a size and a
    partition candidate) get the partition columns queries.recommended_partitioning decides, the one place the rule is
    kept, unless they give them already; the size and candidate aren't columns. An upload's are as written."""
    if not any(k in fields for k in RECOMMENDATION_INPUTS):
        return fields
    out = {k: v for k, v in fields.items() if k not in RECOMMENDATION_INPUTS}
    if any(str(out.get(c) or "").strip() for c in PARTITION_COLUMNS):
        return out
    part, column, size = q.recommended_partitioning(fields.get("size_mb"), fields.get("partition_candidate"),
                                                    q.DEFAULT_PARTITION_THRESHOLD_MB, q.DEFAULT_PARTITION_SIZE_MB)
    if part:
        out.update(load_partitioned="true", partition_col=column, partition_size_mb=str(size))
    return out


# A line's partitioning: a Tables CSV upload's as written, a discovered table's as csv_of decides it. Not a column of
# the import.
PARTITION_COLUMNS = ("load_partitioned", "partition_col", "partition_size_mb")
# What a discovered table's partitioning is decided from (queries.source_rows_sql gives them; never a CSV column).
RECOMMENDATION_INPUTS = ("size_mb", "partition_candidate")
# The columns a discovered table carries that Import CSV doesn't read, which the plan reads per line: the load type
# discovery recommends, whether the connection's login could read the table, and its partitioning.
LINE_COLUMNS = ("load_type", "can_read") + PARTITION_COLUMNS
DISCOVERY_COLUMNS = ("src_connection", "src_host", "src_port", "secret_key", "src_database", "src_schema", "src_table",
                     "select_list", "primary_key", "cursor_column", "load_type", "can_read") + PARTITION_COLUMNS


NO_TABLES = "the selection takes no tables"


def no_tables_refusal(named_servers: List[str], source_servers: List[str]) -> str:
    """Why a selection takes no tables, for an API caller. When it names servers the source doesn't have, it says so
    and lists the source's server keys: a discovery through a JDBC host keys its server by the bare host, so a caller
    who sends host:port (as job groups spell it) learns the key to send. Otherwise the plain refusal. Names are
    compared without case, as the selection is matched."""
    have = {str(server).lower() for server in source_servers}
    unknown = list(dict.fromkeys(server for server in named_servers if str(server).lower() not in have))
    if not unknown:
        return NO_TABLES
    servers = ", ".join(sorted(source_servers, key=str.lower)) if source_servers else "none"
    return (f"{NO_TABLES}: no table matches {plural(len(unknown), 'server')} {', '.join(unknown)}: "
            f"this source's {plural(len(source_servers), 'server')} {'is' if len(source_servers) == 1 else 'are'} {servers}")
