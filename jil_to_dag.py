"""
JIL -> Airflow DAG generator (Phase 1 boilerplate)

Usage
    python jil_to_dag.py sample.jil --out generated_dags
    python jil_to_dag.py all_jobs.jil --out generated_dags --active-calendars active_calendars.txt

What it does
    1. Parse   : reads every insert_job and its attributes from the JIL file
    2. Group   : one definition per top-level BOX (nested boxes become task groups);
                 jobs without a box become a one-task DAG
    3. Check   : sorts each box into AUTO / REVIEW / MANUAL with the reasons
    4. Generate: renders templates/calendar_dag.py.j2 -> <out>/<dag_id>.py with a checksum header
                 (MANUAL boxes are NOT generated)
    5. Report  : <out>/migration_report.csv  (one row per box)
                 <out>/definitions/<dag_id>.json (the parsed definition - the master copy)

Everything specific to your platform (operator for commands, alert callback, default owner...)
is in the SETTINGS block and the template, so it can be changed in one place.
"""
from __future__ import annotations

import argparse
import csv
import hashlib
import json
import re
import sys
from dataclasses import dataclass, field
from pathlib import Path

import yaml
from jinja2 import Environment, FileSystemLoader, StrictUndefined
from zoneinfo import ZoneInfo

# ============================== SETTINGS ==============================
GENERATOR_VERSION = "0.1.0"
TEMPLATE_NAME = "calendar_dag.py.j2"
DEFAULT_OWNER = "airflow"
TIMEZONE_MAP_FILE = "timezone_map.yaml"   # AutoSys timezone -> IANA name (next to this script, or --timezone-map)
DEFAULT_TIMEOUT_MINUTES = None     # used when a job has no term_run_time; None = no timeout
SUPPORTED_JOB_TYPES = {"BOX", "CMD", "FW", "c", "b", "f"}   # long and short AutoSys names

# JIL attributes the generator understands. Anything else found in a job -> REVIEW (listed in the report)
KNOWN_ATTRS = {
    "insert_job", "update_job", "job_type", "box_name", "command", "machine", "owner", "permission",
    "date_conditions", "days_of_week", "start_times", "start_mins", "run_calendar", "exclude_calendar",
    "timezone", "condition", "description", "n_retrys", "term_run_time", "alarm_if_fail",
    "alarm_if_terminated", "std_out_file", "std_err_file", "watch_file", "watch_interval",
    "watch_file_min_size", "profile", "max_run_alarm", "min_run_alarm", "application", "group",
    "send_notification", "notification_emailaddress", "notification_msg", "priority",
    "box_success", "box_failure", "run_window", "must_start_times", "must_complete_times",
    "job_load", "auto_delete", "envvars", "ignore_condition", "fail_codes", "success_codes",
}
SOURCE_PROFILE = True             # JIL 'profile:' is sourced before the command (as AutoSys does)
SET_AUTO_JOB_NAME = True          # export AUTO_JOB_NAME=<job name> before the command (AutoSys sets it itself)
KEEP_AUTOSYS_LOG_FILES = False    # True: also write stdout/stderr to the JIL std_out_file / std_err_file
# Attributes the generator cannot convert yet -> box goes to MANUAL
# (box_success / box_failure are accepted when they are the AutoSys default: all succeed / any fails)
UNSUPPORTED_ATTRS = {"run_window", "start_mins", "ignore_condition"}
# Attributes accepted but not converted (only noted in the report, box stays AUTO)
IGNORED_ATTRS = {"permission", "std_out_file", "std_err_file", "alarm_if_terminated", "job_load",
                 "auto_delete", "application", "group", "notification_msg", "max_run_alarm",
                 "min_run_alarm", "must_start_times", "must_complete_times", "priority",
                 "fail_codes", "success_codes", "envvars", "send_notification"}
# ======================================================================

ATTR_RE = re.compile(r"(?:(?<=\s)|^)([a-z_]+)\s*:\s*", re.I)
COND_RE = re.compile(
    r"\b(s|success|f|failure|d|done|n|notrunning|t|terminated|e|exitcode|v|value)\s*"
    r"\(\s*([A-Za-z0-9_.#\-]+)\s*(?:,\s*([^)]*?))?\s*\)", re.I)
COND_SHORT = {"success": "s", "failure": "f", "done": "d", "notrunning": "n", "terminated": "t",
              "exitcode": "e", "value": "v"}
DOW = {"mo": "1", "tu": "2", "we": "3", "th": "4", "fr": "5", "sa": "6", "su": "0"}


# ------------------------------------------------------------------ 1. parse
def _strip_comments(text: str) -> str:
    text = re.sub(r"/\*.*?\*/", " ", text, flags=re.S)
    return "\n".join(line.split("#", 1)[0] if not line.lstrip().startswith(("command", "watch_file"))
                     else line for line in text.splitlines())


def parse_jil(text: str) -> list[dict]:
    """Return a list of jobs: {"name": ..., "attrs": {attr: value}} in file order."""
    jobs: list[dict] = []
    current = None
    for raw in _strip_comments(text).splitlines():
        line = raw.strip()
        if not line:
            continue
        matches = [m for m in ATTR_RE.finditer(line) if m.group(1).lower() in KNOWN_ATTRS or m.start() == 0]
        if not matches:
            if current is not None:            # continuation of the previous value
                last = list(current["attrs"])[-1]
                current["attrs"][last] += " " + line
            continue
        for i, m in enumerate(matches):
            key = m.group(1).lower()
            end = matches[i + 1].start() if i + 1 < len(matches) else len(line)
            value = line[m.end():end].strip().strip('"').strip()
            if key in ("insert_job", "update_job"):
                current = {"name": value, "attrs": {}, "action": key}
                jobs.append(current)
            elif current is not None:
                current["attrs"][key] = value
    return jobs


# ------------------------------------------------------------------ 2. group
@dataclass
class Box:
    name: str
    attrs: dict
    jobs: list = field(default_factory=list)          # direct children (jobs and nested boxes)
    category: str = "AUTO"
    reasons: list = field(default_factory=list)
    notes: set = field(default_factory=set)
    ignored: set = field(default_factory=set)


def group_boxes(jobs: list[dict]) -> list[Box]:
    boxes: dict[str, Box] = {}
    for j in jobs:
        if _job_type(j) == "BOX":
            boxes[j["name"]] = Box(j["name"], j["attrs"])
    tops: list[Box] = []
    for j in jobs:
        parent = j["attrs"].get("box_name")
        if parent:
            if parent not in boxes:
                stub = Box(parent, {})
                stub.category, stub.reasons = "MANUAL", [f"box {parent} is not defined in this JIL file"]
                boxes[parent] = stub
                tops.append(stub)
            boxes[parent].jobs.append(boxes.get(j["name"], j))
        elif _job_type(j) == "BOX":
            tops.append(boxes[j["name"]])
        else:                                   # standalone job -> its own one-task DAG
            b = Box(j["name"], {k: v for k, v in j["attrs"].items()
                                if k in ("date_conditions", "days_of_week", "start_times", "run_calendar",
                                         "exclude_calendar", "timezone", "owner", "description")})
            b.jobs.append(j)
            b.reasons.append("standalone job (no box): generated as a one-task DAG")
            b.category = "REVIEW"
            tops.append(b)
    return tops


def _job_type(job: dict) -> str:
    t = job["attrs"].get("job_type", "CMD").upper()
    return {"B": "BOX", "C": "CMD", "F": "FW"}.get(t, t)


def _all_jobs(box: Box) -> list[dict]:
    out = []
    for child in box.jobs:
        if isinstance(child, Box):
            out.extend(_all_jobs(child))
        else:
            out.append(child)
    return out


def _check_box_end(box: Box, names: set[str]):
    """box_success / box_failure: OK if they are the AutoSys default for the box's own jobs."""
    direct = {c.name if isinstance(c, Box) else c["name"] for c in box.jobs}
    for attr, fn, op in (("box_success", "s", "&"), ("box_failure", "f", "|")):
        text = box.attrs.get(attr)
        if not text:
            continue
        refs = COND_RE.findall(text)
        fns = {COND_SHORT.get(r[0].lower(), r[0].lower()) for r in refs}
        jobs = {r[1] for r in refs}
        other_op = "|" if op == "&" else "&"
        if fns == {fn} and jobs == direct and other_op not in text and not any(r[2] for r in refs):
            box.reasons.append(f"{attr} = AutoSys default ({'all jobs succeed' if fn == 's' else 'any job fails'}): "
                               f"same as Airflow, not converted")
        else:
            _flag(box, "MANUAL", f"{attr} '{text}' differs from the default: not supported")


def _command(a: dict, job_name: str) -> tuple[str, list[str]]:
    """Build the shell command as AutoSys would run it: source profile, set AUTO_JOB_NAME, run."""
    notes, parts = [], []
    cmd = a.get("command", "")
    if SOURCE_PROFILE and a.get("profile"):
        parts.append(f". {a['profile']}")
        notes.append("profile sourced before the command")
    if SET_AUTO_JOB_NAME and "AUTO_JOB_NAME" in cmd + a.get("std_out_file", "") + a.get("std_err_file", ""):
        parts.append(f"export AUTO_JOB_NAME={job_name}")
        notes.append("AUTO_JOB_NAME exported (AutoSys used to set it)")
    if KEEP_AUTOSYS_LOG_FILES and (a.get("std_out_file") or a.get("std_err_file")):
        out, err = a.get("std_out_file"), a.get("std_err_file")
        cmd = cmd + (f' >> "{out}"' if out else "") + (f' 2>> "{err}"' if err else "")
    parts.append(cmd)
    return " && ".join(parts), notes


def _all_boxes(box: Box) -> list[Box]:
    out = []
    for child in box.jobs:
        if isinstance(child, Box):
            out.append(child)
            out.extend(_all_boxes(child))
    return out


# ------------------------------------------------------------------ timezone map
TZ_MAP: dict[str, str | None] = {}
DEFAULT_TIMEZONE: str | None = None


def load_timezone_map(path: Path) -> None:
    """Read timezone_map.yaml and stop if any target is not a valid IANA name."""
    global TZ_MAP, DEFAULT_TIMEZONE
    data = yaml.safe_load(path.read_text(encoding="utf-8")) or {}
    TZ_MAP = {str(k): (str(v) if v is not None else None) for k, v in (data.get("mappings") or {}).items()}
    DEFAULT_TIMEZONE = data.get("default_timezone")
    bad = []
    for name in [v for v in TZ_MAP.values() if v] + ([DEFAULT_TIMEZONE] if DEFAULT_TIMEZONE else []):
        try:
            ZoneInfo(name)
        except Exception:
            bad.append(name)
    if bad:
        sys.exit(f"{path}: not valid IANA timezone names: {', '.join(sorted(set(bad)))}")


def _resolve_timezone(box: "Box") -> tuple[str | None, str | None]:
    """(AutoSys name, Airflow timezone_name). Flags the box when the name cannot be converted."""
    raw = (box.attrs.get("timezone") or "").strip().strip('"').strip("'")
    if not raw:
        return None, DEFAULT_TIMEZONE
    if raw not in TZ_MAP:
        _flag(box, "MANUAL", f"unknown timezone '{raw}': add it to {TIMEZONE_MAP_FILE}")
        return raw, None
    if TZ_MAP[raw] is None:
        _flag(box, "MANUAL", f"timezone '{raw}' has no agreed mapping yet in {TIMEZONE_MAP_FILE}")
        return raw, None
    return raw, TZ_MAP[raw]


# ------------------------------------------------------------------ 3. check + map
def _dag_id(name: str) -> str:
    return re.sub(r"[^a-z0-9_]+", "_", name.lower()).strip("_")


def _schedule(box: Box) -> dict:
    a = box.attrs
    autosys_tz, tz = _resolve_timezone(box)
    if a.get("date_conditions", "0").strip() not in ("1", "y", "yes"):
        return {"kind": "none", "timezone": tz}
    times = [t.strip().strip('"') for t in a.get("start_times", "00:00").split(",") if t.strip()]
    times = [t if len(t.split(":")[0]) == 2 else "0" + t for t in times]
    if a.get("run_calendar"):
        return {"kind": "calendar", "run_calendar": a["run_calendar"],
                "exclude_calendar": a.get("exclude_calendar") or None,
                "run_time": ",".join(times), "timezone": tz}
    dow = a.get("days_of_week", "all").lower()
    days = "*" if dow in ("all", "") else ",".join(DOW.get(d.strip()[:2], "?") for d in dow.split(","))
    if len(times) == 1:
        h, m = times[0].split(":")
        cron = f"{int(m)} {int(h)} * * {days}"
        return {"kind": "cron", "cron": cron, "timezone": tz, "exclude_calendar": a.get("exclude_calendar")}
    return {"kind": "cron_multi", "times": times, "days": days, "timezone": tz}


def _condition(job: dict, box_jobs: set[str], box: Box) -> dict | None:
    cond = job["attrs"].get("condition")
    if not cond:
        return None
    refs, cross = [], []

    def repl(m):
        fn, name, lookback = COND_SHORT.get(m.group(1).lower(), m.group(1).lower()), m.group(2), m.group(3)
        if lookback:
            box.category = "MANUAL"
            box.reasons.append(f"{job['name']}: look-back condition {m.group(0)} not supported")
        if fn in ("e", "v"):
            box.category = "MANUAL"
            box.reasons.append(f"{job['name']}: {m.group(0)} (exit code / global variable) not supported")
        if name in box_jobs:
            refs.append(name)
        else:
            cross.append(name)
        return f"{fn}('{name}')"

    text = COND_RE.sub(repl, cond)
    text = re.sub(r"\band\b", "&", text, flags=re.I)
    text = re.sub(r"\bor\b", "|", text, flags=re.I)
    if cross:
        _flag(box, "REVIEW", f"{job['name']}: condition refers to job(s) outside this box: {', '.join(cross)} "
                             f"(needs ExternalTaskSensor or Asset)")
    deps = sorted(set(refs))
    return {"expression": text, "depends_on": deps, "depends_on_vars": [_dag_id(n) for n in deps],
            "cross_box": sorted(set(cross))}


def _desc(text: str) -> str:
    text = text.strip().strip('"').strip()
    m = re.search(r"DESCRIPTION-\s*(.*)", text)
    return m.group(1).strip() if m else text


def _flag(box: Box, category: str, reason: str):
    order = {"AUTO": 0, "REVIEW": 1, "MANUAL": 2}
    if order[category] > order[box.category]:
        box.category = category
    box.reasons.append(reason)


def build_definition(box: Box) -> dict:
    jobs = _all_jobs(box)
    names = {j["name"] for j in jobs} | {c.name for c in _all_boxes(box)}
    sched = _schedule(box)
    sched["autosys_timezone"] = (box.attrs.get("timezone") or "").strip().strip('"').strip("'") or None
    if sched["kind"] == "cron_multi":
        _flag(box, "REVIEW", f"several start_times {sched['times']} without a calendar: generated as one cron per time")
    if sched["kind"] == "cron" and sched.get("exclude_calendar"):
        _flag(box, "MANUAL", "exclude_calendar without run_calendar is not supported")
    if sched.get("timezone") and any(sched["timezone"].startswith(p) for p in ("America/", "Etc/GMT+")):
        _flag(box, "REVIEW", f"timezone {sched['timezone']} is behind UTC: see the GET_RUN_DATES timezone limitation")

    # walk nested boxes in order, keeping task groups
    def walk(b: Box) -> list[dict]:
        items = []
        for child in b.jobs:
            if isinstance(child, Box):
                for k in child.attrs:
                    if k in UNSUPPORTED_ATTRS:
                        _flag(box, "MANUAL", f"nested box {child.name}: attribute {k} not supported")
                group = {"group": child.name, "group_id": _dag_id(child.name), "items": walk(child),
                         "task_var": _dag_id(child.name), "job_name": child.name, "condition": None}
                if child.attrs.get("condition"):
                    group["condition"] = _condition({"name": child.name, "attrs": child.attrs}, names, box)
                    _flag(box, "REVIEW", f"nested box {child.name} has a condition: generated on the task group "
                                         f"(confirm condition_check accepts a TaskGroup)")
                items.append(group)
            else:
                items.append(job_def(child))
        return items

    def job_def(j: dict) -> dict:
        a, jt = j["attrs"], _job_type(j)
        if jt not in {"CMD", "FW"}:
            _flag(box, "MANUAL", f"{j['name']}: job_type {jt} not supported")
        for k in a:
            if k in UNSUPPORTED_ATTRS:
                _flag(box, "MANUAL", f"{j['name']}: attribute {k} not supported")
            elif k not in KNOWN_ATTRS:
                _flag(box, "REVIEW", f"{j['name']}: unknown attribute {k} (not converted)")
            elif k in IGNORED_ATTRS:
                box.ignored.add(k)
        timeout = a.get("term_run_time") or DEFAULT_TIMEOUT_MINUTES
        full_cmd, cmd_notes = _command(a, j["name"])
        box.notes.update(cmd_notes)
        return {
            "job_name": j["name"],
            "task_var": _dag_id(j["name"]),
            "job_type": jt,
            "command": full_cmd,
            "machine": a.get("machine", ""),
            "owner": a.get("owner"),
            "retries": int(a.get("n_retrys", 0) or 0),
            "timeout_minutes": int(timeout) if timeout else None,
            "watch_file": a.get("watch_file"),
            "watch_interval": int(a.get("watch_interval", 60) or 60),
            "alarm_if_fail": a.get("alarm_if_fail", "0") in ("1", "y", "yes"),
            "email": a.get("notification_emailaddress"),
            "description": _desc(a.get("description", "")),
            "condition": _condition(j, names, box),
        }

    for k in box.attrs:
        if k in UNSUPPORTED_ATTRS:
            _flag(box, "MANUAL", f"box {box.name}: attribute {k} not supported")
        elif k in IGNORED_ATTRS:
            box.ignored.add(k)
    _check_box_end(box, names)
    if sched["kind"] != "none" and not sched.get("autosys_timezone") and not DEFAULT_TIMEZONE:
        _flag(box, "REVIEW", "no timezone in the JIL: AutoSys used its server timezone; the DAG uses the Airflow "
                             f"default - set default_timezone in {TIMEZONE_MAP_FILE}")
    items = walk(box)
    if box.notes:
        box.reasons.append("; ".join(sorted(box.notes)))
    if box.ignored:
        box.reasons.append("not converted: " + ", ".join(sorted(box.ignored)))

    def flat(its):
        for it in its:
            if "group" in it:
                yield it
                yield from flat(it["items"])
            else:
                yield it
    all_items = list(flat(items))
    uses = {
        "ssh": any(i.get("job_type") == "CMD" for i in all_items),
        "fw": any(i.get("job_type") == "FW" for i in all_items),
        "group": any("group" in i for i in all_items),
        "timeout": any(i.get("timeout_minutes") for i in all_items),
        "condition": any(i.get("condition") for i in all_items),
    }
    return {
        "uses": uses,
        "box_name": box.name,
        "dag_id": _dag_id(box.name),
        "owner": box.attrs.get("owner") or next((j["attrs"].get("owner") for j in jobs if j["attrs"].get("owner")),
                                                 DEFAULT_OWNER),
        "description": _desc(box.attrs.get("description", "")),
        "schedule": sched,
        "items": items,
        "jobs_count": len(jobs),
        "generator_version": GENERATOR_VERSION,
    }


# ------------------------------------------------------------------ 4. generate
def render(defn: dict, source: str) -> str:
    env = Environment(loader=FileSystemLoader(Path(__file__).parent / "templates"),
                      undefined=StrictUndefined, trim_blocks=True, lstrip_blocks=True, keep_trailing_newline=True)
    env.filters["py"] = repr                     # Python string literal, e.g. 's(\'A\') & d(\'B\')'
    body = env.get_template(TEMPLATE_NAME).render(d=defn)
    body = re.sub(r"\n[ \t]*\n(?:[ \t]*\n)+", "\n\n", body)          # at most one blank line
    body = re.sub(r"\n+(@dag\()", r"\n\n\n\1", body)                   # two blank lines before the DAG
    body = re.sub(r"\n+(" + defn["dag_id"] + r"\(\)\n)$", r"\n\n\n\1", body)
    compile(body, f"{defn['dag_id']}.py", "exec")                    # generated code must be valid Python
    digest = hashlib.sha256(body.encode("utf-8")).hexdigest()
    header = (f"# GENERATED FROM JIL: {defn['box_name']}  (source: {source})\n"
              f"# generator v{defn['generator_version']}  -  DO NOT EDIT: regenerate from the JIL instead\n"
              f"# CHECKSUM: {digest}\n")
    return header + body


def check_calendars(defn: dict, active: set[str] | None, box: Box):
    if active is None:
        return
    s = defn["schedule"]
    for key in ("run_calendar", "exclude_calendar"):
        name = s.get(key)
        if name and name not in active:
            _flag(box, "MANUAL", f"{key} '{name}' not found or not active in the calendar DB")


# ------------------------------------------------------------------ main
def main(argv=None):
    p = argparse.ArgumentParser(description="Convert AutoSys JIL to Airflow DAG files")
    p.add_argument("jil", help="JIL file (e.g. output of: autorep -J ALL -q)")
    p.add_argument("--out", default="generated_dags", help="output folder")
    p.add_argument("--timezone-map", default=str(Path(__file__).parent / TIMEZONE_MAP_FILE),
                   help="YAML file: AutoSys timezone -> IANA name")
    p.add_argument("--active-calendars", help="text file with one active calendar name per line "
                                              "(e.g. SELECT calendar_name FROM calendar.calendar WHERE status='A')")
    args = p.parse_args(argv)

    load_timezone_map(Path(args.timezone_map))
    out = Path(args.out)
    (out / "definitions").mkdir(parents=True, exist_ok=True)
    active = None
    if args.active_calendars:
        active = {l.strip() for l in Path(args.active_calendars).read_text().splitlines() if l.strip()}

    jobs = parse_jil(Path(args.jil).read_text(encoding="utf-8"))
    boxes = group_boxes(jobs)
    rows = []
    for box in boxes:
        defn = build_definition(box)
        check_calendars(defn, active, box)
        (out / "definitions" / f"{defn['dag_id']}.json").write_text(json.dumps(defn, indent=2))
        dag_file = ""
        if box.category != "MANUAL":
            dag_file = f"{defn['dag_id']}.py"
            (out / dag_file).write_text(render(defn, Path(args.jil).name), encoding="utf-8")
        rows.append({"box": box.name, "dag_id": defn["dag_id"], "jobs": defn["jobs_count"],
                     "autosys_timezone": defn["schedule"].get("autosys_timezone") or "(none)",
                     "airflow_timezone": defn["schedule"].get("timezone") or "(Airflow default)",
                     "category": box.category, "dag_file": dag_file or "(not generated)",
                     "reasons": " | ".join(dict.fromkeys(box.reasons)) or "-"})

    with open(out / "migration_report.csv", "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=list(rows[0]) if rows else ["box"])
        w.writeheader()
        w.writerows(rows)
    for r in rows:
        print(f"{r['category']:<7} {r['box']:<30} jobs={r['jobs']:<3} {r['dag_file']:<28} {r['reasons']}")
    print(f"\n{len(rows)} box(es): " + ", ".join(
        f"{c} {sum(1 for r in rows if r['category'] == c)}" for c in ("AUTO", "REVIEW", "MANUAL")) +
          f"   report: {out / 'migration_report.csv'}")


if __name__ == "__main__":
    sys.exit(main())
