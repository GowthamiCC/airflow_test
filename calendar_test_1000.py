"""
Airflow DAG file - 1000-DAG calendar load test (Airflow 3.0). Re-runnable at any time.
Self-contained: does NOT need calendar_load_test_common.py.

WHERE TO PUT YOUR CALENDARS
  In THIS file, in the section "FILL IN YOUR CALENDARS HERE" below. Deploy, then:
    * the test runs once automatically after deploy, and
    * click "Trigger" on cal1000_v1_launch any time to run it again (no form - it uses this file).
  The run/exclude combinations are generated from your lists each time the launcher runs.

DAG ids (TEST_ID = "v1"):
  cal1000_v1_launch             <- TRIGGER THIS to run again (also runs once on deploy)
  cal1000_v1_0001 ... _1000     <- the test DAGs (their calendars are decided per launch)
  cal1000_v1_summary            <- OPEN THIS for the results

How it runs
  * The launcher emits one Airflow ASSET event ("go") carrying the combinations and a new batch id.
    All test DAGs and the summary are scheduled on that asset -> they start together.
  * Each test DAG builds CustomCalendarTimetables for its combination, times the fetch, records
    WHERE the dates came from, holds, and reports its result as an asset event ("results").
    The summary waits for all results of THAT batch only.

How "where the dates came from" is proven (two independent checks, both printed per DAG):
  1. Your timetable's own log lines, captured during the fetch:
       "Invoking GET_RUN_DATES ..."           -> a real DB call
       "Cache refreshed from variable ..."    -> Airflow Variable cache
  2. Counted calls to your timetable's cache methods on that object:
       _read_metadata_cache  (Variable cache read, and whether it returned data)
       _write_metadata_cache (called by your code right after a DB fetch returned dates)
  The summary adds up "GET_RUN_DATES calls" - compare it with the call count on the DB side
  for the test window (DB query log / statistics) for a fully independent confirmation.

For ALL 1000 to really run at the same time, Airflow must allow it (the DAG file cannot):
  * POOL below must have >= num_dags free slots (default_pool has 550). Create a pool with
    1000+ slots in Admin -> Pools (e.g. "cal1000_pool") and set POOL to it.
  * [core] parallelism must be >= num_dags, and Kubernetes must be able to run that many pods.
  The summary shows "peak running together" so you can see what you actually got.

Raw results in SQL (PostgreSQL), if ever needed:
  SELECT ae.extra->>'dag_id', ae.extra->>'run_calendar', ae.extra->>'exclude_calendar',
         ae.extra->>'fetch_ms', ae.extra->>'source', ae.extra->>'total_s'
  FROM asset_event ae JOIN asset a ON a.id = ae.asset_id
  WHERE a.name = 'cal1000_v1_results' AND ae.extra->>'batch_id' = '<batch id from the summary>';
"""
from collections import Counter, defaultdict
from datetime import datetime, timedelta, timezone
import logging
import socket
import threading
import time

from airflow.sdk import DAG, Asset
from airflow.providers.standard.operators.python import PythonOperator
from airflow.providers.standard.sensors.python import PythonSensor

try:
    from airflow.sdk import PokeReturnValue
except ImportError:  # older layout
    from airflow.sensors.base import PokeReturnValue

# ====================== FILL IN YOUR CALENDARS HERE ======================
# Run calendar names - one per line, in quotes, each followed by a comma.
RUN_CALENDARS = [
    "prf_nyse_business_next_day",
    # "<run_calendar_2>",
    # "<run_calendar_3>",
]

# Exclude calendar names - same format. Leave the list empty [] for run calendars only.
EXCLUDE_CALENDARS = [
    "nyse_holidays",
    # "<exclude_calendar_2>",
]

INCLUDE_RUN_ONLY = True          # True = also test every run calendar WITHOUT an exclude calendar
COMBINATION_MODE = "cross"       # "cross" = every run x every exclude | "pairs" = matched by position
NUM_DAGS = 10                    # how many test DAGs to create and run: try 10 first, then 1000
CACHE_MODE = "use_cache"         # "use_cache"    = normal behaviour (RAM -> Variable cache -> DB)
                                 # "bypass_cache" = real GET_RUN_DATES DB call in every DAG
HOLD_SECONDS = 60                # how long each DAG stays running so they overlap (1000 DAGs: 240)
# =========================================================================

# =============================== OTHER SETTINGS ==========================
TEST_ID = "v1"
POOL = "default_pool"            # set to a pool with >= 1000 slots for full parallel (see header)
MAX_WAIT_SECONDS = 5400          # summary stops waiting after 90 min
SHOW_EVERY_DAG = True            # summary: one highlighted line per DAG
# =========================================================================

START_DATE = datetime(2026, 12, 1, tzinfo=timezone.utc)
MAX_DAGS = max(1, int(NUM_DAGS))  # exactly NUM_DAGS test DAGs are created
PREFIX = f"cal1000_{TEST_ID}"
GO = Asset(f"{PREFIX}_go")
RESULTS = Asset(f"{PREFIX}_results")
WIDTH = max(4, len(str(MAX_DAGS)))
SLOT_IDS = [f"{PREFIX}_{i:0{WIDTH}d}" for i in range(1, MAX_DAGS + 1)]
log = logging.getLogger("airflow.task")
BAR = "█" * 100


# ------------------------------------------------------------------ helpers
def _clean_list(values):
    if isinstance(values, str):                       # tolerate "a, b, c" typed in one line
        values = values.replace("\n", ",").split(",")
    out = []
    for v in values or []:
        v = str(v).strip()
        if v and v not in out:
            out.append(v)
    return out


def build_combinations(run_calendars, exclude_calendars, include_run_only=True, mode="cross"):
    """[(run_calendar, exclude_calendar_or_None), ...] generated at run time from your lists."""
    runs, excls = _clean_list(run_calendars), _clean_list(exclude_calendars)
    left = [c for c in runs + excls if "<" in c or ">" in c]
    if left:
        raise ValueError(f"Replace the placeholder calendar names in the file: {left}")
    if not runs:
        raise ValueError("RUN_CALENDARS is empty - add at least one run calendar")
    combos = [(r, None) for r in runs] if (include_run_only or not excls) else []
    if excls:
        if mode == "pairs":
            n = max(len(runs), len(excls))
            combos += [(runs[i % len(runs)], excls[i % len(excls)]) for i in range(n)]
        else:
            combos += [(r, e) for r in runs for e in excls]
    return combos


def _ms(v):
    return "n/a" if v is None else f"{round(v * 1000)} ms"


def _pct(values, p):
    if not values:
        return None
    s = sorted(values)
    return s[max(0, min(len(s) - 1, round(p / 100 * (len(s) - 1))))]


def _launch_info(context):
    """The 'go' event extra (lists, batch id, settings) that started this run."""
    try:
        for _asset, events in (context.get("triggering_asset_events") or {}).items():
            for ev in reversed(list(events)):
                extra = getattr(ev, "extra", None) or {}
                if extra.get("batch_id"):
                    return extra
    except Exception:
        pass
    combos = build_combinations(RUN_CALENDARS, EXCLUDE_CALENDARS, INCLUDE_RUN_ONLY, COMBINATION_MODE)
    return {"batch_id": f"manual-{context.get('run_id')}", "combos": [list(c) for c in combos],
            "num_dags": max(1, min(NUM_DAGS, MAX_DAGS)), "cache_mode": CACHE_MODE, "hold_seconds": HOLD_SECONDS}


class _LogCapture(logging.Handler):
    """Collects log messages written while the timetable runs (to see where dates came from).

    Only messages from THIS thread are kept, so nothing else running in the same process
    can be mistaken for this DAG's fetch.
    """

    def __init__(self):
        super().__init__(level=logging.DEBUG)
        self.messages = []
        self.thread_id = threading.get_ident()

    def emit(self, record):
        try:
            if record.thread == self.thread_id:
                self.messages.append(record.getMessage())
        except Exception:
            pass


def _instrument(tt, module, bypass):
    """Count calls to THIS timetable object's cache methods (check no. 2) and, in bypass mode,
    make it skip every cache and not write the shared Variable cache.

    Returns a dict that is filled in while next_dagrun_info() runs.
    """
    c = {"var_reads": 0, "var_hits": 0, "db_writes": 0, "patched_read": False, "patched_write": False,
         "cleared": []}
    if bypass:
        for name in ("_PROCESS_CACHE", "_EMPTY_RESULT_BACKOFF"):      # fresh pod anyway; be sure
            store = getattr(module, name, None)
            if isinstance(store, dict):
                store.clear()
                c["cleared"].append(name)

    orig_read = getattr(tt, "_read_metadata_cache", None)
    if callable(orig_read):
        def read(*a, **k):
            c["var_reads"] += 1
            rec = None if bypass else orig_read(*a, **k)              # bypass: Variable cache "empty"
            if rec is not None:
                c["var_hits"] += 1
            return rec
        tt._read_metadata_cache = read
        c["patched_read"] = True

    orig_write = getattr(tt, "_write_metadata_cache", None)
    record_cls = getattr(module, "_CacheRecord", None)
    if callable(orig_write):
        def write(dates, *a, **k):
            c["db_writes"] += 1                       # your code calls this right after a DB fetch
            if bypass and record_cls is not None:     # bypass: do NOT touch the real Variable
                return record_cls(fetched_at=time.time(), dates=dates)
            return orig_write(dates, *a, **k)
        tt._write_metadata_cache = write
        c["patched_write"] = True
    return c


def _decide_source(messages, c):
    """Combine both checks into one answer + human-readable evidence."""
    db_log = [m for m in messages if "get_run_dates" in m.lower()]
    var_log = [m for m in messages if "from variable" in m.lower()]
    db_calls = sum(1 for m in db_log if "invok" in m.lower()) or (1 if db_log else 0)

    if db_log or c["db_writes"]:
        source = "DB (GET_RUN_DATES)"
    elif var_log or c["var_hits"]:
        source = "VARIABLE CACHE"
    elif c["patched_read"] and c["var_reads"] == 0:
        source = "RAM CACHE"
    else:
        source = "UNKNOWN"

    # do the two checks agree?
    if source.startswith("DB"):
        agree = bool(db_log) and (c["db_writes"] > 0 or any("no " in m.lower() for m in db_log))
    elif source == "VARIABLE CACHE":
        agree = bool(var_log) and c["var_hits"] > 0
    elif source == "RAM CACHE":
        agree = not db_log and not var_log
    else:
        agree = False
    if not (c["patched_read"] and c["patched_write"]):
        agree = None                                  # method check not available -> logs only

    log_ev = (db_log[0] if db_log else var_log[0] if var_log else "no calendar log line")[:140]
    calls_ev = (f"Variable reads {c['var_reads']} (with data {c['var_hits']}), "
                f"DB-result writes {c['db_writes']}" if c["patched_read"] or c["patched_write"]
                else "cache methods not found")
    return source, db_calls, agree, log_ev, calls_ev


# ------------------------------------------------------------------ launcher
def launch(**context):
    import secrets

    combos = build_combinations(RUN_CALENDARS, EXCLUDE_CALENDARS, INCLUDE_RUN_ONLY, COMBINATION_MODE)
    num = max(1, min(int(NUM_DAGS), MAX_DAGS))
    now = datetime.now(timezone.utc)
    batch = f"{now:%Y%m%dT%H%M%S}{now.microsecond // 1000:03d}-{secrets.token_hex(3)}"
    extra = {
        "batch_id": batch,
        "combos": [list(c) for c in combos],
        "num_dags": num,
        "cache_mode": CACHE_MODE,
        "hold_seconds": int(HOLD_SECONDS),
        "launched_utc": now.isoformat(timespec="milliseconds"),
    }
    context["outlet_events"][GO].extra = extra

    per = Counter((i % len(combos)) for i in range(num))
    log.warning(BAR)
    log.warning(f"██  LAUNCHED BATCH {batch}")
    log.warning(f"██  {num} test DAGs   {len(combos)} calendar combinations   cache_mode={extra['cache_mode']}"
                f"   hold={extra['hold_seconds']}s   pool={POOL}")
    log.warning(BAR)
    log.warning(f"██  {'#':>4}  {'RUN CALENDAR':<36} {'EXCLUDE CALENDAR':<30} DAGs")
    for i, (r, e) in enumerate(combos):
        log.warning(f"██  {i + 1:>4}  {r:<36} {(e or '-'):<30} {per.get(i, 0)}")
    if len(combos) > num:
        log.error(f"██  {len(combos) - num} combinations get NO DAG - raise num_dags or shorten the lists")
    log.warning(f"██  results: open {PREFIX}_summary")
    log.warning(BAR)
    return {"batch_id": batch, "num_dags": num, "combinations": len(combos)}


# ------------------------------------------------------------------ test task (one per DAG)
def probe(slot, **context):
    from airflow.timetables.base import TimeRestriction
    import custom_calendar_timetable as ctt_module
    from custom_calendar_timetable import CustomCalendarTimetables

    info = _launch_info(context)
    batch, num, combos = info["batch_id"], int(info["num_dags"]), info["combos"]
    dag_id = context["dag"].dag_id
    if slot > num:
        log.info(f"[CAL1000] {dag_id}: not used in batch {batch} (num_dags={num}) - skipping")
        return {"batch_id": batch, "dag_id": dag_id, "skipped": True}

    run_cal, excl_cal = combos[(slot - 1) % len(combos)]
    settings = {"run_calendar": run_cal}
    if excl_cal:
        settings["exclude_calendar"] = excl_cal
    bypass = info.get("cache_mode") == "bypass_cache"
    hold = int(info.get("hold_seconds", HOLD_SECONDS))
    started = datetime.now(timezone.utc)

    # ---- FETCH: build the timetable and ask for the next run, exactly like the scheduler ----
    cap = _LogCapture()
    root = logging.getLogger()
    root.addHandler(cap)
    counts = {"var_reads": 0, "var_hits": 0, "db_writes": 0, "patched_read": False,
              "patched_write": False, "cleared": []}
    t0 = time.perf_counter()
    try:
        tt = CustomCalendarTimetables(**settings)
        counts = _instrument(tt, ctt_module, bypass)
        nxt = tt.next_dagrun_info(
            last_automated_data_interval=None,
            restriction=TimeRestriction(earliest=started, latest=None, catchup=False),
        )
        fetch_sec, error = round(time.perf_counter() - t0, 3), None
        next_run = str(nxt.run_after) if nxt else None
    except Exception as exc:
        fetch_sec, error, next_run = round(time.perf_counter() - t0, 3), f"{type(exc).__name__}: {exc}", None
    finally:
        root.removeHandler(cap)
    source, db_calls, agree, log_ev, calls_ev = _decide_source(cap.messages, counts)

    set_name = "run only" if not excl_cal else "run + exclude"
    ver_txt = {True: "verified", False: "NOT verified - checks disagree", None: "from log lines only"}[agree]
    problem = bool(error or next_run is None or agree is False)
    emit = log.error if problem else log.warning          # yellow = fine, red = look at this DAG
    emit(BAR)
    emit(f"██  FETCH TIME        : {'FAILED' if error else _ms(fetch_sec)}" + ("" if error else f"   ({fetch_sec} s)"))
    emit(f"██  SOURCE            : {source}   ({ver_txt})")
    emit(f"██  run_calendar      : {run_cal}")
    emit(f"██  exclude_calendar  : {excl_cal or '-'}")
    emit(f"██  next run          : " + (error if error else (next_run or "NONE - no error raised; calendar missing in DB or no future dates")))
    emit(BAR)
    log.info(f"[CAL1000] details - {dag_id} ({set_name})   batch {batch}   cache_mode={info.get('cache_mode')}\n"
             f"  evidence 1 (your timetable's log line): {log_ev}\n"
             f"  evidence 2 (cache method calls)       : {calls_ev}\n"
             f"  result                                : {source} - {ver_txt}")
    if bypass and not counts["patched_read"]:
        log.error("██  bypass could not be applied (cache methods not found) - the source above is the real one")

    dag_run = context.get("dag_run")
    run_start = getattr(dag_run, "start_date", None) or getattr(dag_run, "queued_at", None)
    lag = round((started - run_start).total_seconds(), 2) if run_start else None

    time.sleep(hold)   # keeps all DAGs running at the same time

    finished = datetime.now(timezone.utc)
    run_s = round((finished - started).total_seconds(), 2)
    total = None if lag is None else round(lag + run_s, 2)
    emit(f"██  DAG RUN TIME      : TOTAL {total} s   (pod start {lag} s + task {run_s} s incl. {hold} s hold)")
    emit(BAR)

    result = {
        "batch_id": batch, "dag_id": dag_id, "slot": slot, "set": set_name,
        "run_calendar": run_cal, "exclude_calendar": excl_cal,
        "fetch_sec": fetch_sec, "fetch_ms": round(fetch_sec * 1000), "source": source, "db_calls": db_calls,
        "verified": agree, "evidence_log": log_ev, "evidence_calls": calls_ev,
        "var_reads": counts["var_reads"], "var_hits": counts["var_hits"], "db_writes": counts["db_writes"],
        "next_run_after": next_run, "error": error,
        "started_utc": started.isoformat(timespec="milliseconds"),
        "finished_utc": finished.isoformat(timespec="milliseconds"),
        "lag_s": lag, "hold_s": hold, "run_s": run_s, "total_s": total,
        "host": socket.gethostname(),
    }
    context["outlet_events"][RESULTS].extra = result     # -> read by the summary
    return result


# ------------------------------------------------------------------ summary: wait, then report
def wait_for_results(**context):
    """Sensor (reschedule mode): done when all results of this batch are in, or time is up."""
    info = _launch_info(context)
    batch, num = info["batch_id"], int(info["num_dags"])
    expected = set(SLOT_IDS[:num])
    found = {}
    events = context["inlet_events"][RESULTS]
    try:
        recent = list(events[-(MAX_DAGS * 3):])
    except Exception:
        recent = list(events)
    for ev in recent:
        ex = getattr(ev, "extra", None) or {}
        if ex.get("batch_id") == batch and ex.get("dag_id") in expected and not ex.get("skipped"):
            found[ex["dag_id"]] = ex

    dag_run = context.get("dag_run")
    start = getattr(dag_run, "start_date", None) or datetime.now(timezone.utc)
    waited = int((datetime.now(timezone.utc) - start).total_seconds())
    done = len(found) == len(expected) or waited >= MAX_WAIT_SECONDS
    log.info(f"[CAL1000-SUMMARY] batch {batch}: {len(found)}/{len(expected)} DAGs reported "
             f"(waited {waited}s){'  -> done' if done else ''}")
    return PokeReturnValue(is_done=done, xcom_value={"info": info, "results": list(found.values())})


def summarize(**context):
    data = context["ti"].xcom_pull(task_ids="wait_for_results") or {}
    info, rows = data.get("info", {}), data.get("results", [])
    batch, num = info.get("batch_id", "?"), int(info.get("num_dags", 0))
    expected = SLOT_IDS[:num]
    by_id = {r["dag_id"]: r for r in rows}
    missing = [d for d in expected if d not in by_id]

    ok = [r for r in rows if not r.get("error")]
    fetch = [r["fetch_sec"] for r in ok if r.get("fetch_sec") is not None]
    errors = [r for r in rows if r.get("error")]
    no_next = [r for r in ok if not r.get("next_run_after")]
    totals = [r["total_s"] for r in rows if r.get("total_s") is not None]
    runs = [r["run_s"] for r in rows if r.get("run_s") is not None]
    lags = [r["lag_s"] for r in rows if r.get("lag_s") is not None]

    ev = []
    for r in rows:
        ev += [(datetime.fromisoformat(r["started_utc"]), 1), (datetime.fromisoformat(r["finished_utc"]), -1)]
    peak = cur = 0
    for _, d in sorted(ev, key=lambda e: (e[0], e[1])):
        cur += d
        peak = max(peak, cur)
    starts = [datetime.fromisoformat(r["started_utc"]) for r in rows]
    ends = [datetime.fromisoformat(r["finished_utc"]) for r in rows]
    spread = round((max(starts) - min(starts)).total_seconds(), 1) if starts else None
    wall = round((max(ends) - min(starts)).total_seconds(), 1) if starts else None

    src_count = Counter(r.get("source") for r in rows)
    ver = Counter({True: "YES", False: "NO", None: "PARTLY"}[r.get("verified")] for r in rows)
    db_calls_total = sum(r.get("db_calls") or 0 for r in rows)
    var_reads = sum(r.get("var_reads") or 0 for r in rows)
    var_hits = sum(r.get("var_hits") or 0 for r in rows)
    db_writes = sum(r.get("db_writes") or 0 for r in rows)
    bypass_mode = info.get("cache_mode") == "bypass_cache"

    groups = defaultdict(list)
    for r in rows:
        groups[(r.get("run_calendar") or "-", r.get("exclude_calendar") or "-")].append(r)
    inconsistent = sum(1 for rs in groups.values()
                       if len({str(x.get("next_run_after")) for x in rs if not x.get("error")}) > 1)

    def avg(v):
        return sum(v) / len(v) if v else None

    def stats(vals):
        if not vals:
            return "MIN n/a   AVG n/a   P95 n/a   MAX n/a"
        return f"MIN {_ms(min(vals))}   AVG {_ms(avg(vals))}   P95 {_ms(_pct(vals, 95))}   MAX {_ms(max(vals))}"

    def secs(vals):
        return "n/a" if not vals else f"min {min(vals)} s   avg {round(avg(vals), 1)} s   max {max(vals)} s"

    short = {"DB (GET_RUN_DATES)": "DB", "VARIABLE CACHE": "VARIABLE CACHE", "RAM CACHE": "RAM CACHE"}
    src_txt = "   ".join(f"{short.get(k, k)} {v}" for k, v in sorted(src_count.items(), key=lambda kv: -kv[1]))

    issues = []
    if missing:
        issues.append(f"{len(missing)} missing")
    if errors:
        issues.append(f"{len(errors)} errors")
    if no_next:
        issues.append(f"{len(no_next)} NO NEXT RUN")
    if inconsistent:
        issues.append(f"{inconsistent} inconsistent")
    if ver.get("NO"):
        issues.append(f"{ver['NO']} unverified source")
    if rows and peak < num:
        issues.append(f"only {peak}/{num} ran together")
    status = "OK" if not issues else "CHECK: " + ", ".join(issues)

    def banner(title):
        emit = log.warning if not issues else log.error          # yellow = OK, red = something to check
        emit(BAR)
        emit(f"██  {title}   batch {batch}   cache_mode={info.get('cache_mode')}")
        emit(BAR)
        emit(f"██  STATUS          {status}")
        emit(f"██  DAGs            {len(rows)}/{num} reported   {len(groups)} calendar combinations")
        emit(f"██  FETCH TIME      avg {_ms(avg(fetch))}   max {_ms(max(fetch) if fetch else None)}   "
             f"(time to get the dates, whatever the source)")
        emit(f"██  SOURCE          {src_txt or 'n/a'}   (verified {ver.get('YES', 0)}/{len(rows)})")
        emit(f"██  DAG RUN TIME    avg {round(avg(totals), 1) if totals else 'n/a'} s   "
             f"max {max(totals) if totals else 'n/a'} s   "
             f"(= {info.get('hold_seconds')} s hold + avg {round(avg(lags), 1) if lags else 'n/a'} s pod start)")
        emit(f"██  PARALLEL        {peak} of {num} ran together")
        emit(BAR)

    # ==== 1) RESULT BANNER (the only highlighted part when all is fine) ====
    banner(">>> CALENDAR TEST RESULT <<<")

    # ==== 2) details - plain lines ====
    d = ["", "FETCH TIME (time to get the calendar dates, whatever the source)",
         f"  all DAGs        {stats(fetch)}"]
    for set_name in ("run only", "run + exclude"):
        vals = [r["fetch_sec"] for r in ok if r["set"] == set_name]
        if vals:
            d.append(f"  {set_name:<15} {stats(vals)}   ({len(vals)} DAGs)")
    for source in sorted({r.get("source") for r in ok if r.get("source")}):
        vals = [r["fetch_sec"] for r in ok if r.get("source") == source]
        d.append(f"  from {short.get(source, source):<10} {stats(vals)}   ({len(vals)} DAGs)")
    d += ["", "SOURCE - where the dates came from (checked two ways in every DAG: log lines + cache method calls)",
          f"  {src_txt}",
          f"  verified: YES {ver.get('YES', 0)}   NO {ver.get('NO', 0)}   PARTLY {ver.get('PARTLY', 0)}",
          f"  GET_RUN_DATES calls made by the test DAGs: {db_calls_total}"
          "   (compare with the DB's own call count for the test window)",
          f"  Variable cache reads {var_reads} (returned data {var_hits})   DB results written to the cache: "
          + ("0 (bypass mode - real Variable never written)" if bypass_mode else str(db_writes))]
    if starts:
        d.append(f"  test window (UTC): {min(starts).isoformat(timespec='seconds')} -> "
                 f"{max(ends).isoformat(timespec='seconds')}")
    d += ["", "DAG RUN TIME",
          f"  total (DAG run)       {secs(totals)}",
          f"  task                  {secs(runs)}   (includes {info.get('hold_seconds')} s hold)",
          f"  start lag (pod start) {secs(lags)}",
          f"  parallel              peak {peak} of {num} together   start spread {spread} s   "
          f"first start -> last finish {wall} s"]
    if rows and peak < num:
        d.append(f"  -> not all ran at once: check pool '{POOL}' slots, [core] parallelism, Kubernetes capacity, "
                 f"or raise HOLD_SECONDS above the start spread ({spread} s)")

    d += ["", "PER CALENDAR COMBINATION (same combination must give ONE next run)"]
    hdr = (f"  {'RUN CALENDAR':<34} {'EXCLUDE CALENDAR':<28} {'DAGs':>5}  {'FETCH avg':>10} {'max':>8}  "
           f"{'DAG RUN avg':>11}  {'source (DAGs)':<24} NEXT RUN")
    d += [hdr, "  " + "-" * (len(hdr) - 2)]
    for (run_cal, excl_cal), rs in sorted(groups.items()):
        good = [x for x in rs if not x.get("error")]
        vals = [x["fetch_sec"] for x in good]
        tots = [x["total_s"] for x in rs if x.get("total_s") is not None]
        nexts = sorted({str(x.get("next_run_after")) for x in good})
        srcs = Counter(short.get(x.get("source"), x.get("source")) for x in good)
        src = "  ".join(f"{k} {v}" for k, v in sorted(srcs.items(), key=lambda kv: -kv[1])) or "-"
        nxt = "-" if not nexts else (nexts[0] if len(nexts) == 1 else f"{len(nexts)} DIFFERENT")
        nxt = "NONE (no next run)" if nxt == "None" else nxt
        mark = "   <-- check" if (len(good) != len(rs) or len(nexts) != 1 or nxt.startswith("NONE")) else ""
        d.append(f"  {run_cal[:34]:<34} {excl_cal[:28]:<28} {len(rs):>5}  {_ms(avg(vals)):>10} "
                 f"{_ms(max(vals) if vals else None):>8}  "
                 f"{(str(round(avg(tots), 1)) + ' s') if tots else 'n/a':>11}  {src:<24} {nxt}{mark}")

    if SHOW_EVERY_DAG and rows:
        d += ["", "EVERY DAG: calendars used, fetch time, source, DAG run time",
              "  (source = where the dates came from; verified = both source checks agree)"]
        hdr = (f"  {'DAG':<20} {'RUN CALENDAR':<34} {'EXCLUDE CALENDAR':<28} {'FETCH TIME':>10}  "
               f"{'source':<14} {'verified':<8} {'lag s':>7} {'run s':>7} {'TOTAL s':>8}  NEXT RUN")
        d += [hdr, "  " + "-" * (len(hdr) - 2)]
        for r in sorted(rows, key=lambda x: x["dag_id"]):
            fail = bool(r.get("error"))
            nxt = r["error"] if fail else (r.get("next_run_after") or "NONE (no next run)")
            mark = "   <-- check" if (fail or not r.get("next_run_after")) else ""
            d.append(f"  {r['dag_id']:<20} {(r.get('run_calendar') or '-')[:34]:<34} "
                     f"{(r.get('exclude_calendar') or '-')[:28]:<28} "
                     f"{('FAILED' if fail else _ms(r.get('fetch_sec'))):>10}  "
                     f"{short.get(r.get('source'), r.get('source') or '-')[:14]:<14} "
                     f"{({True: 'YES', False: 'NO', None: 'PARTLY'}[r.get('verified')]):<8} "
                     f"{str(r.get('lag_s')):>7} {str(r.get('run_s')):>7} {str(r.get('total_s')):>8}  {nxt}{mark}")
        for m_ in missing:
            d.append(f"  {m_:<20} no result   <-- check")
    log.info("[CAL1000-SUMMARY] details\n" + "\n".join(d))

    # ==== 3) problems - red, only if there are any ====
    if issues:
        log.error(BAR)
        log.error("██  PROBLEMS")
        for kind, items in (("ERROR", errors), ("NO NEXT RUN", no_next)):
            grouped = defaultdict(list)
            for r in items:
                grouped[(r.get("run_calendar"), r.get("exclude_calendar") or "-", r.get("error") or "")].append(r["dag_id"])
            for (run_cal, excl_cal, err), dags in sorted(grouped.items()):
                sample = ", ".join(sorted(dags)[:3]) + (" ..." if len(dags) > 3 else "")
                log.error(f"██  {kind:<12} run={run_cal}  exclude={excl_cal}   {len(dags)} DAGs   e.g. {sample}"
                          + (f"   -> {err}" if err else ""))
        if missing:
            log.error(f"██  MISSING      {len(missing)} DAGs did not report: {missing[:15]}" + (" ..." if len(missing) > 15 else ""))
        if inconsistent:
            log.error(f"██  INCONSISTENT {inconsistent} combination(s) gave different next runs")
        if ver.get("NO"):
            log.error(f"██  UNVERIFIED   {ver['NO']} DAGs where the two source checks disagree")
        if rows and peak < num:
            log.error(f"██  PARALLEL     only {peak} of {num} ran together - check pool '{POOL}', "
                      f"[core] parallelism, Kubernetes capacity, HOLD_SECONDS vs start spread {spread} s")
        log.error(BAR)

    # ==== 4) the same banner again at the very end ====
    banner(">>> CALENDAR TEST RESULT <<<")

    return {"batch_id": batch, "status": status, "reported": len(rows), "expected": num,
            "missing": len(missing), "errors": len(errors), "no_next_run": len(no_next),
            "inconsistent": inconsistent, "peak": peak, "sources": dict(src_count),
            "fetch_avg_ms": round(avg(fetch) * 1000) if fetch else None,
            "fetch_max_ms": round(max(fetch) * 1000) if fetch else None,
            "dag_run_avg_s": round(avg(totals), 1) if totals else None}


# ------------------------------------------------------------------ DAGs
COMMON = dict(start_date=START_DATE, catchup=False, is_paused_upon_creation=False)
TAGS = ["calendar-test", "cal1000", f"test:{TEST_ID}"]

with DAG(
    dag_id=f"{PREFIX}_launch",
    schedule="@once",                       # runs once on deploy; click Trigger to run again any time
    max_active_runs=1,
    tags=TAGS + ["launcher"],
    doc_md=f"Trigger to (re)start the calendar test. Calendars come from the file "
           f"(section FILL IN YOUR CALENDARS HERE). Results: `{PREFIX}_summary`.",
    default_args={"retries": 0},
    **COMMON,
) as launch_dag:
    PythonOperator(task_id="launch", python_callable=launch, outlets=[GO])
globals()[launch_dag.dag_id] = launch_dag

for slot, dag_id in enumerate(SLOT_IDS, start=1):
    with DAG(
        dag_id=dag_id,
        schedule=[GO],                      # started by every launch
        max_active_runs=1,
        tags=TAGS + ["test-dag"],
        doc_md="Calendar test DAG. Its calendars are chosen per launch - see the probe log.",
        default_args={"retries": 0, "execution_timeout": timedelta(minutes=60)},
        **COMMON,
    ) as dag:
        PythonOperator(task_id="probe", python_callable=probe, op_kwargs={"slot": slot},
                       outlets=[RESULTS], pool=POOL)
    globals()[dag_id] = dag

with DAG(
    dag_id=f"{PREFIX}_summary",
    schedule=[GO],                          # starts with every launch and waits for that batch
    max_active_runs=1,
    tags=TAGS + ["summary"],
    doc_md="Results of the latest launch: calendars, fetch time, where the dates came from and DAG run time for every DAG.",
    default_args={"retries": 0},
    **COMMON,
) as summary_dag:
    wait = PythonSensor(
        task_id="wait_for_results",
        python_callable=wait_for_results,
        inlets=[RESULTS],
        mode="reschedule",                  # frees its slot between checks
        poke_interval=30,
        timeout=MAX_WAIT_SECONDS + 600,
    )
    report = PythonOperator(task_id="summary", python_callable=summarize)
    wait >> report
globals()[summary_dag.dag_id] = summary_dag
