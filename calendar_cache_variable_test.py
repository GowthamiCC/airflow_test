"""
CALENDAR CACHE - LAYER 2: AIRFLOW VARIABLE TEST   (plugin code NOT changed)

DAG name to search:  calendar_cache_variable_test
  * runs once automatically after deploy, click "Trigger" to run it again
  * one task per scenario (own box in the Grid, own log); "summary" at the end
  * scheduler not starting runs?  airflow dags test calendar_cache_variable_test   (from any Airflow pod)

Layer 2 = the Airflow Variable  cached_dates_for_<run_calendar>[_<exclude_calendar>]
The plugin reads it after a RAM miss, and writes it after every DB fetch. Every task clears RAM first,
so the plugin's call really reaches the Variable. Each task logs the Variable BEFORE and AFTER the call,
the path the plugin took (VARIABLE / INVALID / DB) and the next run.

Calendars used:
  REAL calendar (RUN_CALENDAR) wherever the test only reads, or lets the plugin do its normal refresh with the
    correct dates from your DB: var_fresh, var_stale, var_missing, var_written_format, var_shared_*,
    var_ttl_source, var_kept_on_db_error, var_key_collision, var_blank_vs_none_key.
    Nothing broken or altered is ever written to a real calendar's Variable.
  FAKE data on dummy calendar names (DUMMY_PREFIX..., not in the calendar DB) only where broken or altered
    content has to be written: var_ttl_boundary, the bad-content tests, var_hand_written_valid,
    var_deleted_on_empty_db. Each task deletes its dummy Variables at the end.
  The global Variable calendar_cache_ttl_seconds is never changed.

  A. basic                 var_fresh, var_stale, var_missing, var_written_format,
                           var_shared_refresh -> var_shared_read (two pods)
  B. TTL                   var_ttl_boundary, var_ttl_source
  C. bad content           var_bad_json, var_wrong_version, var_future_fetched_at, var_bad_date,
                           var_missing_fields, var_hand_written_valid
  D. when things go wrong  var_deleted_on_empty_db, var_kept_on_db_error, var_key_collision,
                           var_blank_vs_none_key

For dummy calendars, "then the DB" ends in 0 rows and the plugin's "No active data" error: that is
expected and proves the bad cache was REJECTED rather than used.
"""
from datetime import date, datetime, timedelta, timezone
import json
import logging
import threading
import time

from airflow.sdk import DAG
from airflow.providers.standard.operators.python import PythonOperator

# ---- your calendar plugin: plugins/custom_calendar_timetable.py (not changed) ----
import custom_calendar_timetable as calendar_plugin
from custom_calendar_timetable import CustomCalendarTimetable

# ====================== FILL IN HERE ======================
RUN_CALENDAR = ""      # REAL calendar with future dates, e.g. "prf_nyse_business_next_day"
BAD_CONN_ID = "calendar_cache_test_no_such_conn"   # var_kept_on_db_error: a connection the plugin cannot use
DUMMY_PREFIX = "zz_cachetest"   # fake-data calendar names start with this; must NOT exist in the calendar DB
# ==========================================================

DAG_ID = "calendar_cache_variable_test"
START_DATE = datetime(2026, 12, 1, tzinfo=timezone.utc)
log = logging.getLogger("airflow.task")
BAR = "█" * 100
TODAY = date.today()
TASKS = ["var_fresh", "var_stale", "var_missing", "var_written_format", "var_shared_refresh", "var_shared_read",
         "var_ttl_boundary", "var_ttl_source",
         "var_bad_json", "var_wrong_version", "var_future_fetched_at", "var_bad_date", "var_missing_fields",
         "var_hand_written_valid",
         "var_deleted_on_empty_db", "var_kept_on_db_error", "var_key_collision", "var_blank_vs_none_key"]
MARKS = (("Skipping GET_RUN_DATES", "BACKOFF"), ("Ignoring invalid metadata cache", "INVALID"),
         ("Cache refreshed from variable", "VARIABLE"), ("already in progress", "LOCK-BUSY"),
         ("Invoking GET_RUN_DATES", "DB"), ("returned no data", "0-ROWS"),
         ("Unable to refresh calendar", "DB-ERROR"))


# ------------------------------------------------------------------ helpers
def _sdk_variable():
    from airflow.sdk import Variable as SdkVariable
    return SdkVariable


def _use_task_safe_airflow_access(module):
    """Inside a task Airflow 3 blocks airflow.models.Variable.set ("Session must be set before!").
    For THIS test process only, point the plugin module at the task-safe airflow.sdk versions."""
    SdkVariable = _sdk_variable()
    missing = object()

    class TaskSafeVariable:
        @staticmethod
        def get(key, default_var=missing, deserialize_json=False, **kw):
            if default_var is missing and "default" in kw:
                default_var = kw["default"]
            if default_var is missing:
                return SdkVariable.get(key, deserialize_json=deserialize_json)
            return SdkVariable.get(key, default=default_var, deserialize_json=deserialize_json)

        @staticmethod
        def set(key, value, description=None, serialize_json=False, **kw):
            return SdkVariable.set(key, value, description=description, serialize_json=serialize_json)

        @staticmethod
        def delete(key, **kw):
            if hasattr(SdkVariable, "delete"):
                return SdkVariable.delete(key)
            return None

    if hasattr(module, "Variable"):
        module.Variable = TaskSafeVariable
    try:
        from airflow.sdk import Connection as SdkConnection
        if hasattr(module, "Connection"):
            module.Connection = SdkConnection
    except ImportError:
        pass


def _real(**extra):
    if not RUN_CALENDAR.strip():
        raise ValueError("Fill RUN_CALENDAR at the top of the file (a real calendar with future dates)")
    _use_task_safe_airflow_access(calendar_plugin)
    tt = CustomCalendarTimetable(run_calendar=RUN_CALENDAR.strip(), **extra)
    _reset(tt._metadata_key())
    return tt


def _named(name, **extra):
    _use_task_safe_airflow_access(calendar_plugin)
    tt = CustomCalendarTimetable(run_calendar=name.strip(), **extra)
    _reset(tt._metadata_key())
    return tt


def _dummy(name, **extra):
    return _named(f"{DUMMY_PREFIX}_{name}", **extra)


def _skip(context, scenario, reason):
    log.warning(f"[VAR-TEST] {scenario} SKIPPED: {reason}")
    context["ti"].xcom_push(key="result", value={"scenario": scenario, "status": "SKIPPED", "path": "",
                                                 "ms": None, "next": "-", "detail": reason})


def _reset(key):
    """Empty RAM and back-off for this key, in this pod only."""
    with calendar_plugin._PROCESS_CACHE_LOCK:
        calendar_plugin._PROCESS_CACHE.pop(key, None)
    with calendar_plugin._EMPTY_RESULT_BACKOFF_LOCK:
        calendar_plugin._EMPTY_RESULT_BACKOFF.pop(key, None)


def _write_raw(key, text):
    _sdk_variable().set(key, text)


def _write(key, dates, fetched_at, version=None):
    _write_raw(key, json.dumps({"version": calendar_plugin._CACHE_FORMAT_VERSION if version is None else version,
                                "fetched_at": fetched_at, "dates": [d.isoformat() for d in dates]}))


def _drop(key):
    _reset(key)
    SdkVariable = _sdk_variable()
    if hasattr(SdkVariable, "delete"):
        try:
            SdkVariable.delete(key)
        except Exception:
            log.info(f"[VAR-TEST] could not delete Variable {key} (delete it in Admin -> Variables if not wanted)")


def _ttl(tt):
    try:
        return tt._ttl_seconds("calendar_cache_ttl_seconds", tt.cache_ttl_seconds,
                               calendar_plugin._DEFAULT_CACHE_TTL_SECONDS)
    except Exception:
        return None


def _var(key, ttl=None):
    """The Variable as the plugin would judge it."""
    try:
        raw = _sdk_variable().get(key, default=None)
    except Exception:
        raw = None
    st = {"exists": raw is not None, "raw": raw, "fetched_at": None, "dates": None, "version": None}
    if raw is None:
        st["text"] = "MISSING"
        return st
    try:
        rec = json.loads(raw)
        st["version"] = rec.get("version")
        st["fetched_at"] = rec.get("fetched_at")
        st["dates"] = rec.get("dates")
        age = time.time() - float(st["fetched_at"])
        fresh = ttl is not None and 0 <= age < ttl
        st["text"] = (f"{'FRESH' if fresh else 'EXPIRED' if ttl else 'present'}  "
                      f"{len(st['dates']) if isinstance(st['dates'], list) else '?'} dates  "
                      f"fetched {_dur(age)} ago (at {datetime.fromtimestamp(float(st['fetched_at']), timezone.utc):%H:%M:%S} UTC)")
    except Exception:
        st["text"] = "present but not valid cache JSON"
    return st


def _dur(seconds):
    seconds = int(seconds)
    h, rem = divmod(abs(seconds), 3600)
    m, s = divmod(rem, 60)
    return f"{'-' if seconds < 0 else ''}{h}h {m:02d}m {s:02d}s"


class _Capture(logging.Handler):
    def __init__(self):
        super().__init__(logging.INFO)
        self.lines, self.thread = [], threading.get_ident()

    def emit(self, record):
        if record.thread == self.thread:
            self.lines.append(record.getMessage())


def _call(tt):
    """Ask the plugin for the next run, exactly as the scheduler does."""
    from airflow.timetables.base import TimeRestriction
    plugin_log = getattr(calendar_plugin, "log", logging.getLogger(calendar_plugin.__name__))
    if plugin_log.getEffectiveLevel() > logging.INFO:
        plugin_log.setLevel(logging.INFO)
    cap = _Capture()
    plugin_log.addHandler(cap)
    nxt, err = None, None
    t0 = time.perf_counter()
    try:
        info = tt.next_dagrun_info(
            last_automated_data_interval=None,
            restriction=TimeRestriction(earliest=datetime.now(timezone.utc), latest=None, catchup=False))
        nxt = info.run_after if info is not None else None
    except Exception as exc:
        err = f"{type(exc).__name__}: {exc}"
    finally:
        ms = (time.perf_counter() - t0) * 1000
        plugin_log.removeHandler(cap)
    text = "\n".join(cap.lines)
    path = [n for m, n in MARKS if m in text] or (["RAM"] if err is None else ["?"])
    return {"ms": round(ms, 1), "next": nxt, "err": err, "path": path, "lines": cap.lines}


def _day(nxt, tt):
    if nxt is None:
        return None
    import pendulum
    return pendulum.instance(nxt).in_timezone(tt._tz).date()


def _step(label, tt):
    key, ttl = tt._metadata_key(), _ttl(tt)
    before = _var(key, ttl)
    res = _call(tt)
    after = _var(key, ttl)
    return {"label": label, "before": before, "after": after, "res": res}


def _note(label, text):
    return {"label": label, "note": text}


def _report(context, scenario, steps, status, expected, detail=""):
    out = log.error if status == "FAIL" else log.warning
    out(BAR)
    out(f"██  LAYER 2 VARIABLE   {scenario:<26} {status}")
    out(f"██  expected : {expected}")
    for s in steps:
        if "note" in s:
            out(f"██  {s['label']:<32} {s['note']}")
            continue
        r = s["res"]
        out(f"██  {s['label']:<32} Variable before: {s['before']['text']}")
        out(f"██  {'':<32} CALL  path {' -> '.join(r['path'])}   {r['ms']:.1f} ms   "
            f"next run: {r['next'] or r['err'] or 'NONE'}")
        out(f"██  {'':<32} Variable after : {s['after']['text']}")
    if detail:
        out(f"██  detail   : {detail}")
    out(BAR)
    for s in steps:
        if "res" in s:
            log.info(f"[VAR-TEST] {scenario} / {s['label']} plugin log lines:\n  "
                     + "\n  ".join(s["res"]["lines"] or ["(none - answered from RAM)"]))
    last = next((s["res"] for s in reversed(steps) if "res" in s), {})
    context["ti"].xcom_push(key="result", value={
        "scenario": scenario, "status": status, "path": " -> ".join(last.get("path", [])),
        "ms": last.get("ms"), "next": str(last.get("next") or ("ERROR" if last.get("err") else "NONE")),
        "detail": detail})
    if status == "FAIL":
        raise RuntimeError(f"{scenario}: {detail or expected}")


def risk(confirmed):
    return "RISK CONFIRMED" if confirmed else "RISK NOT SEEN"


def _refreshed(s):
    b, a = s["before"].get("fetched_at"), s["after"].get("fetched_at")
    return a is not None and a != b


def _make_real_fresh(tt):
    """Setup: make sure the real calendar has a fresh Variable (refreshed by the plugin if needed)."""
    key = tt._metadata_key()
    st = _var(key, _ttl(tt))
    if not st["text"].startswith("FRESH"):
        _call(tt)                                   # plugin refreshes it from the DB
        _reset(key)
        return "setup: Variable was missing or expired, refreshed once by the plugin"
    return "setup: Variable already fresh"


# ------------------------------------------------------------------ A. basic
def var_fresh(**context):
    tt = _real(); key = tt._metadata_key()
    setup = _make_real_fresh(tt)
    s = _step("1 RAM empty, Variable fresh", tt)
    ok = s["res"]["path"] == ["VARIABLE"] and s["res"]["next"] and not _refreshed(s)
    _report(context, "var_fresh", [_note("0 setup", setup), s], "PASS" if ok else "FAIL",
            "fresh Variable is used as is: path VARIABLE, no DB call, Variable unchanged",
            f"read in {s['res']['ms']:.1f} ms")


def var_stale(**context):
    tt = _real(); key = tt._metadata_key()
    setup = _make_real_fresh(tt)
    time.sleep(2)
    short = _real(cache_ttl_seconds=1)      # for THIS call the Variable (>= 2 s old) is expired
    s = _step("1 Variable older than TTL (1 s)", short)
    ok = "VARIABLE" in s["res"]["path"] and "DB" in s["res"]["path"] and _refreshed(s) and s["res"]["next"]
    _report(context, "var_stale", [_note("0 setup", setup + "; plugin built with cache_ttl_seconds=1, waited 2 s"), s],
            "PASS" if ok else "FAIL",
            "expired Variable: read, seen as too old, refreshed from the DB, rewritten with a new fetched_at",
            f"refresh took {s['res']['ms']:.1f} ms; fetched_at changed: {'yes' if _refreshed(s) else 'no'}")


def var_missing(**context):
    tt = _real(); key = tt._metadata_key()
    tt._read_metadata_cache = lambda: None          # this object behaves as if the Variable did not exist
    s = _step("1 Variable treated as missing", tt)
    ok = s["res"]["path"] == ["DB"] and _refreshed(s) and s["res"]["next"]
    _report(context, "var_missing", [_note("0 setup", "this call skips reading the Variable (real Variable not deleted)"), s],
            "PASS" if ok else "FAIL",
            "no Variable: plugin goes to the DB and writes the Variable",
            f"DB fetch + write took {s['res']['ms']:.1f} ms; Variable written: {'yes' if _refreshed(s) else 'no'}")


def var_written_format(**context):
    tt = _real(); key = tt._metadata_key()
    tt._read_metadata_cache = lambda: None
    s = _step("1 refresh from DB", tt)
    st = _var(key, _ttl(tt))
    dates = st["dates"] if isinstance(st["dates"], list) else []
    checks = {
        "version is current": st["version"] == calendar_plugin._CACHE_FORMAT_VERSION,
        "fetched_at is now": st["fetched_at"] is not None and abs(time.time() - float(st["fetched_at"])) < 300,
        "dates are YYYY-MM-DD text": all(isinstance(d, str) and len(d) == 10 for d in dates),
        "dates sorted": dates == sorted(dates),
        "no duplicates": len(dates) == len(set(dates)),
        "at least one date": len(dates) > 0,
    }
    bad = [k for k, v in checks.items() if not v]
    _report(context, "var_written_format", [s, _note("2 checks", ", ".join(f"{k}: {'ok' if v else 'NO'}" for k, v in checks.items()))],
            "PASS" if not bad else "FAIL",
            "the Variable the plugin writes after a DB fetch is well-formed: current version, fetched_at = now, "
            "sorted unique YYYY-MM-DD dates",
            f"{len(dates)} dates, first {dates[0] if dates else '-'}, last {dates[-1] if dates else '-'}"
            + (f"; problems: {', '.join(bad)}" if bad else ""))


def var_shared_refresh(**context):
    tt = _real(); key = tt._metadata_key()
    tt._read_metadata_cache = lambda: None
    s = _step("1 pod A refreshes the Variable", tt)
    context["ti"].xcom_push(key="fetched_at", value=s["after"]["fetched_at"])
    ok = _refreshed(s)
    _report(context, "var_shared_refresh", [s], "PASS" if ok else "FAIL",
            "pod A refreshes the Variable from the DB (pod B reads it in the next task)",
            f"fetched_at written: {s['after']['fetched_at']}")


def var_shared_read(**context):
    tt = _real(); key = tt._metadata_key()        # new pod: RAM empty
    written = context["ti"].xcom_pull(task_ids="var_shared_refresh", key="fetched_at")
    s = _step("1 pod B asks (new pod, RAM empty)", tt)
    same = s["after"]["fetched_at"] == written
    ok = s["res"]["path"] == ["VARIABLE"] and same
    _report(context, "var_shared_read", [s], "PASS" if ok else "FAIL",
            "pod B reads the Variable pod A wrote: no DB call - one refresh serves every pod and scheduler",
            f"same fetched_at as pod A wrote: {'yes' if same else 'no'} (another process may have refreshed in between)")


# ------------------------------------------------------------------ B. TTL
def var_ttl_boundary(**context):
    under = _dummy("ttl_under", cache_ttl_seconds=120); ku = under._metadata_key()
    over = _dummy("ttl_over", cache_ttl_seconds=120); ko = over._metadata_key()
    try:
        dates = [TODAY + timedelta(days=d) for d in (3, 10)]
        _write(ku, dates, time.time() - 90)          # age 90 s  < TTL 120 s
        _write(ko, dates, time.time() - 150)         # age 150 s > TTL 120 s
        s1 = _step("1 age 90 s, TTL 120 s", under)
        s2 = _step("2 age 150 s, TTL 120 s", over)
        ok = s1["res"]["path"] == ["VARIABLE"] and "DB" in s2["res"]["path"]
        _report(context, "var_ttl_boundary", [s1, s2], "PASS" if ok else "FAIL",
                "younger than the TTL: used as is; older than the TTL: plugin goes to the DB "
                "(fake data on a dummy calendar, so the DB then has 0 rows)",
                f"under: {' -> '.join(s1['res']['path'])}; over: {' -> '.join(s2['res']['path'])}")
    finally:
        _drop(ku); _drop(ko)


def var_ttl_source(**context):
    tt = _real()
    override = _real(cache_ttl_seconds=3600)
    raw = None
    try:
        raw = _sdk_variable().get("calendar_cache_ttl_seconds", default=None)
    except Exception:
        pass
    eff, eff2 = _ttl(tt), _ttl(override)
    src = ("Variable calendar_cache_ttl_seconds" if raw is not None else
           f"default _DEFAULT_CACHE_TTL_SECONDS ({calendar_plugin._DEFAULT_CACHE_TTL_SECONDS} s)")
    ok = eff is not None and eff2 == 3600
    _report(context, "var_ttl_source",
            [_note("1 plugin as DAGs use it", f"TTL {eff} s ({_dur(eff) if eff else '?'}) from {src}"),
             _note("2 with cache_ttl_seconds=3600", f"TTL {eff2} s - the DAG argument wins")],
            "PASS" if ok else "FAIL",
            "TTL comes from cache_ttl_seconds (DAG), else Variable calendar_cache_ttl_seconds, else 24 h",
            f"Variable calendar_cache_ttl_seconds = {raw!r}" + ("" if eff is not None else
                                                                 " - INVALID: the plugin raises for every calendar DAG"))


# ------------------------------------------------------------------ C. bad content (dummy only)
def _invalid_case(context, scenario, name, raw_text, what):
    tt = _dummy(name); key = tt._metadata_key()
    try:
        _write_raw(key, raw_text)
        s = _step(f"1 Variable = {what}", tt)
        ok = "INVALID" in s["res"]["path"] and "DB" in s["res"]["path"]
        _report(context, scenario, [s], "PASS" if ok else "FAIL",
                "'Ignoring invalid metadata cache' logged, cache NOT used, plugin goes to the DB "
                "(fake data on a dummy calendar: 0 rows -> 'No active data' error is expected)",
                f"path {' -> '.join(s['res']['path'])}")
    finally:
        _drop(key)


def var_bad_json(**context):
    _invalid_case(context, "var_bad_json", "bad_json", "abc", "not JSON")


def var_wrong_version(**context):
    dates = [(TODAY + timedelta(days=3)).isoformat()]
    _invalid_case(context, "var_wrong_version", "wrong_version",
                  json.dumps({"version": 1, "fetched_at": time.time(), "dates": dates}), '"version": 1')


def var_future_fetched_at(**context):
    dates = [(TODAY + timedelta(days=3)).isoformat()]
    _invalid_case(context, "var_future_fetched_at", "future_fetched_at",
                  json.dumps({"version": calendar_plugin._CACHE_FORMAT_VERSION, "fetched_at": time.time() + 86400,
                              "dates": dates}), "fetched_at = tomorrow")


def var_bad_date(**context):
    _invalid_case(context, "var_bad_date", "bad_date",
                  json.dumps({"version": calendar_plugin._CACHE_FORMAT_VERSION, "fetched_at": time.time(),
                              "dates": ["2026-13-45"]}), 'dates = ["2026-13-45"]')


def var_missing_fields(**context):
    v = calendar_plugin._CACHE_FORMAT_VERSION
    now = time.time()
    good_dates = [(TODAY + timedelta(days=3)).isoformat()]
    variants = [
        ("no dates key", {"version": v, "fetched_at": now}),
        ("dates is not a list", {"version": v, "fetched_at": now, "dates": "2026-12-30"}),
        ("date is a number", {"version": v, "fetched_at": now, "dates": [20261230]}),
        ("no fetched_at", {"version": v, "dates": good_dates}),
        ("fetched_at negative", {"version": v, "fetched_at": -5, "dates": good_dates}),
        ("fetched_at is true", {"version": v, "fetched_at": True, "dates": good_dates}),
    ]
    tt = _dummy("missing_fields"); key = tt._metadata_key()
    steps, rejected = [], 0
    try:
        for label, rec in variants:
            _reset(key)
            _write_raw(key, json.dumps(rec))
            s = _step(f"{len(steps) + 1} {label}", tt)
            steps.append(s)
            rejected += "INVALID" in s["res"]["path"]
        _report(context, "var_missing_fields", steps, "PASS" if rejected == len(variants) else "FAIL",
                "every broken record is rejected ('Ignoring invalid metadata cache') and not used",
                f"{rejected} of {len(variants)} variants rejected")
    finally:
        _drop(key)


def var_hand_written_valid(**context):
    tt = _dummy("hand_written"); key = tt._metadata_key()
    try:
        made_up = [TODAY + timedelta(days=d) for d in (5, 12, 19)]
        _write(key, made_up, time.time())
        s = _step("1 correct record, made-up dates", tt)
        got = _day(s["res"]["next"], tt)
        ok = s["res"]["path"] == ["VARIABLE"] and got == made_up[0]
        _report(context, "var_hand_written_valid", [s], "PASS" if ok else "FAIL",
                "a correctly formatted record is trusted and used as is - no DB call (anyone who can edit "
                "Variables can change a calendar's schedule)",
                f"next run on {got} (made-up first date {made_up[0]})")
    finally:
        _drop(key)


# ------------------------------------------------------------------ D. when things go wrong
def var_deleted_on_empty_db(**context):
    tt = _dummy("deleted_on_empty", cache_ttl_seconds=60); key = tt._metadata_key()
    try:
        _write(key, [TODAY + timedelta(days=d) for d in (3, 10)], time.time() - 3600)   # valid but expired
        s = _step("1 good cache expired, DB has 0 rows", tt)
        with calendar_plugin._EMPTY_RESULT_BACKOFF_LOCK:
            backoff = key in calendar_plugin._EMPTY_RESULT_BACKOFF
        deleted = not s["after"]["exists"]
        _report(context, "var_deleted_on_empty_db", [s], risk(deleted and "0-ROWS" in s["res"]["path"]),
                "code predicts: the good (expired) cache is DELETED, a 60-min back-off starts and an error is raised - "
                "a temporary empty DB result wipes good data",
                f"Variable deleted: {'yes' if deleted else 'no'}; back-off set: {'yes' if backoff else 'no'}; "
                f"error: {s['res']['err'] or 'none'}")
    finally:
        _drop(key)


def var_kept_on_db_error(**context):
    tt = _real(); key = tt._metadata_key()
    setup = _make_real_fresh(tt)
    time.sleep(2)
    bad = _real(postgres_conn_id=BAD_CONN_ID, cache_ttl_seconds=1)   # expired for this call, DB unreachable
    s = _step("1 Variable expired, DB unreachable", bad)
    unchanged = not _refreshed(s) and s["after"]["exists"]
    used_old = s["res"]["next"] is not None
    if unchanged and used_old:
        status, det = "PASS", "the old Variable was kept and its dates were used"
    elif unchanged and s["res"]["err"]:
        status, det = "RISK CONFIRMED", ("the old Variable was kept, but the connection error was NOT caught by the "
                                         "plugin - it raised instead of using the old dates (the same gap that "
                                         f"crashed the scheduler): {s['res']['err']}")
    else:
        status, det = "FAIL", f"Variable unchanged: {unchanged}; next run: {s['res']['next']}; error: {s['res']['err']}"
    _report(context, "var_kept_on_db_error",
            [_note("0 setup", setup + f"; plugin built with postgres_conn_id={BAD_CONN_ID!r}, cache_ttl_seconds=1"), s],
            status, "the old Variable is left untouched and its dates are used while the DB is unreachable", det)


def var_key_collision(**context):
    name = RUN_CALENDAR.strip()
    if "_" not in name:
        return _skip(context, "var_key_collision", f"RUN_CALENDAR {name!r} has no '_' to split")
    real = _real(); _make_real_fresh(real)
    head, tail = name.rsplit("_", 1)
    other = _named(head, exclude_calendar=tail)        # a different combination: run=head, exclude=tail
    k1, k2 = real._metadata_key(), other._metadata_key()
    _reset(k1)
    real_next = _call(real)["next"]
    _reset(k1)
    s = _step(f"1 ask run {head!r} + exclude {tail!r}", other)
    _report(context, "var_key_collision",
            [_note("0 setup", f"real Variable of {name!r} is fresh; nothing is written"), s],
            risk(k1 == k2 and s["res"]["path"] == ["VARIABLE"] and s["res"]["next"] == real_next),
            "code predicts: names are joined with '_', so a different combination with the same joined name reads "
            f"{name!r}'s Variable and gets its dates",
            f"keys: {k1} | {k2} ({'same' if k1 == k2 else 'different'}); next run {s['res']['next']} = {name!r}'s")


def var_blank_vs_none_key(**context):
    none = _real(); _make_real_fresh(none)              # fresh Variable written the normal way (exclude=None)
    blank = _real(exclude_calendar="")
    k1, k2 = none._metadata_key(), blank._metadata_key()
    _reset(k1)
    s = _step('1 ask with exclude=""', blank)
    _report(context, "var_blank_vs_none_key",
            [_note("0 setup", "real Variable fresh (written with exclude=None); nothing else is written"), s],
            risk(k1 == k2 and s["res"]["path"] == ["VARIABLE"]),
            'code predicts: exclude="" and exclude=None share one Variable key, although the plugin sends '
            "'' to SQL for one and NULL for the other",
            f"keys: {k1} | {k2} ({'same' if k1 == k2 else 'different'})")


def summary(**context):
    ti = context["ti"]
    rows = [ti.xcom_pull(task_ids=t, key="result") or {"scenario": t, "status": "NO RESULT", "path": "",
                                                        "ms": None, "next": "-", "detail": "task did not report"}
            for t in TASKS]
    lines = [f"  {'SCENARIO':<26} {'PATH (last call)':<26} {'TIME':>9}  {'NEXT RUN':<27} RESULT"]
    for r in rows:
        lines.append(f"  {r['scenario']:<26} {r['path'][:26]:<26} "
                     f"{(str(r['ms']) + ' ms') if r['ms'] is not None else '-':>9}  "
                     f"{str(r['next'])[:27]:<27} {r['status']}")
    log.info("[VAR-TEST] SUMMARY - LAYER 2 VARIABLE\n" + "\n".join(lines))
    bad = [r for r in rows if r["status"] in ("FAIL", "NO RESULT")]
    out = log.error if bad else log.warning
    out(BAR)
    out("██  >>> LAYER 2 VARIABLE RESULT <<<   " + "   ".join(
        f"{s} {sum(1 for r in rows if r['status'] == s)}"
        for s in ("PASS", "FAIL", "RISK CONFIRMED", "RISK NOT SEEN", "SKIPPED", "NO RESULT")
        if any(r["status"] == s for r in rows)))
    for r in rows:
        if r["status"] not in ("PASS",):
            out(f"██  {r['status']:<15} {r['scenario']}: {r['detail']}")
    out(BAR)


with DAG(
    dag_id=DAG_ID,
    schedule="@once",                 # runs once on deploy; click Trigger to run again
    start_date=START_DATE,
    catchup=False,
    is_paused_upon_creation=False,
    max_active_runs=1,
    tags=["calendar-test", "cache-layer-test", "variable"],
    doc_md=__doc__,
    default_args={"retries": 0},
) as dag:
    tasks = [PythonOperator(task_id=t, python_callable=globals()[t],
                            trigger_rule="all_success" if i == 0 else "all_done")   # one failure does not stop the rest
             for i, t in enumerate(TASKS)]
    final = PythonOperator(task_id="summary", python_callable=summary, trigger_rule="all_done")
    for a, b in zip(tasks, tasks[1:] + [final]):
        a >> b


if __name__ == "__main__":
    dag.test()
