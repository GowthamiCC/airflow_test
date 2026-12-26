"""
CALENDAR AUDIT LOG + GET_RUN_DATES FUNCTION TEST   (plugin and function NOT changed)

DAG name to search:  calendar_audit_function_test      (Trigger to run)
  * scheduler not starting runs?  airflow dags test calendar_audit_function_test   (from any Airflow pod)

Part 1 - the function CALENDAR.GET_RUN_DATES (called directly through the calendar_db connection; each call is
         ROLLED BACK afterwards, so these tasks leave no audit rows and change nothing)
  fn_only_future_dates      past dates exist in calendar_date but the function returns only today and later
  fn_db_today               DB timezone and CURRENT_DATE vs Airflow's UTC date
  fn_unknown_or_inactive    unknown name and inactive calendar both return 0 rows (same as "no dates")
  fn_exclude_misspelt       a misspelt exclude calendar is silently ignored (same dates as run only)
  fn_blank_vs_null_exclude  exclude '' and NULL return the same dates
  fn_schema_checks          calendar_name unique? index on calendar_name? SECURITY DEFINER + search_path?
                            longest run + exclude name vs audit_log.resource_name (256)
Part 2 - the audit_log table, through the plugin (rows are COUNTED before and after; only normal refreshes)
  audit_insert_privilege    the calendar_db user may INSERT into calendar.audit_log
  audit_one_row_per_fetch   1 DB fetch -> exactly 1 new audit row; 2 RAM hits -> 0 rows
  audit_row_content         the new row: airflow-plugin / calendar name / dates_fetched / performed_by / time
  audit_run_exclude_name    run + exclude fetch -> resource_name '<run>-<exclude>'
  audit_variable_hit        a new pod reading the fresh Variable -> 0 rows
  audit_empty_result        empty result through the plugin -> row ROLLED BACK (no trail?); the same call made
                            directly and committed -> 1 row. Writes ONE audit row for the test name
                            zz_cachetest_audit_empty (delete it afterwards if you want, SQL in the log)
  summary

Uses real calendars (RUN_CALENDAR, EXCLUDE_CALENDAR); refreshes their Variables normally (same as the scheduler).
"""
from datetime import datetime, timezone
import json
import logging
import threading
import time

from airflow.sdk import DAG
from airflow.providers.standard.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook

# ---- your calendar plugin: plugins/custom_calendar_timetable.py (not changed) ----
import custom_calendar_timetable as calendar_plugin
from custom_calendar_timetable import CustomCalendarTimetable

# ====================== FILL IN HERE ======================
RUN_CALENDAR = "prf_nyse_business_next_day"     # a real active calendar with past AND future dates
EXCLUDE_CALENDAR = "nyse_holidays"              # a real active exclude calendar
CONN_ID = "calendar_db"                         # the plugin's connection
EMPTY_NAME = "zz_cachetest_audit_empty"         # a name that is NOT in the calendar DB
# ==========================================================

DAG_ID = "calendar_audit_function_test"
START_DATE = datetime(2026, 12, 1, tzinfo=timezone.utc)
log = logging.getLogger("airflow.task")
BAR = "\u2588" * 100
TASKS = ["fn_only_future_dates", "fn_db_today", "fn_unknown_or_inactive", "fn_exclude_misspelt",
         "fn_blank_vs_null_exclude", "fn_schema_checks", "audit_insert_privilege", "audit_one_row_per_fetch",
         "audit_row_content", "audit_run_exclude_name", "audit_variable_hit", "audit_empty_result"]
DB_MARK = "Invoking GET_RUN_DATES"
EMPTY_MARK = "returned no data"
BACKOFF_MARK = "Skipping GET_RUN_DATES"
VAR_MARK = "Cache refreshed from variable"
FUNC_SQL = "SELECT * FROM CALENDAR.GET_RUN_DATES(%s::varchar, %s::varchar)"


# ------------------------------------------------------------------ helpers
def _sdk_variable():
    from airflow.sdk import Variable as SdkVariable
    return SdkVariable


def _use_task_safe_airflow_access(module):
    """Inside a task Airflow 3 blocks airflow.models.Variable.set/delete ("Session must be set before!").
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


def _clear(key):
    """Start like a new pod: no RAM entry, no back-off note for this calendar."""
    with calendar_plugin._PROCESS_CACHE_LOCK:
        calendar_plugin._PROCESS_CACHE.pop(key, None)
    with calendar_plugin._EMPTY_RESULT_BACKOFF_LOCK:
        calendar_plugin._EMPTY_RESULT_BACKOFF.pop(key, None)


class _Capture(logging.Handler):
    def __init__(self):
        super().__init__(logging.INFO)
        self.lines, self.thread = [], threading.get_ident()

    def emit(self, record):
        if record.thread == self.thread:
            self.lines.append(record.getMessage())


def _call(tt):
    """One scheduler loop: ask the plugin for the next run."""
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
    return {"ms": ms, "next": nxt, "err": err, "db": text.count(DB_MARK), "empty": EMPTY_MARK in text,
            "backoff": BACKOFF_MARK in text, "variable": VAR_MARK in text, "lines": cap.lines}


def _plugin(run, exclude=None, ttl=None):
    _use_task_safe_airflow_access(calendar_plugin)
    kw = {"run_calendar": run}
    if exclude is not None:
        kw["exclude_calendar"] = exclude
    if ttl is not None:
        kw["cache_ttl_seconds"] = ttl
    return CustomCalendarTimetable(**kw)


def _conn():
    return PostgresHook(postgres_conn_id=CONN_ID).get_conn()


def _q(sql, params=None, commit=False):
    """Run one statement on a NEW connection. Rolled back unless commit=True (so function calls leave no row)."""
    conn = _conn()
    try:
        with conn.cursor() as cur:
            cur.execute(sql, params)
            rows = cur.fetchall() if cur.description else []
        if commit:
            conn.commit()
        else:
            conn.rollback()
        return rows
    finally:
        conn.close()


def _func(run, exclude):
    return sorted({r[0] for r in _q(FUNC_SQL, (run, exclude))})


def _db_now():
    return _q("SELECT now()")[0][0]


def _audit_count(name, since):
    return _q("SELECT count(*) FROM calendar.audit_log WHERE resource_type = 'airflow-plugin' "
              "AND resource_name = %s AND performed_at >= %s", (name, since))[0][0]


def _report(context, area, scenario, status, expected, rows, detail):
    out = log.error if status in ("FAIL", "CHECK") else log.warning
    out(BAR)
    out(f"\u2588\u2588  {area:<9} {scenario:<26} {status}")
    out(f"\u2588\u2588  expected : {expected}")
    for r in rows:
        out(f"\u2588\u2588  {r}")
    out(f"\u2588\u2588  detail   : {detail}")
    out(BAR)
    context["ti"].xcom_push(key="result", value={"scenario": scenario, "status": status, "detail": detail})
    if status == "FAIL":
        raise RuntimeError(f"{scenario}: {detail}")


# ------------------------------------------------------------------ part 1: the function
def fn_only_future_dates(**context):
    got = _func(RUN_CALENDAR, None)
    stored = _q("SELECT count(*) FILTER (WHERE cd.calendar_date < CURRENT_DATE), "
                "count(*) FILTER (WHERE cd.calendar_date >= CURRENT_DATE), CURRENT_DATE "
                "FROM calendar.calendar_date cd JOIN calendar.calendar c ON c.calendar_id = cd.calendar_id "
                "WHERE c.calendar_name = %s AND c.status = 'A'", (RUN_CALENDAR,))[0]
    past, future, today = stored
    ok = bool(got) and got[0] >= today and len(got) == future
    _report(context, "FUNCTION", "fn_only_future_dates", "RISK" if ok and past else ("PASS" if ok else "CHECK"),
            "past dates stored in calendar_date are NOT returned; only today and later",
            [f"DB CURRENT_DATE           : {today}",
             f"stored dates before today : {past}",
             f"stored dates today+later  : {future}",
             f"function returned         : {len(got)} dates, first {got[0] if got else '-'}, last {got[-1] if got else '-'}"],
            "confirmed: the function filters cd.calendar_date >= CURRENT_DATE. When a calendar has no future dates "
            "it returns 0 rows and the plugin raises 'No active data' (scheduler risk); catchup cannot see past dates")


def fn_db_today(**context):
    tz, today, utc_today = _q("SELECT current_setting('TimeZone'), CURRENT_DATE, (now() AT TIME ZONE 'UTC')::date")[0]
    airflow_today = datetime.now(timezone.utc).date()
    same = today == airflow_today
    is_utc = tz.upper() in ("UTC", "ETC/UTC", "GMT", "ZULU", "UCT")
    _report(context, "FUNCTION", "fn_db_today", "PASS" if is_utc else "RISK",
            "the DB's 'today' (CURRENT_DATE) is the same day as Airflow's (UTC) at all times",
            [f"DB TimeZone          : {tz}", f"DB CURRENT_DATE      : {today}",
             f"DB today in UTC      : {utc_today}", f"Airflow today (UTC)  : {airflow_today}   same now: {same}"],
            "DB is on UTC: no gap" if is_utc else
            f"DB is on {tz}: CURRENT_DATE changes at a different moment than Airflow's day; around midnight today's "
            "date can be dropped early or kept late. Fix: (now() AT TIME ZONE 'UTC')::date in the function")


def fn_unknown_or_inactive(**context):
    unknown = _func(EMPTY_NAME, None)
    inactive = _q("SELECT calendar_name FROM calendar.calendar WHERE status <> 'A' ORDER BY calendar_name LIMIT 1")
    rows = [f"unknown name '{EMPTY_NAME}' : {len(unknown)} rows"]
    if inactive:
        name = inactive[0][0]
        stored = _q("SELECT count(*) FROM calendar.calendar_date cd JOIN calendar.calendar c "
                    "ON c.calendar_id = cd.calendar_id WHERE c.calendar_name = %s "
                    "AND cd.calendar_date >= CURRENT_DATE", (name,))[0][0]
        rows.append(f"inactive calendar '{name}' : {len(_func(name, None))} rows (it has {stored} future dates stored)")
    else:
        rows.append("inactive calendar          : none found (no calendar with status <> 'A')")
    ok = len(unknown) == 0
    _report(context, "FUNCTION", "fn_unknown_or_inactive", "RISK" if ok else "CHECK",
            "unknown and inactive calendars return 0 rows, exactly like an active calendar with no dates", rows,
            "the plugin cannot tell a typo or an inactive calendar from 'no dates': all three give 0 rows -> "
            "'No active data' error. Fix: raise a clear error in the function for unknown / inactive names")


def fn_exclude_misspelt(**context):
    run_only = _func(RUN_CALENDAR, None)
    good = _func(RUN_CALENDAR, EXCLUDE_CALENDAR)
    bad_name = EXCLUDE_CALENDAR + "_zz"
    bad = _func(RUN_CALENDAR, bad_name)
    silent = bad == run_only and len(good) < len(run_only)
    _report(context, "FUNCTION", "fn_exclude_misspelt", "RISK" if silent else "CHECK",
            "a misspelt exclude calendar should give an error; code predicts it is silently ignored",
            [f"run only                   : {len(run_only)} dates",
             f"run + '{EXCLUDE_CALENDAR}' : {len(good)} dates",
             f"run + '{bad_name}' (typo)  : {len(bad)} dates, same as run only: {bad == run_only}"],
            "a wrong or inactive exclude name removes nothing and raises nothing: DAGs would run on holidays. "
            "Fix: raise an error when p_exclude_calendar is given but not found / not active")


def fn_blank_vs_null_exclude(**context):
    null = _func(RUN_CALENDAR, None)
    blank = _func(RUN_CALENDAR, "")
    same = null == blank
    _report(context, "FUNCTION", "fn_blank_vs_null_exclude", "PASS" if same else "RISK",
            "exclude '' and NULL return the same dates (a blank name matches no calendar)",
            [f"exclude NULL : {len(null)} dates", f"exclude ''   : {len(blank)} dates   same: {same}"],
            "same dates, so the plugin's shared cache key for '' and None (RAM-12 / VAR-18) does not give wrong "
            "dates; only the lock id and the audit name differ" if same else
            "different dates for '' and NULL: one overwrites the other in the shared cache (RAM-12 / VAR-18)")


def fn_schema_checks(**context):
    dup = _q("SELECT calendar_name, count(*) FROM calendar.calendar GROUP BY 1 HAVING count(*) > 1 ORDER BY 2 DESC LIMIT 5")
    uniq = _q("SELECT indexdef FROM pg_indexes WHERE schemaname = 'calendar' AND tablename = 'calendar' "
              "AND indexdef ILIKE '%calendar_name%'")
    fn = _q("SELECT p.prosecdef, p.proconfig, p.provolatile FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace "
            "WHERE n.nspname = 'calendar' AND p.proname = 'get_run_dates'")
    longest = _q("SELECT max(length(calendar_name)) FROM calendar.calendar WHERE status = 'A'")[0][0] or 0
    col = _q("SELECT character_maximum_length FROM information_schema.columns WHERE table_schema = 'calendar' "
             "AND table_name = 'audit_log' AND column_name = 'resource_name'")
    col_len = col[0][0] if col else None
    secdef, config, volatile = fn[0] if fn else (None, None, None)
    unique_idx = any("UNIQUE" in i[0].upper() for i in uniq)
    problems = []
    if dup:
        problems.append("duplicate calendar names")
    if not unique_idx:
        problems.append("no UNIQUE index on calendar_name")
    if secdef and not any(str(c).startswith("search_path=") for c in (config or [])):
        problems.append("SECURITY DEFINER without search_path")
    if col_len and longest * 2 + 1 > col_len:
        problems.append("run + exclude name can exceed resource_name")
    _report(context, "FUNCTION", "fn_schema_checks", "PASS" if not problems else "RISK",
            "names unique, indexed; function safe; audit name column long enough",
            [f"duplicate calendar names     : {dup or 'none'}",
             f"index on calendar_name       : {[i[0] for i in uniq] or 'none'}",
             f"SECURITY DEFINER / config    : {secdef} / {config}   volatility: {volatile}",
             f"longest active calendar name : {longest} chars -> longest run-exclude name {longest * 2 + 1} "
             f"vs audit_log.resource_name {col_len}"],
            "; ".join(problems) or "no problems found")


# ------------------------------------------------------------------ part 2: the audit table
def audit_insert_privilege(**context):
    user, ok = _q("SELECT current_user, has_table_privilege(current_user, 'calendar.audit_log', 'INSERT')")[0]
    _report(context, "AUDIT", "audit_insert_privilege", "PASS" if ok else "FAIL",
            "the calendar_db user can INSERT into calendar.audit_log (every GET_RUN_DATES call writes a row)",
            [f"connection user : {user}", f"INSERT allowed  : {ok}"],
            "ok" if ok else "without INSERT every GET_RUN_DATES call fails, so every calendar falls back to its cache")


def _fetch_and_count(context, scenario, run, exclude, name):
    since = _db_now()
    tt = _plugin(run, exclude, ttl=1)
    key = tt._metadata_key()
    _clear(key)
    time.sleep(2)                                  # Variable now older than the 1 s TTL -> real DB fetch
    calls = [_call(tt), _call(tt), _call(tt)]      # 1st: DB, 2nd and 3rd: RAM
    db_calls = sum(c["db"] for c in calls)
    rows = _audit_count(name, since)
    latest = _q("SELECT resource_type, resource_name, action, performed_by, performed_at FROM calendar.audit_log "
                "WHERE resource_type = 'airflow-plugin' AND resource_name = %s AND performed_at >= %s "
                "ORDER BY performed_at DESC LIMIT 1", (name, since))
    context["ti"].xcom_push(key="row", value=[str(v) for v in latest[0]] if latest else None)
    return calls, db_calls, rows, latest, since


def audit_one_row_per_fetch(**context):
    calls, db_calls, rows, latest, since = _fetch_and_count(context, "audit_one_row_per_fetch", RUN_CALENDAR, None,
                                                           RUN_CALENDAR)
    ok = db_calls == 1 and rows == db_calls
    _report(context, "AUDIT", "audit_one_row_per_fetch", "PASS" if ok else ("CHECK" if rows > db_calls else "FAIL"),
            "3 plugin calls: 1 DB fetch + 2 RAM hits -> exactly 1 new audit row",
            [f"call {i + 1} : {_what(c)}   {c['ms']:.1f} ms   next run {c['next']}" for i, c in enumerate(calls)]
            + [f"DB fetches (plugin log) : {db_calls}", f"new audit rows          : {rows}  (since {since})"],
            "audit rows = DB fetches: RAM and Variable hits write nothing" if ok else
            "more rows than fetches: another scheduler may have fetched this calendar at the same time - run again"
            if rows > db_calls else "a DB fetch left no audit row")


def _what(r):
    if r["err"]:
        return "ERROR " + r["err"][:80]
    if r["db"]:
        return "DB"
    if r["backoff"]:
        return "back-off (no DB)"
    if r["variable"]:
        return "VARIABLE"
    return "RAM"


def audit_row_content(**context):
    row = context["ti"].xcom_pull(task_ids="audit_one_row_per_fetch", key="row")
    if not row:
        return _report(context, "AUDIT", "audit_row_content", "CHECK", "-", ["no row from audit_one_row_per_fetch"],
                       "run audit_one_row_per_fetch first")
    rtype, rname, action, by, at = row
    ok = rtype == "airflow-plugin" and rname == RUN_CALENDAR and action == "dates_fetched"
    _report(context, "AUDIT", "audit_row_content", "PASS" if ok else "FAIL",
            "resource_type 'airflow-plugin', resource_name = calendar, action 'dates_fetched', performed_by, time",
            [f"resource_type : {rtype}", f"resource_name : {rname}", f"action        : {action}",
             f"performed_by  : {by}", f"performed_at  : {at}"],
            ("content ok. Note: performed_by is always '" + by + "' - it does not say which scheduler / pod called")
            if ok else "unexpected row content")


def audit_run_exclude_name(**context):
    name = f"{RUN_CALENDAR}-{EXCLUDE_CALENDAR}"
    calls, db_calls, rows, latest, since = _fetch_and_count(context, "audit_run_exclude_name", RUN_CALENDAR,
                                                           EXCLUDE_CALENDAR, name)
    ok = db_calls == 1 and rows == 1
    _report(context, "AUDIT", "audit_run_exclude_name", "PASS" if ok else "CHECK",
            f"a run + exclude fetch writes resource_name '{name}'",
            [f"DB fetches : {db_calls}", f"rows named '{name}' : {rows}",
             f"latest row : {[str(v) for v in latest[0]] if latest else '-'}"],
            "names are joined with '-': 'a-b' + 'c' and 'a' + 'b-c' look the same in the audit log")


def audit_variable_hit(**context):
    since = _db_now()
    tt = _plugin(RUN_CALENDAR)
    _clear(tt._metadata_key())
    c = _call(tt)
    rows = _audit_count(RUN_CALENDAR, since)
    ok = c["variable"] and not c["db"] and rows == 0
    _report(context, "AUDIT", "audit_variable_hit", "PASS" if ok else "CHECK",
            "a new pod reading the fresh Variable makes no DB call and writes no audit row",
            [f"call       : {_what(c)}   {c['ms']:.1f} ms", f"new audit rows : {rows}"],
            "audit_log counts real DB fetches only" if ok else "path or row count not as expected")


def audit_empty_result(**context):
    since = _db_now()
    tt = _plugin(EMPTY_NAME)
    _clear(tt._metadata_key())
    calls = [_call(tt) for _ in range(5)]          # 1st: DB -> 0 rows -> raise; then back-off
    plugin_rows = _audit_count(EMPTY_NAME, since)
    _q(FUNC_SQL, (EMPTY_NAME, None), commit=True)   # same call, made directly and committed
    direct_rows = _audit_count(EMPTY_NAME, since) - plugin_rows
    gap = plugin_rows == 0 and direct_rows == 1
    _report(context, "AUDIT", "audit_empty_result", "RISK" if gap else "PASS",
            "code predicts: the plugin raises inside its transaction, so the audit row of an EMPTY result is "
            "rolled back; the same call committed directly does write a row",
            [f"plugin call {i + 1} : {_what(c)}" for i, c in enumerate(calls)]
            + [f"audit rows from the plugin calls : {plugin_rows}",
               f"audit rows from 1 direct call    : {direct_rows}",
               f"clean-up (optional): DELETE FROM calendar.audit_log WHERE resource_name = '{EMPTY_NAME}';"],
            "empty results leave NO audit trail - the calls that matter most for troubleshooting are missing"
            if gap else "empty results are audited")


def summary(**context):
    ti = context["ti"]
    rows = [ti.xcom_pull(task_ids=t, key="result") or {"scenario": t, "status": "NO RESULT", "detail": "-"}
            for t in TASKS]
    lines = [f"  {'TEST':<26} RESULT"] + [f"  {r['scenario']:<26} {r['status']}" for r in rows]
    log.info("[AUDIT-TEST] SUMMARY\n" + "\n".join(lines))
    counts = {s: sum(r["status"] == s for r in rows) for s in ("PASS", "RISK", "CHECK", "FAIL")}
    out = log.error if counts["FAIL"] or counts["CHECK"] else log.warning
    out(BAR)
    out(f"\u2588\u2588  >>> AUDIT + FUNCTION RESULT <<<   " + "   ".join(f"{k} {v}" for k, v in counts.items()))
    out(BAR)


with DAG(
    dag_id=DAG_ID,
    schedule=None,                    # Trigger to run
    start_date=START_DATE,
    catchup=False,
    is_paused_upon_creation=False,
    max_active_runs=1,
    tags=["calendar-test", "audit-log", "function"],
    doc_md=__doc__,
    default_args={"retries": 0},
) as dag:
    tasks = [PythonOperator(task_id=t, python_callable=globals()[t], trigger_rule="all_done") for t in TASKS]
    final = PythonOperator(task_id="summary", python_callable=summary, trigger_rule="all_done")
    for a, b in zip(tasks, tasks[1:] + [final]):
        a >> b


if __name__ == "__main__":
    dag.test()
