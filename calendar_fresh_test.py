"""
CALENDAR FRESH TEST - one DAG that follows one calendar through every layer, from an empty cache
(plugin NOT changed; safe: started by Trigger, NOT scheduled by the plugin, so it cannot crash the scheduler)

DAG name:  calendar_fresh_test      (Trigger to run)

  task                what it does                                                         expected
  1_start_clean       deletes the cache Variable of THIS calendar (if CLEAR_CACHE_FIRST),   Variable: missing
                      counts audit rows for it
  2_db_then_ram       new pod (empty RAM): ask the plugin -> must go to the DB;            call 1: DB, +1 audit row,
                      ask again in the same pod -> must come from RAM                      Variable written; call 2: RAM
  3_variable_new_pod  another new pod (empty RAM) asks -> reads the Variable task 2 wrote  VARIABLE, +0 audit rows
  4_summary           one table: layer, time, next run, audit rows, Variable state

Only this one calendar (combination) is touched. Other calendars' caches are left alone.
"""
from datetime import datetime, timezone
import json
import logging
import threading
import time

from airflow.sdk import DAG
from airflow.providers.standard.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook

import custom_calendar_timetable as calendar_plugin
from custom_calendar_timetable import CustomCalendarTimetable

# ====================== FILL IN HERE ======================
RUN_CALENDAR = "prf_nyse_business_next_day"   # a real calendar WITH future dates
EXCLUDE_CALENDAR = None                       # e.g. "nyse_holidays", or None
CLEAR_CACHE_FIRST = True                      # delete this calendar's cache Variable at the start
CONN_ID = "calendar_db"
# ==========================================================

DAG_ID = "calendar_fresh_test"
START_DATE = datetime(2026, 12, 1, tzinfo=timezone.utc)
log = logging.getLogger("airflow.task")
BAR = "\u2588" * 100
DB_MARK = "Invoking GET_RUN_DATES"
EMPTY_MARK = "returned no data"
BACKOFF_MARK = "Skipping GET_RUN_DATES"
VAR_MARK = "Cache refreshed from variable"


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


def _tt():
    _use_task_safe_airflow_access(calendar_plugin)
    return CustomCalendarTimetable(run_calendar=RUN_CALENDAR, exclude_calendar=EXCLUDE_CALENDAR)


def _audit_name():
    return f"{RUN_CALENDAR}-{EXCLUDE_CALENDAR}" if EXCLUDE_CALENDAR else RUN_CALENDAR


def _q(sql, params=None):
    conn = PostgresHook(postgres_conn_id=CONN_ID).get_conn()
    try:
        with conn.cursor() as cur:
            cur.execute(sql, params)
            rows = cur.fetchall()
        conn.rollback()
        return rows
    finally:
        conn.close()


def _audit_rows():
    return _q("SELECT count(*) FROM calendar.audit_log WHERE resource_type = 'airflow-plugin' "
              "AND resource_name = %s", (_audit_name(),))[0][0]


def _variable_state(key):
    raw = _sdk_variable().get(key, default=None)
    if raw is None:
        return "missing"
    try:
        rec = json.loads(raw)
        age = time.time() - float(rec["fetched_at"])
        return f"present, {len(rec.get('dates', []))} dates, fetched {int(age)} s ago"
    except Exception:
        return "present but not valid JSON"


def _layer(r):
    if r["err"]:
        return "ERROR"
    if r["db"]:
        return "DB"
    if r["backoff"]:
        return "BACK-OFF"
    if r["variable"]:
        return "VARIABLE"
    return "RAM"


def _box(title, lines, bad=False):
    out = log.error if bad else log.warning
    out(BAR)
    out(f"\u2588\u2588  {title}")
    for l in lines:
        out(f"\u2588\u2588  {l}")
    out(BAR)


def task_1_start_clean(**context):
    tt = _tt()
    key = tt._metadata_key()
    before = _variable_state(key)
    deleted = False
    if CLEAR_CACHE_FIRST and before != "missing":
        if hasattr(_sdk_variable(), "delete"):
            _sdk_variable().delete(key)
            deleted = True
    after = _variable_state(key)
    rows = _audit_rows()
    ok = after == "missing"
    _box(f"1 START CLEAN   {'PASS' if ok else 'CHECK'}",
         [f"calendar        : {RUN_CALENDAR}" + (f" + exclude {EXCLUDE_CALENDAR}" if EXCLUDE_CALENDAR else ""),
          f"cache Variable  : {key}",
          f"Variable before : {before}" + ("   -> deleted by this task" if deleted else ""),
          f"Variable now    : {after}",
          f"audit rows now  : {rows}  (resource_name '{_audit_name()}')",
          "scheduler RAM   : not visible from a task (each task has its own empty RAM)"], bad=not ok)
    context["ti"].xcom_push(key="r", value={"variable": after, "audit": rows, "key": key})


def task_2_db_then_ram(**context):
    tt = _tt()
    key = tt._metadata_key()
    _clear(key)                                   # this pod: empty RAM, no back-off
    a0 = _audit_rows()
    c1 = _call(tt)
    a1 = _audit_rows()
    v1 = _variable_state(key)
    c2 = _call(tt)
    a2 = _audit_rows()
    ok = _layer(c1) == "DB" and a1 - a0 == 1 and v1.startswith("present") and _layer(c2) == "RAM" and a2 == a1
    _box(f"2 DB THEN RAM   {'PASS' if ok else 'CHECK'}",
         [f"call 1 (empty RAM, no Variable) : {_layer(c1):<8} {c1['ms']:8.1f} ms   next run {c1['next'] or c1['err']}",
          f"   audit rows                   : {a0} -> {a1}  (+{a1 - a0})",
          f"   Variable after               : {v1}",
          f"call 2 (same pod)               : {_layer(c2):<8} {c2['ms']:8.1f} ms   next run {c2['next'] or c2['err']}",
          f"   audit rows                   : {a1} -> {a2}  (+{a2 - a1})"]
         + ([] if _layer(c1) == "DB" else ["call 1 was not DB: the Variable already existed - run task 1 again "
                                          "right before, or another scheduler refreshed it"]), bad=not ok)
    context["ti"].xcom_push(key="r", value={"l1": _layer(c1), "ms1": c1["ms"], "next1": str(c1["next"] or c1["err"]),
                                            "a_db": a1 - a0, "var": v1, "l2": _layer(c2), "ms2": c2["ms"],
                                            "a_ram": a2 - a1, "ok": ok})


def task_3_variable_new_pod(**context):
    tt = _tt()
    key = tt._metadata_key()
    _clear(key)
    a0 = _audit_rows()
    c = _call(tt)
    a1 = _audit_rows()
    ok = _layer(c) == "VARIABLE" and a1 == a0
    _box(f"3 VARIABLE NEW POD   {'PASS' if ok else 'CHECK'}",
         [f"call (new pod, empty RAM) : {_layer(c):<8} {c['ms']:8.1f} ms   next run {c['next'] or c['err']}",
          f"   audit rows             : {a0} -> {a1}  (+{a1 - a0})",
          f"   Variable               : {_variable_state(key)}"], bad=not ok)
    context["ti"].xcom_push(key="r", value={"l": _layer(c), "ms": c["ms"], "next": str(c["next"] or c["err"]),
                                            "a": a1 - a0, "ok": ok})


def task_4_summary(**context):
    ti = context["ti"]
    s1 = ti.xcom_pull(task_ids="1_start_clean", key="r") or {}
    s2 = ti.xcom_pull(task_ids="2_db_then_ram", key="r") or {}
    s3 = ti.xcom_pull(task_ids="3_variable_new_pod", key="r") or {}
    rows = [
        f"{'STEP':<34} {'LAYER':<9} {'TIME':>10}  {'AUDIT +':>7}  NEXT RUN",
        f"{'start: Variable ' + str(s1.get('variable')):<34} {'-':<9} {'-':>10}  {'-':>7}  audit rows at start: {s1.get('audit')}",
        f"{'new pod, empty cache (call 1)':<34} {s2.get('l1', '?'):<9} {s2.get('ms1', 0):>8.1f} ms  {s2.get('a_db', '?'):>7}  {s2.get('next1')}",
        f"{'same pod again (call 2)':<34} {s2.get('l2', '?'):<9} {s2.get('ms2', 0):>8.1f} ms  {s2.get('a_ram', '?'):>7}",
        f"{'another new pod':<34} {s3.get('l', '?'):<9} {s3.get('ms', 0):>8.1f} ms  {s3.get('a', '?'):>7}  {s3.get('next')}",
    ]
    ok = bool(s2.get("ok")) and bool(s3.get("ok"))
    _box(f">>> FRESH TEST RESULT <<<   {'PASS' if ok else 'CHECK'}   calendar {RUN_CALENDAR}"
         + (f" + {EXCLUDE_CALENDAR}" if EXCLUDE_CALENDAR else ""),
         rows + ["expected: DB (+1 audit row) -> RAM (+0) -> VARIABLE (+0); same next run everywhere"], bad=not ok)


with DAG(
    dag_id=DAG_ID,
    schedule=None,                   # Trigger to run
    start_date=START_DATE,
    catchup=False,
    is_paused_upon_creation=False,
    max_active_runs=1,
    tags=["calendar-test", "fresh"],
    doc_md=__doc__,
    default_args={"retries": 0},
) as dag:
    t1 = PythonOperator(task_id="1_start_clean", python_callable=task_1_start_clean)
    t2 = PythonOperator(task_id="2_db_then_ram", python_callable=task_2_db_then_ram)
    t3 = PythonOperator(task_id="3_variable_new_pod", python_callable=task_3_variable_new_pod)
    t4 = PythonOperator(task_id="4_summary", python_callable=task_4_summary, trigger_rule="all_done")
    t1 >> t2 >> t3 >> t4


if __name__ == "__main__":
    dag.test()
