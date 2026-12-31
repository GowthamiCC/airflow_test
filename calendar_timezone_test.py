"""
CALENDAR PLUGIN - TIMEZONE TEST   (new plugin; plugin code NOT changed)

DAG name to search:  calendar_timezone_test
  * runs once after deploy; click "Trigger" to run it again; "summary" shows every result

The question (RT-16 / observation 7)
  GET_RUN_DATES returns only dates >= CURRENT_DATE of the calendar DB, which runs in UTC. A DAG with
  timezone_name behind UTC (e.g. America/New_York) is still on "yesterday" when the UTC date has already
  moved on. Is today's (local) date then missing, so today's run is skipped?

How each check works
  For every timezone in TIMEZONES the task asks the plugin (fresh fetch, exactly as the scheduler does) for
  the next run at RUN_TIME local time, and compares it with the EXPECTED next run worked out straight from
  the calendar table (calendar.calendar_date), which has no UTC filter.

  WHEN TO RUN: the gap can only show while the local date is behind the UTC date:
     America/New_York   00:00-05:00 UTC  (05:30-10:30 IST)
     Pacific/Pago_Pago  00:00-11:00 UTC  (05:30-16:30 IST)
     Etc/GMT+12         00:00-12:00 UTC  (05:30-17:30 IST)
  Run it between 05:30 and 10:30 IST to cover New York; the summary says for each zone whether the gap
  was testable at that moment.

Tasks
  tz_function_today   GET_RUN_DATES called directly: first date returned vs UTC today vs local today
  tz_next_run         plugin next run per timezone vs expected from the calendar table
  tz_dst              New York daylight saving (14 Mar 2027 / 7 Nov 2027): run stays at RUN_TIME local
  tz_default_invalid  timezone_name=None uses Airflow's default timezone; an invalid name fails at DAG load
  summary

SAFE: only reads the calendar; the real cached Variable of TZ_CALENDAR is refreshed with its real dates.
GET_RUN_DATES direct calls are rolled back (no audit rows).
"""
from datetime import date, datetime, timedelta, timezone
import json
import logging
import time

import pendulum
from airflow.sdk import DAG
from airflow.providers.standard.operators.python import PythonOperator

import custom_calendar_timetable as calendar_plugin
from custom_calendar_timetable import CustomCalendarTimetable

# ====================== FILL IN HERE ======================
TZ_CALENDAR = "prf_nyse_business_next_day"   # REAL active calendar with dates for the coming weeks (daily is best)
RUN_TIME = "23:30"                           # late local time, so today's run is still ahead when the date lags
TIMEZONES = ["UTC", "Asia/Kolkata", "Europe/London", "America/New_York", "America/Los_Angeles",
             "Pacific/Pago_Pago", "Etc/GMT+12", "Pacific/Kiritimati"]
CONN_ID = "calendar_db"
CALENDAR_SCHEMA = "calendar"
# ==========================================================

DAG_ID = "calendar_timezone_test"
START_DATE = datetime(2026, 12, 1, tzinfo=timezone.utc)
log = logging.getLogger("airflow.task")
BAR = "█" * 100
TASKS = ["tz_function_today", "tz_next_run", "tz_dst", "tz_default_invalid"]


# ------------------------------------------------------------------ helpers
def _prepare():
    """For THIS task process only: task-safe Variable writes (Airflow 3 blocks session writes in tasks)."""
    from airflow.sdk import Variable as SdkVariable
    missing = object()

    class TaskSafeVariable:
        @staticmethod
        def get(key, default_var=missing, deserialize_json=False, **kw):
            if default_var is missing:
                return SdkVariable.get(key, deserialize_json=deserialize_json)
            return SdkVariable.get(key, default=default_var, deserialize_json=deserialize_json)

        @staticmethod
        def set(key, value, description=None, serialize_json=False, **kw):
            return SdkVariable.set(key, value, description=description, serialize_json=serialize_json)

        @staticmethod
        def delete(key, **kw):
            return SdkVariable.delete(key) if hasattr(SdkVariable, "delete") else None

    calendar_plugin.Variable = TaskSafeVariable


def _reset(tt, drop_variable=False):
    key = tt._metadata_key()
    with calendar_plugin._PROCESS_CACHE_LOCK:
        calendar_plugin._PROCESS_CACHE.pop(key, None)
    with calendar_plugin._EMPTY_RESULT_BACKOFF_LOCK:
        for k in [k for k in calendar_plugin._EMPTY_RESULT_BACKOFF if k[0] == key]:
            calendar_plugin._EMPTY_RESULT_BACKOFF.pop(k, None)
    if drop_variable:
        from airflow.sdk import Variable as SdkVariable
        try:
            SdkVariable.delete(key)
        except Exception:
            pass


def _tt(tz_name, **kw):
    _prepare()
    return CustomCalendarTimetable(run_calendar=TZ_CALENDAR, run_time=kw.pop("run_time", RUN_TIME),
                                   timezone_name=tz_name, calendar_schema=CALENDAR_SCHEMA, **kw)


def _db():
    from airflow.providers.postgres.hooks.postgres import PostgresHook
    return PostgresHook(postgres_conn_id=CONN_ID).get_conn()


def _calendar_table_dates(start, end):
    """Dates of TZ_CALENDAR straight from the calendar table (no CURRENT_DATE filter)."""
    conn = _db()
    try:
        with conn.cursor() as cur:
            cur.execute(f"SELECT d.calendar_date FROM {CALENDAR_SCHEMA}.calendar_date d "
                        f"JOIN {CALENDAR_SCHEMA}.calendar c ON c.calendar_id = d.calendar_id "
                        f"WHERE c.calendar_name = %s AND d.calendar_date BETWEEN %s AND %s "
                        f"ORDER BY d.calendar_date", (TZ_CALENDAR, start, end))
            return [r[0] for r in cur.fetchall()]
    finally:
        try:
            conn.rollback()
        except Exception:
            pass
        conn.close()


def _function_first_date():
    conn = _db()
    try:
        with conn.cursor() as cur:
            cur.execute(f"SELECT * FROM {CALENDAR_SCHEMA}.get_run_dates(%s::varchar, NULL::varchar)", (TZ_CALENDAR,))
            rows = cur.fetchall()
            return (min(r[0] for r in rows) if rows else None), len(rows)
    finally:
        try:
            conn.rollback()
        except Exception:
            pass
        conn.close()


def _ask(tt, earliest=None, last=None):
    from airflow.timetables.base import DataInterval, TimeRestriction
    info = tt.next_dagrun_info(
        last_automated_data_interval=DataInterval.exact(last) if last is not None else None,
        restriction=TimeRestriction(earliest=earliest or datetime.now(timezone.utc), latest=None, catchup=False))
    return info.run_after if info is not None else None


def _report(context, check, status, expected, steps, detail=""):
    out = log.error if status == "FAIL" else log.warning
    out(BAR)
    out(f"██  TIMEZONE   {check:<22} {status}")
    out(f"██  expected : {expected}")
    for label, text in steps:
        out(f"██  {label:<26} {text}")
    if detail:
        out(f"██  result   : {detail}")
    out(BAR)
    context["ti"].xcom_push(key="result", value={"check": check, "status": status, "detail": detail})
    if status == "FAIL":
        raise RuntimeError(f"{check}: {detail or expected}")


# ------------------------------------------------------------------ checks
def tz_function_today(**context):
    utc_today = datetime.now(timezone.utc).date()
    first, n = _function_first_date()
    steps = [("UTC now", f"{datetime.now(timezone.utc):%Y-%m-%d %H:%M} (UTC today {utc_today})"),
             ("GET_RUN_DATES", f"{n} dates, first {first}")]
    behind = []
    for tz in TIMEZONES:
        local_today = pendulum.now(tz).date()
        steps.append((f"local today {tz}", f"{local_today}{'  <- behind UTC right now' if local_today < utc_today else ''}"))
        if local_today < utc_today:
            behind.append(tz)
    table = _calendar_table_dates(utc_today - timedelta(days=1), utc_today)
    y_in_table = (utc_today - timedelta(days=1)) in table
    steps.append(("calendar table", f"has UTC-yesterday {utc_today - timedelta(days=1)}: {y_in_table}"))
    filters_utc = first is not None and first >= utc_today
    status = "RISK" if filters_utc and behind and y_in_table else "INFO"
    _report(context, "function_today", status,
            "GET_RUN_DATES starts at the DB's UTC date; zones behind UTC may need yesterday-UTC (= their today)",
            steps,
            (f"function starts at UTC today; for {', '.join(behind)} today's local date "
             f"{utc_today - timedelta(days=1)} is NOT returned" if status == "RISK" else
             "no zone is behind the UTC date right now (or the calendar has no date for UTC-yesterday): "
             "run between 05:30 and 17:30 IST to see the gap"))


def tz_next_run(**context):
    utc_today = datetime.now(timezone.utc).date()
    table = _calendar_table_dates(utc_today - timedelta(days=2), utc_today + timedelta(days=30))
    hh, mm = int(RUN_TIME[:2]), int(RUN_TIME[3:5])
    steps, gaps, wrong, testable = [], [], [], []
    first = True
    for tz in TIMEZONES:
        tt = _tt(tz)
        _reset(tt, drop_variable=first)          # one fresh DB fetch, then shared cache - as in production
        first = False
        now_local = pendulum.now(tz)
        expected = None
        for d in table:
            start = pendulum.datetime(d.year, d.month, d.day, hh, mm, tz=tz)
            if d >= now_local.date() and start > now_local:
                expected = start
                break
        got = _ask(tt)
        got_local = pendulum.instance(got).in_timezone(tz) if got is not None else None
        lag = now_local.date() < utc_today
        if lag:
            testable.append(tz)
        mark = "OK" if got_local == expected else ("GAP" if lag and got_local and expected and got_local > expected
                                                    else "DIFF")
        steps.append((tz, f"local now {now_local:%Y-%m-%d %H:%M}  expected {expected and expected.strftime('%Y-%m-%d %H:%M')}"
                          f"  plugin {got_local and got_local.strftime('%Y-%m-%d %H:%M')}  {mark}"
                          f"{'  (local date behind UTC)' if lag else ''}"))
        if mark == "GAP":
            gaps.append(tz)
        elif mark == "DIFF":
            wrong.append(tz)
    status = "FAIL" if wrong else ("RISK" if gaps else "PASS")
    _report(context, "next_run", status,
            f"next run = first calendar date (from the calendar table) at {RUN_TIME} local that is still ahead",
            steps,
            (f"GAP CONFIRMED for {', '.join(gaps)}: today's local run is skipped because GET_RUN_DATES starts at "
             f"the UTC date. Fix (DB): calendar_date >= CURRENT_DATE - 1" if gaps else
             f"unexpected difference for {', '.join(wrong)}" if wrong else
             "all zones correct" + ("" if testable else " - but no zone was behind the UTC date now, so the gap "
                                                         "could not be tested: run between 05:30 and 17:30 IST")))


def tz_dst(**context):
    tz = "America/New_York"
    tt = _tt(tz)
    _reset(tt)
    steps, ok = [], True
    hh, mm = int(RUN_TIME[:2]), int(RUN_TIME[3:5])
    for label, start in (("spring forward 14 Mar 2027", date(2027, 3, 10)), ("fall back 7 Nov 2027", date(2027, 11, 3))):
        earliest = pendulum.datetime(start.year, start.month, start.day, tz=tz)
        last, runs = None, []
        for _ in range(5):
            got = _ask(tt, earliest=earliest, last=last)
            if got is None:
                break
            runs.append(got)
            last = got
        local = [pendulum.instance(r).in_timezone(tz) for r in runs]
        offsets = sorted({r.utcoffset().total_seconds() / 3600 for r in local})
        same_time = all((r.hour, r.minute) == (hh, mm) for r in local)
        ok = ok and same_time and bool(runs)
        steps.append((label, ", ".join(f"{r:%m-%d %H:%M} (UTC{r.utcoffset().total_seconds() / 3600:+.0f})" for r in local)
                      or "no runs (calendar has no dates there?)"))
        steps.append(("", f"all at {RUN_TIME} local: {same_time}; UTC offsets seen {offsets}"))
    _report(context, "dst", "PASS" if ok else "FAIL",
            f"every run at {RUN_TIME} New York time; the UTC time moves by one hour across the change",
            steps, "daylight saving handled" if ok else "run time changed across daylight saving (or no dates)")


def tz_default_invalid(**context):
    from airflow import settings as airflow_settings
    steps = []
    default = _tt(None)
    steps.append(("timezone_name=None", f"plugin uses {default.timezone_name} "
                                        f"(Airflow default_timezone {getattr(airflow_settings.TIMEZONE, 'name', airflow_settings.TIMEZONE)})"))
    invalid_ok = True
    for bad in ("New York", "IST", "Asia/Kolkatta"):
        try:
            CustomCalendarTimetable(run_calendar=TZ_CALENDAR, timezone_name=bad)
            steps.append((f"timezone_name={bad!r}", "accepted"))
            if bad != "IST":
                invalid_ok = False
        except Exception as exc:
            steps.append((f"timezone_name={bad!r}", f"rejected: {type(exc).__name__}"))
    same = default.timezone_name == getattr(airflow_settings.TIMEZONE, "name", None)
    _report(context, "default_invalid", "PASS" if same and invalid_ok else "FAIL",
            "None -> Airflow default timezone; misspelt names rejected when the DAG loads (import error)", steps,
            f"default {default.timezone_name}; invalid names {'rejected' if invalid_ok else 'ACCEPTED'}")


def summary(**context):
    ti = context["ti"]
    rows = [ti.xcom_pull(task_ids=t, key="result") or {"check": t, "status": "NO RESULT", "detail": "no report"}
            for t in TASKS]
    bad = [r for r in rows if r["status"] in ("FAIL", "NO RESULT")]
    out = log.error if bad else log.warning
    out(BAR)
    out("██  >>> TIMEZONE TEST RESULT <<<   " + "   ".join(
        f"{s} {sum(1 for r in rows if r['status'] == s)}" for s in ("PASS", "RISK", "INFO", "FAIL", "NO RESULT")
        if any(r["status"] == s for r in rows)))
    for r in rows:
        out(f"██  {r['status']:<9} {r['check']:<18} {r['detail']}")
    out(BAR)


with DAG(
    dag_id=DAG_ID,
    schedule="@once",
    start_date=START_DATE,
    catchup=False,
    is_paused_upon_creation=False,
    max_active_runs=1,
    tags=["calendar-test", "timezone"],
    doc_md=__doc__,
    default_args={"retries": 0},
) as dag:
    tasks = [PythonOperator(task_id=t, python_callable=globals()[t],
                            trigger_rule="all_success" if i == 0 else "all_done")
             for i, t in enumerate(TASKS)]
    final = PythonOperator(task_id="summary", python_callable=summary, trigger_rule="all_done")
    for a, b in zip(tasks, tasks[1:] + [final]):
        a >> b


if __name__ == "__main__":
    dag.test()
