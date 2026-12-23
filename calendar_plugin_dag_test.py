"""
Airflow DAG file - END-TO-END test: real DAGs SCHEDULED BY the custom_calendar_timetable plugin.

Each test DAG has
    schedule = CustomCalendarTimetable(run_calendar=..., exclude_calendar=..., run_time=RUN_TIME,
                                       timezone_name=TIMEZONE_NAME)
so the SCHEDULER uses your plugin to decide when it runs. When a run starts, its task
"verify_run" checks that run:
    * started by the schedule (not a manual trigger)
    * the run date IS in GET_RUN_DATES(run_calendar, exclude_calendar)   (straight from the DB)
    * the run date is NOT an exclude-calendar day
    * the run time is exactly RUN_TIME in TIMEZONE_NAME
    * how late the scheduler started it
    * what the plugin says the NEXT run is, and that it matches the next DB date
and prints PASS / FAIL in a highlighted block.

HOW TO USE
  1. Set RUN_TIME a few minutes after you will deploy (in TIMEZONE_NAME), on a day that is in
     your run calendar (and not an exclude day). Example: deploy 21:30 IST -> RUN_TIME "21:40".
  2. Deploy. In the UI the DAGs show  Schedule "Calendar: ..., excluding: ..., at 21:40 (Asia/Kolkata)"
     and Next Run = today 21:40 (or the next calendar day if that time has passed).
  3. At RUN_TIME the scheduler starts them by itself. Open each DAG -> verify_run -> Logs.
  4. Afterwards "Next Run" in the UI should move to the next calendar day.
  If Next Run stays empty or nothing starts, that is a finding too (see the plugin review).

DAG ids: calendar_sched_test_01_..., calendar_sched_test_02_...   (search "calendar_sched_test")
Needs plugins/custom_calendar_timetable.py.
"""
from __future__ import annotations

from datetime import date, datetime, timedelta, timezone
import logging
import re

import pendulum
from airflow.sdk import DAG
from airflow.providers.standard.operators.python import PythonOperator

# ---- your calendar plugin: plugins/custom_calendar_timetable.py ----
import custom_calendar_timetable as calendar_plugin
from custom_calendar_timetable import CustomCalendarTimetable

# ================================ FILL IN ================================
# (run_calendar, exclude_calendar) - one scheduled DAG per line. None = no exclude calendar.
TEST_PAIRS = [
    ("prf_nyse_business_next_day", None),
    ("prf_nyse_business_next_day", "nyse_holidays"),
]
RUN_TIME = "21:40"                  # HH:MM - set a few minutes after you deploy (see HOW TO USE)
TIMEZONE_NAME = "Asia/Kolkata"      # RUN_TIME is in this timezone (None = Airflow default, usually UTC)
POSTGRES_CONN_ID = "calendar_db"    # same connection your plugin uses
DAG_NAME = "calendar_sched_test"
# =========================================================================

log = logging.getLogger("airflow.task")
BAR = "█" * 100


def _use_task_safe_airflow_access():
    """Inside a task Airflow 3 blocks airflow.models.Variable.set ('Session must be set before!').
    For this task process only, point the plugin at the task-safe airflow.sdk versions."""
    try:
        from airflow.sdk import Variable as SdkVariable
    except ImportError:
        return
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


def db_dates(run_calendar, exclude_calendar):
    from airflow.providers.postgres.hooks.postgres import PostgresHook

    rows = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID).get_records(
        "SELECT * FROM CALENDAR.GET_RUN_DATES(%s::varchar, %s::varchar)",
        parameters=(run_calendar, exclude_calendar))
    return sorted({(r[0].date() if isinstance(r[0], datetime) else r[0]) for r in rows or []})


def verify_run(run_calendar, exclude_calendar, **context):
    from airflow.timetables.base import DataInterval, TimeRestriction

    _use_task_safe_airflow_access()
    started = datetime.now(timezone.utc)
    dag_run = context.get("dag_run")
    run_type = str(getattr(dag_run, "run_type", "") or "").lower()
    scheduled = (getattr(dag_run, "run_after", None) or context.get("data_interval_start")
                 or context.get("logical_date"))
    tt = CustomCalendarTimetable(run_calendar=run_calendar, exclude_calendar=exclude_calendar,
                                 run_time=RUN_TIME, timezone_name=TIMEZONE_NAME)
    tz = pendulum.timezone(tt.timezone_name)
    results = []

    def add(status, what, detail):
        results.append(status)
        (log.error if status == "FAIL" else log.warning)(f"██  {status:<4}  {what:<38} {detail}")

    log.warning(BAR)
    log.warning(f"██  SCHEDULED-DAG TEST   {context['dag'].dag_id}")
    log.warning(f"██  schedule: {tt.summary}")
    log.warning(BAR)

    if "scheduled" in run_type:
        add("PASS", "started by the plugin schedule", f"run_type={run_type}")
    else:
        add("INFO", "started by the plugin schedule",
            f"run_type={run_type or '?'} - a manual trigger does not test the schedule; wait for RUN_TIME")
    if scheduled is None:
        add("FAIL", "scheduled time", "no run_after / data interval on this run")
        log.warning(BAR)
        return
    sched_local = pendulum.instance(scheduled).in_timezone(tz)
    run_day = sched_local.date()
    log.warning(f"██        scheduled for {sched_local} ({pendulum.instance(scheduled).in_timezone('UTC')} UTC)")

    dates = db_dates(run_calendar, exclude_calendar)
    want = [tuple(int(x) for x in t.split(":")) for t in RUN_TIME.split(",")]
    if "scheduled" in run_type:
        add("PASS" if run_day in set(dates) else "FAIL", "run date is a calendar date",
            f"{run_day} {'is' if run_day in set(dates) else 'is NOT'} in GET_RUN_DATES({run_calendar}, {exclude_calendar})")
        if exclude_calendar:
            excl = set(db_dates(exclude_calendar, None) or [])
            if excl:
                add("PASS" if run_day not in excl else "FAIL", "run date is not an excluded day",
                    f"{run_day} {'is not' if run_day not in excl else 'IS'} a '{exclude_calendar}' day")
            else:
                add("INFO", "run date is not an excluded day", f"'{exclude_calendar}' has no dates of its own to compare")
        ok_time = (sched_local.hour, sched_local.minute) in want
        add("PASS" if ok_time else "FAIL", "run time is RUN_TIME",
            f"{sched_local.strftime('%H:%M')} {tz.name} vs RUN_TIME {RUN_TIME}")
        delay = round((started - pendulum.instance(scheduled)).total_seconds(), 1)
        add("INFO", "scheduler delay", f"task started {delay} s after the scheduled time")

    # what will the plugin schedule next?
    try:
        nxt = tt.next_dagrun_info(
            last_automated_data_interval=DataInterval(pendulum.instance(scheduled), pendulum.instance(scheduled)),
            restriction=TimeRestriction(earliest=pendulum.instance(scheduled), latest=None, catchup=False))
        if nxt is None:
            add("FAIL", "next run", "plugin returned NO next run - the DAG would stop being scheduled")
        else:
            nxt_local = pendulum.instance(nxt.run_after).in_timezone(tz)
            # expected: the first DB date + RUN_TIME that is AFTER this run
            sched_p = pendulum.instance(scheduled)
            candidates = sorted(pendulum.datetime(d.year, d.month, d.day, hour=h, minute=m, tz=tz)
                                for d in dates for h, m in want)
            exp = next((c for c in candidates if c > sched_p), None)
            ok = exp is not None and nxt_local == exp
            add("PASS" if ok else "FAIL", "next run",
                f"plugin {nxt_local} | expected from the DB {exp}")
    except Exception as exc:
        add("FAIL", "next run", f"{type(exc).__name__}: {exc}")

    log.warning(BAR)
    fails = results.count("FAIL")
    (log.error if fails else log.warning)(
        f"██  RESULT: {'ALL CHECKS PASSED' if not fails else f'{fails} CHECK(S) FAILED'}   "
        f"({results.count('PASS')} pass, {fails} fail, {results.count('INFO')} info)")
    log.warning(BAR)
    if fails:
        raise AssertionError(f"{fails} check(s) failed - see the highlighted lines above")


def _slug(text):
    return re.sub(r"[^A-Za-z0-9_]+", "_", text)[:40].strip("_")


for i, (run_cal, excl_cal) in enumerate(TEST_PAIRS, start=1):
    dag_id = f"{DAG_NAME}_{i:02d}_{_slug(run_cal)}" + (f"_x_{_slug(excl_cal)}" if excl_cal else "")
    with DAG(
        dag_id=dag_id,
        # ---- the schedule IS your plugin ----
        schedule=CustomCalendarTimetable(
            run_calendar=run_cal,
            exclude_calendar=excl_cal,
            run_time=RUN_TIME,
            timezone_name=TIMEZONE_NAME,
        ),
        start_date=datetime(2026, 12, 1, tzinfo=timezone.utc),
        catchup=False,
        is_paused_upon_creation=False,
        max_active_runs=1,
        tags=["calendar-test", "scheduled-by-plugin"],
        doc_md=f"Scheduled by CustomCalendarTimetable(run_calendar=`{run_cal}`, exclude_calendar=`{excl_cal}`, "
               f"run_time=`{RUN_TIME}`, timezone_name=`{TIMEZONE_NAME}`). Task `verify_run` checks each run.",
        default_args={"retries": 0, "execution_timeout": timedelta(minutes=10)},
    ) as dag:
        PythonOperator(task_id="verify_run", python_callable=verify_run,
                       op_kwargs={"run_calendar": run_cal, "exclude_calendar": excl_cal})
    globals()[dag_id] = dag
