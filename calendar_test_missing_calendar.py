"""
Airflow DAG file - test a run_calendar name that does NOT exist in the DB.

One DAG:  cal_missingcal_<TEST_ID>
It runs once, immediately after deploy, and calls
    CustomCalendarTimetables(run_calendar=MISSING_CALENDAR)
exactly like the scheduler would, then logs a highlighted verdict:

  A) ERROR RAISED      - the timetable rejects the unknown calendar with an error
                         (good: the problem is visible)
  B) NO NEXT RUN       - no error, but no next run either
                         (risky: a DAG with this calendar would silently never run)
  C) GOT A DATE        - a next run came back although the calendar does not exist
                         (suspicious: some fallback/default is being used)

The task itself always succeeds; read the verdict in the log or in the return value.
Self-contained: does not need calendar_load_test_common.py.
Change TEST_ID to run again.
"""
from datetime import datetime, timedelta, timezone
import logging
import time
import traceback

from airflow.sdk import DAG
from airflow.providers.standard.operators.python import PythonOperator

TEST_ID = "v1"
MISSING_CALENDAR = "calendar_that_does_not_exist_xyz"   # <- any name that is NOT in the DB
CONTROL_CALENDAR = "prf_nyse_business_next_day"         # a calendar that DOES exist, for comparison

START_DATE = datetime(2026, 12, 6, tzinfo=timezone.utc)
log = logging.getLogger("airflow.task")
BAR = "█" * 90


def _ask_timetable(run_calendar):
    """Build the timetable and ask for the next run; return timing + outcome."""
    from airflow.timetables.base import TimeRestriction
    from custom_calendar_timetable import CustomCalendarTimetables

    t0 = time.perf_counter()
    stage = "create"
    try:
        tt = CustomCalendarTimetables(run_calendar=run_calendar)
        stage = "next_dagrun_info"
        info = tt.next_dagrun_info(
            last_automated_data_interval=None,
            restriction=TimeRestriction(earliest=datetime.now(timezone.utc), latest=None, catchup=False),
        )
        elapsed = time.perf_counter() - t0
        return {"elapsed_sec": round(elapsed, 3), "error": None, "error_stage": None,
                "next_run_after": str(info.run_after) if info else None}
    except Exception as exc:
        elapsed = time.perf_counter() - t0
        return {"elapsed_sec": round(elapsed, 3), "error": f"{type(exc).__name__}: {exc}",
                "error_stage": stage, "traceback": traceback.format_exc(limit=5),
                "next_run_after": None}


def check_missing_calendar(**context):
    missing = _ask_timetable(MISSING_CALENDAR)
    control = _ask_timetable(CONTROL_CALENDAR) if CONTROL_CALENDAR else None

    if missing["error"]:
        verdict, emit = "A) ERROR RAISED - the unknown calendar is rejected (visible failure)", log.warning
    elif missing["next_run_after"] is None:
        verdict, emit = "B) NO NEXT RUN - no error, the DAG would SILENTLY never run", log.error
    else:
        verdict, emit = "C) GOT A DATE - a next run was returned for a calendar that does not exist", log.error

    emit(BAR)
    emit(f"██  MISSING CALENDAR TEST   run_calendar='{MISSING_CALENDAR}'")
    emit(BAR)
    emit(f"██  VERDICT: {verdict}")
    emit(f"██  time taken: {round(missing['elapsed_sec'] * 1000)} ms")
    if missing["error"]:
        emit(f"██  error at {missing['error_stage']}: {missing['error']}")
    else:
        emit(f"██  next_run_after: {missing['next_run_after']}")
    if control:
        ctl = (f"error: {control['error']}" if control["error"]
               else f"next_run_after {control['next_run_after']}")
        emit(f"██  control '{CONTROL_CALENDAR}': {round(control['elapsed_sec'] * 1000)} ms, {ctl}")
    emit(BAR)

    if missing.get("traceback"):
        log.info("[MISSING-CAL] traceback (for the error above):\n" + missing["traceback"])

    return {
        "missing_calendar": MISSING_CALENDAR,
        "verdict": verdict,
        "time_ms": round(missing["elapsed_sec"] * 1000),
        "error": missing["error"],
        "error_stage": missing["error_stage"],
        "next_run_after": missing["next_run_after"],
        "control_calendar": CONTROL_CALENDAR,
        "control_time_ms": round(control["elapsed_sec"] * 1000) if control else None,
        "control_next_run_after": control["next_run_after"] if control else None,
        "control_error": control["error"] if control else None,
    }


with DAG(
    dag_id=f"cal_missingcal_{TEST_ID}",
    schedule="@once",
    start_date=START_DATE,
    catchup=False,
    is_paused_upon_creation=False,
    max_active_runs=1,
    tags=["calendar-test", "scenario:missingcal", f"test:{TEST_ID}"],
    doc_md=f"Checks what CustomCalendarTimetables does with an unknown run_calendar `{MISSING_CALENDAR}`.",
    default_args={"retries": 0, "execution_timeout": timedelta(minutes=10)},
) as dag:
    PythonOperator(task_id="check_missing_calendar", python_callable=check_missing_calendar)
