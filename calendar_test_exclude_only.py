"""
Airflow DAG file - Scenario 2: EXCLUDE CALENDAR ONLY (no run calendar).

Creates NUM_DAGS test DAGs, each with its own exclude_calendar, plus one summary DAG:
    cal_exclude_only_<TEST_ID>_001 ... _100   and   cal_exclude_only_<TEST_ID>_summary
They all run once, immediately after deploy. Change TEST_ID to run again.
Needs calendar_load_test_common.py in the same folder.

Note: if CustomCalendarTimetables requires a run_calendar, every DAG here will show
"DB FETCH FAILED" with the error - that itself is a test result.
"""
from calendar_load_test_common import build_scenario, make_combos

SCENARIO = "exclude_only"
TEST_ID = "v1"
NUM_DAGS = 100
HOLD_SECONDS = 120

# ---- FILL IN: up to 100 exclude calendar names (fewer is fine: the list repeats) ----
EXCLUDE_CALENDARS = [
    "nyse_holidays",
    # "exclude_calendar_002",
    # "exclude_calendar_003",
    # ...
]

build_scenario(
    scenario=SCENARIO,
    test_id=TEST_ID,
    combos=make_combos(NUM_DAGS, run_calendars=None, exclude_calendars=EXCLUDE_CALENDARS),
    hold_seconds=HOLD_SECONDS,
    target_globals=globals(),
)
