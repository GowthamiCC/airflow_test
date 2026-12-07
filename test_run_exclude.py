"""
Airflow DAG file - Scenario 3: RUN CALENDAR + EXCLUDE CALENDAR.

Creates NUM_DAGS test DAGs, each with its own (run_calendar, exclude_calendar) pair,
plus one summary DAG:
    cal_run_and_exclude_<TEST_ID>_001 ... _100   and   cal_run_and_exclude_<TEST_ID>_summary
They all run once, immediately after deploy. Change TEST_ID to run again.
Needs calendar_load_test_common.py in the same folder.
"""
from calendar_load_test_common import build_scenario, make_combos

SCENARIO = "run_and_exclude"
TEST_ID = "v1"
NUM_DAGS = 100
HOLD_SECONDS = 120

# ---- FILL IN: the two lists are paired by position (DAG 1 = 1st run + 1st exclude, ...) ----
# Up to 100 each; shorter lists repeat.
RUN_CALENDARS = [
    "prf_nyse_business_next_day",
    # "run_calendar_002",
    # ...
]
EXCLUDE_CALENDARS = [
    "nyse_holidays",
    # "exclude_calendar_002",
    # ...
]

build_scenario(
    scenario=SCENARIO,
    test_id=TEST_ID,
    combos=make_combos(NUM_DAGS, run_calendars=RUN_CALENDARS, exclude_calendars=EXCLUDE_CALENDARS),
    hold_seconds=HOLD_SECONDS,
    target_globals=globals(),
)
