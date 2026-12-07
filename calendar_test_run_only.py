"""
Airflow DAG file - Scenario 1: RUN CALENDAR ONLY (no exclude calendar).

Creates NUM_DAGS test DAGs, each with its own run_calendar, plus one summary DAG:
    cal_run_only_<TEST_ID>_001 ... _100   and   cal_run_only_<TEST_ID>_summary
They all run once, immediately after deploy. Change TEST_ID to run again.
Needs calendar_load_test_common.py in the same folder.
"""
from calendar_load_test_common import build_scenario, make_combos

SCENARIO = "run_only"
TEST_ID = "v1"
NUM_DAGS = 100
HOLD_SECONDS = 120      # keeps the DAGs running at the same time (100 pods start over a few minutes)

# ---- FILL IN: up to 100 run calendar names (fewer is fine: the list repeats) ----
RUN_CALENDARS = [
    "prf_nyse_business_next_day",
    # "run_calendar_002",
    # "run_calendar_003",
    # ...
]

build_scenario(
    scenario=SCENARIO,
    test_id=TEST_ID,
    combos=make_combos(NUM_DAGS, run_calendars=RUN_CALENDARS, exclude_calendars=None),
    hold_seconds=HOLD_SECONDS,
    target_globals=globals(),
)
