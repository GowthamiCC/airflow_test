"""
Airflow DAG file - 50 DAGs with the SAME exclude calendar ONLY (no run calendar, no time).

Every test DAG uses exactly:
    CustomCalendarTimetables(exclude_calendar=EXCLUDE_CALENDAR)

DAG ids:
    cal_sameexcl50_<TEST_ID>_001 ... _050    and    cal_sameexcl50_<TEST_ID>_summary
All of them run once, immediately after deploy. Change TEST_ID to run again.
Needs calendar_load_test_common.py (latest version) in the same folder.

What to look at in the summary:
  * DB FETCH min/avg/p95/max - does loading the exclude calendar slow down with 50 at once?
  * distinct next runs       - all 50 must show the SAME next run
  * errors                   - if your timetable REQUIRES a run_calendar, every DAG shows
                               "FAILED" with the error. That itself is the test result
                               ("exclude calendar alone is not supported").
"""
from calendar_load_test_common import build_scenario

TEST_ID = "v1"
NUM_DAGS = 50
HOLD_SECONDS = 120               # keeps the 50 DAGs overlapping while pods start
SUMMARY_MAX_WAIT_SECONDS = 1800  # summary waits up to 30 min for all 50 results

# ---- the ONE exclude calendar used by all 50 DAGs (no run calendar) ----
EXCLUDE_CALENDAR = "nyse_holidays"

settings = {"exclude_calendar": EXCLUDE_CALENDAR}

build_scenario(
    scenario="sameexcl50",
    test_id=TEST_ID,
    combos=[dict(settings) for _ in range(NUM_DAGS)],
    hold_seconds=HOLD_SECONDS,
    target_globals=globals(),
    label="DB FETCH",
    max_wait_seconds=SUMMARY_MAX_WAIT_SECONDS,
)
