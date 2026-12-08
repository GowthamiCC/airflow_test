"""
Airflow DAG file - 50 DAGs, each with its OWN run_calendar + exclude_calendar combination.

Each test DAG uses
    CustomCalendarTimetables(run_calendar=<run>, exclude_calendar=<exclude>)
with the pair from COMBINATIONS below (DAG 001 = 1st pair, DAG 002 = 2nd pair, ...).

DAG ids:
    cal_runexcl50_<TEST_ID>_001 ... _050    and    cal_runexcl50_<TEST_ID>_summary
All of them run once, immediately after deploy. Change TEST_ID to run again.
Needs calendar_load_test_common.py (latest version) in the same folder.

What to look at in the summary:
  * DB FETCH min/avg/p95/max per combination
  * next_run_after per DAG   - different combinations may give different next runs
  * NO NEXT RUN (red)        - your timetable does NOT raise an error for an unknown
                               calendar name; it just returns no next run. Any DAG listed
                               there has a calendar name that is missing / has no dates.
"""
from calendar_load_test_common import build_scenario

TEST_ID = "v1"
HOLD_SECONDS = 120               # keeps the 50 DAGs overlapping while pods start
SUMMARY_MAX_WAIT_SECONDS = 1800  # summary waits up to 30 min

# ---- FILL IN: one (run_calendar, exclude_calendar) pair per DAG - 50 lines = 50 DAGs ----
# Use None for exclude_calendar if a DAG should have a run calendar only.
COMBINATIONS = [
    ("prf_nyse_business_next_day", "nyse_holidays"),
    # ("run_calendar_02", "exclude_calendar_02"),
    # ("run_calendar_03", "exclude_calendar_03"),
    # ...
    # ("run_calendar_50", "exclude_calendar_50"),
]

# If you have fewer than 50 pairs, set this to 50 to repeat the list up to 50 DAGs.
# None = exactly one DAG per pair above.
NUM_DAGS = None

# ---------------------------------------------------------------------------
pairs = [(r.strip(), e.strip() if e else None) for r, e in COMBINATIONS if r and r.strip()]
if not pairs:
    raise ValueError("COMBINATIONS is empty - add (run_calendar, exclude_calendar) pairs")
if NUM_DAGS is not None:
    pairs = [pairs[i % len(pairs)] for i in range(NUM_DAGS)]

duplicates = len(pairs) - len(set(pairs))
if duplicates and NUM_DAGS is None:
    print(f"[calendar_test_run_exclude_50] note: {duplicates} duplicate pair(s) in COMBINATIONS")

combos = []
for run_cal, excl_cal in pairs:
    d = {"run_calendar": run_cal}
    if excl_cal:
        d["exclude_calendar"] = excl_cal
    combos.append(d)

build_scenario(
    scenario="runexcl50",
    test_id=TEST_ID,
    combos=combos,
    hold_seconds=HOLD_SECONDS,
    target_globals=globals(),
    label="DB FETCH",
    max_wait_seconds=SUMMARY_MAX_WAIT_SECONDS,
)
