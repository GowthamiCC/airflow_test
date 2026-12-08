"""
Airflow DAG file - 100 DAGs, each with a DIFFERENT run_calendar + exclude_calendar combination.

Each test DAG uses
    CustomCalendarTimetables(run_calendar=<run>, exclude_calendar=<exclude>)

DAG ids:
    cal_runexcl100_<TEST_ID>_001 ... _100    and    cal_runexcl100_<TEST_ID>_summary
All of them run once, immediately after deploy. Change TEST_ID to run again.
Needs calendar_load_test_common.py (latest version) in the same folder.

Two ways to give the combinations (pick with MODE):
  MODE = "pairs" -> write each pair yourself in COMBINATIONS (100 lines = 100 DAGs)
  MODE = "cross" -> list RUN_CALENDARS and EXCLUDE_CALENDARS; every run calendar is
                    combined with every exclude calendar (10 x 10 = 100 DAGs)

What to look at in the summary:
  * DB FETCH min/avg/p95/max
  * NO NEXT RUN (red) - calendar name missing in the DB, or no future dates
  * next_run_after per DAG - different combinations can give different next runs
"""
from calendar_load_test_common import build_scenario

TEST_ID = "v1"
MODE = "cross"                   # "pairs" or "cross"
NUM_DAGS = None                  # None = exactly the combinations; 100 = cut/repeat to 100 DAGs
HOLD_SECONDS = 150               # keeps the 100 DAGs overlapping while pods start
SUMMARY_MAX_WAIT_SECONDS = 2700  # summary waits up to 45 min

# ---- MODE = "pairs": one (run_calendar, exclude_calendar) per line; None = no exclude ----
COMBINATIONS = [
    ("prf_nyse_business_next_day", "nyse_holidays"),
    # ("run_calendar_002", "exclude_calendar_002"),
    # ... up to 100 lines
]

# ---- MODE = "cross": every run calendar x every exclude calendar ----
RUN_CALENDARS = [
    "prf_nyse_business_next_day",
    # "run_calendar_02", ... (10 names)
]
EXCLUDE_CALENDARS = [
    "nyse_holidays",
    # "exclude_calendar_02", ... (10 names)
]

# ---------------------------------------------------------------------------
def _clean(v):
    return v.strip() if isinstance(v, str) and v.strip() else None


if MODE == "pairs":
    pairs = [(_clean(r), _clean(e)) for r, e in COMBINATIONS if _clean(r)]
elif MODE == "cross":
    runs = [_clean(r) for r in RUN_CALENDARS if _clean(r)]
    excls = [_clean(e) for e in EXCLUDE_CALENDARS if _clean(e)] or [None]
    pairs = [(r, e) for r in runs for e in excls]
else:
    raise ValueError('MODE must be "pairs" or "cross"')

if not pairs:
    raise ValueError("No combinations - fill COMBINATIONS (pairs) or RUN_CALENDARS (cross)")
if NUM_DAGS is not None:
    pairs = [pairs[i % len(pairs)] for i in range(NUM_DAGS)]

combos = [{"run_calendar": r, **({"exclude_calendar": e} if e else {})} for r, e in pairs]

build_scenario(
    scenario="runexcl100",
    test_id=TEST_ID,
    combos=combos,
    hold_seconds=HOLD_SECONDS,
    target_globals=globals(),
    label="DB FETCH",
    max_wait_seconds=SUMMARY_MAX_WAIT_SECONDS,
)
