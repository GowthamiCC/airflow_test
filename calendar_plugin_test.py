"""
Airflow DAG file - FUNCTIONAL test of the custom_calendar_timetable plugin (Airflow 3.0).
Focus: how the plugin handles run_calendar and exclude_calendar.

How it works
  Every check calls your plugin exactly like a DAG schedule would:
      CustomCalendarTimetable(run_calendar=..., exclude_calendar=...).next_dagrun_info(...)
  and compares the answer with what it SHOULD be, worked out independently from the DB
  (SELECT * FROM CALENDAR.GET_RUN_DATES(run, exclude)).
  Each check is its own task (green/red in the grid). The "summary" task prints one
  PASS / FAIL / WARN table for everything.

  PASS = works as expected     FAIL = wrong result     WARN = works, but risky behaviour
  INFO = shows what the plugin does (no right/wrong)

DAG: calendar_plugin_test  (runs once after deploy; click Trigger to run again)
     open the "summary" task -> Logs for the results.

Fill in the section "FILL IN" below. Needs plugins/custom_calendar_timetable.py.
"""
from __future__ import annotations

from collections import Counter
from datetime import date, datetime, timedelta, timezone
import json
import logging
import time
import traceback

import pendulum
from airflow.sdk import DAG
from airflow.providers.standard.operators.python import PythonOperator

# ---- your calendar plugin: plugins/custom_calendar_timetable.py ----
import custom_calendar_timetable as calendar_plugin
from custom_calendar_timetable import CustomCalendarTimetable

# ================================ FILL IN ================================
# (run_calendar, exclude_calendar) pairs to test. Real names from your calendar DB.
RUN_EXCLUDE_PAIRS = [
    ("prf_nyse_business_next_day", "nyse_holidays"),
    # ("<run_calendar_2>", "<exclude_calendar_2>"),
]
UNKNOWN_CALENDAR = "calendar_that_does_not_exist_xyz"   # a name that is NOT in the DB
CHECK_DAYS_AHEAD = 365            # compare every scheduled run for this many days ahead
POSTGRES_CONN_ID = "calendar_db"  # same connection your plugin uses (its default)
DAG_NAME = "calendar_plugin_test"
# =========================================================================

log = logging.getLogger("airflow.task")
BAR = "█" * 100
GET_RUN_DATES_SQL = "SELECT * FROM CALENDAR.GET_RUN_DATES(%s::varchar, %s::varchar)"


# ------------------------------------------------------------------ helpers
def _use_task_safe_airflow_access():
    """Your plugin uses airflow.models.Variable/Connection (fine in the scheduler, blocked in a
    task in Airflow 3: 'Session must be set before!'). For this test process only, point the
    plugin at the task-safe airflow.sdk versions. The plugin file is not changed."""
    try:
        from airflow.sdk import Variable as SdkVariable
    except ImportError:
        return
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

    calendar_plugin.Variable = TaskSafeVariable
    try:
        from airflow.sdk import Connection as SdkConnection

        class TaskSafeConnection:
            @staticmethod
            def get_connection_from_secrets(conn_id):
                return SdkConnection.get(conn_id)

        calendar_plugin.Connection = TaskSafeConnection
    except ImportError:
        pass


def db_dates(run_calendar, exclude_calendar):
    """The truth: GET_RUN_DATES straight from the DB (no plugin, no cache)."""
    from airflow.providers.postgres.hooks.postgres import PostgresHook

    rows = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID).get_records(
        GET_RUN_DATES_SQL, parameters=(run_calendar, exclude_calendar))
    out = set()
    for row in rows or []:
        v = row[0]
        out.add(v.date() if isinstance(v, datetime) else v)
    return sorted(out)


def plugin_walk(tt, days_ahead):
    """Ask the plugin for its next run, again and again, like the scheduler does after each run."""
    from airflow.timetables.base import TimeRestriction

    now = datetime.now(timezone.utc)
    horizon = now + timedelta(days=days_ahead)
    runs, last = [], None
    for _ in range(5000):
        info = tt.next_dagrun_info(last_automated_data_interval=last,
                                   restriction=TimeRestriction(earliest=now, latest=None, catchup=False))
        if info is None or info.run_after > horizon:
            break
        runs.append(pendulum.instance(info.run_after))
        last = info.data_interval
    return now, runs


def expected_runs(tt, dates, now, days_ahead):
    """What the plugin SHOULD return: each DB date at each run_time, in the plugin's timezone,
    from now on (catchup off), up to the horizon."""
    tz = getattr(tt, "_tz", None) or pendulum.timezone(tt.timezone_name)
    run_times = getattr(tt, "_run_times", None) or ((0, 0),)
    now_tz = pendulum.instance(now).in_timezone(tz)
    horizon = now + timedelta(days=days_ahead)
    out = []
    for d in dates:
        for h, m in run_times:
            start = pendulum.datetime(d.year, d.month, d.day, hour=h, minute=m, tz=tz)
            if start >= now_tz and start <= horizon:
                out.append(start)
    return sorted(out)


def _iso(dt):
    return pendulum.instance(dt).in_timezone("UTC").isoformat()


def _short(seq, n=5):
    seq = list(seq)
    return ", ".join(str(x) for x in seq[:n]) + (f" ... (+{len(seq) - n})" if len(seq) > n else "")


class Results:
    """Collects PASS/FAIL/WARN/INFO lines for one task and prints them highlighted."""

    def __init__(self, task):
        self.task, self.items = task, []

    def add(self, status, scenario, detail):
        self.items.append({"task": self.task, "status": status, "scenario": scenario, "detail": detail})
        emit = log.error if status in ("FAIL", "WARN") else log.warning
        emit(f"██  {status:<4}  {scenario}")
        emit(f"██        {detail}")

    def finish(self, context):
        context["ti"].xcom_push(key="results", value=self.items)
        fails = [i for i in self.items if i["status"] == "FAIL"]
        log.warning(BAR)
        if fails:
            raise AssertionError(f"{len(fails)} check(s) FAILED: " + "; ".join(i["scenario"] for i in fails))
        return self.items


def _run_pairs():
    pairs = [(r.strip(), (e.strip() if e else None)) for r, e in RUN_EXCLUDE_PAIRS if r and r.strip()]
    if not pairs:
        raise ValueError("RUN_EXCLUDE_PAIRS is empty - add at least one (run_calendar, exclude_calendar)")
    return pairs


def _compare_schedule(res, label, tt, dates):
    """Next run + every run for CHECK_DAYS_AHEAD days: plugin vs DB."""
    now, got = plugin_walk(tt, CHECK_DAYS_AHEAD)
    exp = expected_runs(tt, dates, now, CHECK_DAYS_AHEAD)
    got_iso, exp_iso = [_iso(x) for x in got], [_iso(x) for x in exp]

    if not exp_iso:
        res.add("WARN", f"{label}: next run",
                f"the DB has NO dates in the next {CHECK_DAYS_AHEAD} days - plugin returned {got_iso[:1] or 'nothing'}")
        return got
    if got_iso[:1] == exp_iso[:1]:
        res.add("PASS", f"{label}: next run", f"{got[0]} (matches the DB)")
    else:
        res.add("FAIL", f"{label}: next run",
                f"plugin {got_iso[:1] or 'NONE'} but DB says {exp_iso[:1]}")
    if got_iso == exp_iso:
        res.add("PASS", f"{label}: every run for {CHECK_DAYS_AHEAD} days",
                f"{len(got_iso)} runs, identical to the DB ({got[0].date()} -> {got[-1].date()})")
    else:
        extra, missing = sorted(set(got_iso) - set(exp_iso)), sorted(set(exp_iso) - set(got_iso))
        res.add("FAIL", f"{label}: every run for {CHECK_DAYS_AHEAD} days",
                f"plugin {len(got_iso)} runs, DB {len(exp_iso)}. "
                f"Plugin extra: {_short(extra) or 'none'} | missing: {_short(missing) or 'none'}")
    log.info(f"[PLUGIN-TEST] {label} - first 15 runs (plugin | DB)\n" + "\n".join(
        f"  {i + 1:>3}  {(_iso(got[i]) if i < len(got) else '-'):<28} | {(_iso(exp[i]) if i < len(exp) else '-')}"
        for i in range(min(15, max(len(got), len(exp))))))
    return got


def _check_cache(res, label, tt, dates):
    """The Variable cache the plugin wrote must hold the same dates as the DB."""
    try:
        key = tt._metadata_key()
        raw = calendar_plugin.Variable.get(key, default_var=None)
    except Exception as exc:
        res.add("INFO", f"{label}: Variable cache", f"could not read it: {type(exc).__name__}: {exc}")
        return
    if raw is None:
        res.add("INFO", f"{label}: Variable cache", f"no Variable '{key}' (not cached yet)")
        return
    try:
        rec = json.loads(raw)
        cached = sorted(date.fromisoformat(x) for x in rec.get("dates", []))
        age_h = round((time.time() - float(rec.get("fetched_at", 0))) / 3600, 1)
    except Exception as exc:
        res.add("FAIL", f"{label}: Variable cache", f"'{key}' is not valid: {exc}")
        return
    if cached == dates:
        res.add("PASS", f"{label}: Variable cache matches the DB",
                f"'{key}': {len(cached)} dates, version {rec.get('version')}, written {age_h} h ago")
    else:
        res.add("WARN", f"{label}: Variable cache differs from the DB",
                f"'{key}' written {age_h} h ago: only in cache {_short(sorted(set(cached) - set(dates)))} | "
                f"only in DB {_short(sorted(set(dates) - set(cached)))}. The plugin uses the cache until it "
                f"expires (24 h), so recent calendar changes are not visible yet")


# ------------------------------------------------------------------ checks (one task each)
def check_run_calendar_only(**context):
    _use_task_safe_airflow_access()
    res = Results("1 run calendar only")
    log.warning(BAR)
    log.warning("██  CHECK 1 - RUN CALENDAR ONLY: CustomCalendarTimetable(run_calendar=X)")
    log.warning(BAR)
    for run_cal in sorted({r for r, _ in _run_pairs()}):
        label = f"run={run_cal}"
        try:
            dates = db_dates(run_cal, None)
            tt = CustomCalendarTimetable(run_calendar=run_cal)
            _compare_schedule(res, label, tt, dates)
            _check_cache(res, label, tt, dates)
        except Exception as exc:
            res.add("FAIL", label, f"{type(exc).__name__}: {exc}")
            log.info(traceback.format_exc())
    return res.finish(context)


def check_run_and_exclude(**context):
    _use_task_safe_airflow_access()
    res = Results("2 run + exclude")
    log.warning(BAR)
    log.warning("██  CHECK 2 - RUN + EXCLUDE: CustomCalendarTimetable(run_calendar=X, exclude_calendar=Y)")
    log.warning(BAR)
    for run_cal, excl in _run_pairs():
        if not excl:
            continue
        label = f"run={run_cal} exclude={excl}"
        try:
            pair_dates = db_dates(run_cal, excl)
            tt = CustomCalendarTimetable(run_calendar=run_cal, exclude_calendar=excl)
            got = _compare_schedule(res, label, tt, pair_dates)
            _check_cache(res, label, tt, pair_dates)

            # does the exclusion really exclude?  (needs the exclude calendar's own dates)
            run_only = db_dates(run_cal, None)
            try:
                excl_dates = db_dates(excl, None)
            except Exception:
                excl_dates = []
            today = date.today()
            window = today + timedelta(days=CHECK_DAYS_AHEAD)
            if not excl_dates:
                res.add("INFO", f"{label}: exclusion",
                        f"'{excl}' returns no dates when read as a calendar - cannot check the excluded days directly")
                continue
            on_excluded = sorted({g.date() for g in got} & set(excl_dates))
            if on_excluded:
                res.add("FAIL", f"{label}: never runs on an excluded day",
                        f"plugin schedules on excluded day(s): {_short(on_excluded)}")
            else:
                res.add("PASS", f"{label}: never runs on an excluded day",
                        f"0 of {len(got)} scheduled runs fall on a '{excl}' date")
            skipped = sorted(d for d in run_only if d in set(excl_dates) and today <= d <= window)
            if skipped:
                d = skipped[0]
                res.add("PASS", f"{label}: excluded day is skipped",
                        f"{d} is in '{run_cal}' AND in '{excl}' -> not scheduled "
                        f"({len(skipped)} such day(s) in the next {CHECK_DAYS_AHEAD} days: {_short(skipped, 4)})")
            else:
                res.add("INFO", f"{label}: excluded day is skipped",
                        f"no '{run_cal}' day is also a '{excl}' day in the next {CHECK_DAYS_AHEAD} days")
            want = sorted(d for d in run_only if d not in set(excl_dates) and today <= d <= window)
            have = sorted(d for d in pair_dates if today <= d <= window)
            if want == have:
                res.add("PASS", f"{label}: DB exclusion = run dates minus exclude dates",
                        f"{len(have)} dates in the next {CHECK_DAYS_AHEAD} days")
            else:
                res.add("FAIL", f"{label}: DB exclusion = run dates minus exclude dates",
                        f"GET_RUN_DATES(run, exclude) has extra {_short(sorted(set(have) - set(want)))} | "
                        f"missing {_short(sorted(set(want) - set(have)))}")
        except Exception as exc:
            res.add("FAIL", label, f"{type(exc).__name__}: {exc}")
            log.info(traceback.format_exc())
    return res.finish(context)


def check_unknown_run_calendar(**context):
    _use_task_safe_airflow_access()
    res = Results("3 unknown run calendar")
    log.warning(BAR)
    log.warning(f"██  CHECK 3 - UNKNOWN RUN CALENDAR: run_calendar='{UNKNOWN_CALENDAR}'")
    log.warning(BAR)
    tt = CustomCalendarTimetable(run_calendar=UNKNOWN_CALENDAR)
    from airflow.timetables.base import TimeRestriction

    restriction = TimeRestriction(earliest=datetime.now(timezone.utc), latest=None, catchup=False)
    try:
        info = tt.next_dagrun_info(last_automated_data_interval=None, restriction=restriction)
        res.add("FAIL", "unknown run calendar is reported",
                f"no error - plugin returned {info.run_after if info else 'None (DAG would silently never run)'}")
    except Exception as exc:
        ok = "no active data" in str(exc).lower()
        res.add("PASS" if ok else "INFO", "unknown run calendar is reported",
                f"{type(exc).__name__}: {str(exc)[:160]}")
    # second call in the same process -> 60-minute backoff
    try:
        info = tt.next_dagrun_info(last_automated_data_interval=None, restriction=restriction)
        if info is None:
            res.add("WARN", "second call within 60 min (backoff)",
                    "returns None WITHOUT an error - for the next hour this calendar fails silently in this process")
        else:
            res.add("FAIL", "second call within 60 min (backoff)", f"returned a run: {info.run_after}")
    except Exception as exc:
        res.add("PASS", "second call within 60 min (backoff)", f"still reported: {type(exc).__name__}")
    try:
        left = calendar_plugin.Variable.get(tt._metadata_key(), default_var=None)
        res.add("PASS" if left is None else "FAIL", "cache entry removed",
                "no cache Variable left for the unknown calendar" if left is None else f"cache still exists: {left[:80]}")
    except Exception as exc:
        res.add("INFO", "cache entry removed", f"could not check: {exc}")
    return res.finish(context)


def check_unknown_exclude_calendar(**context):
    _use_task_safe_airflow_access()
    res = Results("4 unknown exclude calendar")
    run_cal = _run_pairs()[0][0]
    log.warning(BAR)
    log.warning(f"██  CHECK 4 - UNKNOWN EXCLUDE CALENDAR: run='{run_cal}' exclude='{UNKNOWN_CALENDAR}'")
    log.warning(BAR)
    try:
        tt_bad = CustomCalendarTimetable(run_calendar=run_cal, exclude_calendar=UNKNOWN_CALENDAR)
        _, got_bad = plugin_walk(tt_bad, 60)
    except Exception as exc:
        res.add("PASS", "misspelled exclude calendar is reported", f"{type(exc).__name__}: {str(exc)[:160]}")
        return res.finish(context)
    _, got_run_only = plugin_walk(CustomCalendarTimetable(run_calendar=run_cal), 60)
    if not got_bad:
        res.add("WARN", "misspelled exclude calendar",
                "no error and NO runs - the DAG would silently never run")
    elif [_iso(x) for x in got_bad] == [_iso(x) for x in got_run_only]:
        res.add("WARN", "misspelled exclude calendar is silently ignored",
                "no error; schedule is identical to run-calendar-only -> a typo in the holiday calendar means "
                "DAGs run on holidays")
    else:
        res.add("INFO", "misspelled exclude calendar",
                f"no error; schedule differs from run-only: {_short([x.date() for x in got_bad], 4)}")
    return res.finish(context)


def check_same_calendar_twice(**context):
    _use_task_safe_airflow_access()
    res = Results("5 same calendar as run and exclude")
    run_cal = _run_pairs()[0][0]
    log.warning(BAR)
    log.warning(f"██  CHECK 5 - SAME CALENDAR AS RUN AND EXCLUDE: '{run_cal}'")
    log.warning(BAR)
    try:
        _, got = plugin_walk(CustomCalendarTimetable(run_calendar=run_cal, exclude_calendar=run_cal), 60)
        if got:
            res.add("INFO", "run = exclude", f"still schedules: {_short([x.date() for x in got], 4)}")
        else:
            res.add("WARN", "run = exclude", "no error and no runs - the DAG would silently never run")
    except Exception as exc:
        res.add("PASS", "run = exclude is reported", f"{type(exc).__name__}: {str(exc)[:160]}")
    return res.finish(context)


def check_input_edge_cases(**context):
    _use_task_safe_airflow_access()
    res = Results("6 input edge cases")
    run_cal, excl = _run_pairs()[0]
    log.warning(BAR)
    log.warning("██  CHECK 6 - INPUT EDGE CASES")
    log.warning(BAR)
    for bad, name in (("", "empty run_calendar ''"), (None, "missing run_calendar (None)")):
        try:
            CustomCalendarTimetable(run_calendar=bad)
            res.add("FAIL", f"{name} is rejected", "accepted without an error")
        except (ValueError, TypeError) as exc:
            res.add("PASS", f"{name} is rejected", f"{type(exc).__name__}: {exc}")

    for variant, name in ((f"  {run_cal}  ", "spaces around the name"), (run_cal.upper(), "UPPER-CASE name")):
        try:
            _, got = plugin_walk(CustomCalendarTimetable(run_calendar=variant), 30)
            res.add("INFO", f"run_calendar with {name}",
                    f"accepted, {len(got)} runs in 30 days" + ("" if got else " (no runs)"))
        except Exception as exc:
            res.add("INFO", f"run_calendar with {name}", f"not matched: {type(exc).__name__}: {str(exc)[:120]}")

    # exclude_calendar "" vs None share one cache key in the plugin - do they mean the same in the DB?
    try:
        k_none = CustomCalendarTimetable(run_calendar=run_cal, exclude_calendar=None)._metadata_key()
        k_empty = CustomCalendarTimetable(run_calendar=run_cal, exclude_calendar="")._metadata_key()
        d_none, d_empty = db_dates(run_cal, None), db_dates(run_cal, "")
        if k_none == k_empty and d_none != d_empty:
            res.add("FAIL", "exclude_calendar '' vs None",
                    f"same cache key '{k_none}' but the DB returns different dates ({len(d_none)} vs {len(d_empty)})"
                    " -> one can be served the other's dates")
        elif k_none == k_empty:
            res.add("PASS", "exclude_calendar '' vs None", f"same cache key and same DB result ({len(d_none)} dates)")
        else:
            res.add("INFO", "exclude_calendar '' vs None", "different cache keys")
    except Exception as exc:
        res.add("INFO", "exclude_calendar '' vs None", f"{type(exc).__name__}: {str(exc)[:120]}")

    # cache-key collision: names containing '_' can map to the same Variable
    if excl:
        a = CustomCalendarTimetable(run_calendar=run_cal, exclude_calendar=excl)._metadata_key()
        b = CustomCalendarTimetable(run_calendar=f"{run_cal}_{excl}")._metadata_key()
        res.add("WARN" if a == b else "PASS", "cache key is unique per combination",
                f"run='{run_cal}' + exclude='{excl}' would share its cache '{a}' with a run-only calendar "
                f"named '{run_cal}_{excl}' if one existed (names are joined with '_')" if a == b
                else "different combinations use different cache keys")
    return res.finish(context)


def check_serialize_roundtrip(**context):
    _use_task_safe_airflow_access()
    res = Results("7 scheduler rebuild")
    log.warning(BAR)
    log.warning("██  CHECK 7 - SCHEDULER REBUILD: serialize() -> deserialize()")
    log.warning(BAR)
    for run_cal, excl in _run_pairs():
        tt = CustomCalendarTimetable(run_calendar=run_cal, exclude_calendar=excl)
        data = tt.serialize()
        tt2 = CustomCalendarTimetable.deserialize(data)
        same = (tt2.run_calendar, tt2.exclude_calendar) == (run_cal, excl)
        res.add("PASS" if same else "FAIL", f"run={run_cal} exclude={excl}: calendars survive rebuild",
                f"serialized as {json.dumps(data)}")
        try:
            _, a = plugin_walk(tt, 30)
            _, b = plugin_walk(tt2, 30)
            res.add("PASS" if [_iso(x) for x in a] == [_iso(x) for x in b] else "FAIL",
                    f"run={run_cal} exclude={excl}: same schedule after rebuild",
                    f"UI shows: {tt2.summary}")
        except Exception as exc:
            res.add("FAIL", f"run={run_cal} exclude={excl}: same schedule after rebuild", f"{type(exc).__name__}: {exc}")
    return res.finish(context)


# ------------------------------------------------------------------ summary
CHECKS = [
    ("check_1_run_calendar_only", check_run_calendar_only),
    ("check_2_run_and_exclude", check_run_and_exclude),
    ("check_3_unknown_run_calendar", check_unknown_run_calendar),
    ("check_4_unknown_exclude_calendar", check_unknown_exclude_calendar),
    ("check_5_same_calendar_twice", check_same_calendar_twice),
    ("check_6_input_edge_cases", check_input_edge_cases),
    ("check_7_scheduler_rebuild", check_serialize_roundtrip),
]


def summarize(**context):
    ti = context["ti"]
    items = []
    for task_id, _ in CHECKS:
        got = ti.xcom_pull(task_ids=task_id, key="results")
        if got:
            items.extend(got)
        else:
            items.append({"task": task_id, "status": "FAIL", "scenario": f"{task_id} did not report",
                          "detail": "the task crashed before reporting - open its log"})
    count = Counter(i["status"] for i in items)
    emit = log.error if (count.get("FAIL") or count.get("WARN")) else log.warning

    def banner():
        emit(BAR)
        emit("██  >>> CALENDAR PLUGIN TEST - run_calendar / exclude_calendar <<<")
        emit(BAR)
        emit(f"██  PASS {count.get('PASS', 0)}    FAIL {count.get('FAIL', 0)}    "
             f"WARN {count.get('WARN', 0)}    INFO {count.get('INFO', 0)}")
        emit(f"██  pairs tested: " + ", ".join(f"{r} / {e or '-'}" for r, e in _run_pairs()))
        emit(BAR)

    banner()
    w = max(len(i["scenario"]) for i in items)
    lines = [f"  {'STATUS':<6}  {'CHECK':<34} {'SCENARIO':<{w}}  DETAIL", "  " + "-" * (50 + w)]
    for i in items:
        lines.append(f"  {i['status']:<6}  {i['task']:<34} {i['scenario']:<{w}}  {i['detail']}")
    log.info("[PLUGIN-TEST] all results\n" + "\n".join(lines))
    for i in items:
        if i["status"] in ("FAIL", "WARN"):
            log.error(f"██  {i['status']:<4}  {i['scenario']}  ->  {i['detail']}")
    banner()
    return dict(count)


with DAG(
    dag_id=DAG_NAME,
    schedule="@once",                 # runs once after deploy; click Trigger to run again
    start_date=datetime(2026, 12, 1, tzinfo=timezone.utc),
    catchup=False,
    is_paused_upon_creation=False,
    max_active_runs=1,
    tags=["calendar-test", "plugin-test"],
    doc_md="Functional test of the custom_calendar_timetable plugin (run_calendar / exclude_calendar). "
           "Open the `summary` task log for PASS / FAIL / WARN.",
    default_args={"retries": 0, "execution_timeout": timedelta(minutes=20)},
) as dag:
    check_tasks = [PythonOperator(task_id=task_id, python_callable=fn) for task_id, fn in CHECKS]
    summary = PythonOperator(task_id="summary", python_callable=summarize, trigger_rule="all_done")
    check_tasks >> summary
