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
  tz_dst              daylight saving 2027 in New York, Toronto, London and Sydney: run stays at RUN_TIME local
  tz_autosys_names    every AutoSys timezone name from the JIL: accepted as-is? its IANA name accepted? EST check
  tz_cron_and_multi   cron mode and several run times a day (06:00,18:00) follow timezone_name
  tz_default_invalid  timezone_name=None uses Airflow's default timezone; an invalid name fails at DAG load
  tz_coverage         ONE LINE PER AUTOSYS TIMEZONE (Confluence table, with job counts): COVERED / NOT COVERED /
                      REVIEW, plus a by-zone total and the % of jobs covered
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
# every zone used by the AutoSys jobs (after conversion) + the extremes around UTC
TIMEZONES = ["UTC", "Europe/London", "America/New_York", "America/Toronto", "Asia/Hong_Kong", "Asia/Tokyo",
             "Asia/Seoul", "Australia/Sydney", "Asia/Kolkata",
             "America/Los_Angeles", "Pacific/Pago_Pago", "Etc/GMT+12", "Pacific/Kiritimati"]
# AutoSys timezone names found in the current JIL (Confluence "Time Zone" page) -> IANA name for Airflow.
# None = needs a human decision (REVIEW).
AUTOSYS_TIMEZONES = {    # AutoSys name: (jobs, IANA name)
    "London": (1778, "Europe/London"), "Europe/London": (7, "Europe/London"), "GB-Eire": (4, "Europe/London"),
    "GMT0BST": (2, "Europe/London"),
    "GMT": (138, "UTC"), "UTC": (7, "UTC"), "UCT": (1, "UTC"),
    "HongKong": (75, "Asia/Hong_Kong"), "Hongkong": (23, "Asia/Hong_Kong"), "Asia/Hong_Kong": (10, "Asia/Hong_Kong"),
    "HKST-8": (4, "Asia/Hong_Kong"),
    "US/Eastern": (64, "America/New_York"), "Newyork": (18, "America/New_York"), "Boston": (5, "America/New_York"),
    "America/New_York": (4, "America/New_York"), "NewYork": (1, "America/New_York"),
    "EasternTime": (1, "America/New_York"),
    "Toronto": (4, "America/Toronto"),
    "Tokyo": (67, "Asia/Tokyo"), "Japan": (19, "Asia/Tokyo"), "Asia/Tokyo": (6, "Asia/Tokyo"),
    "Sydney-Z": (6, "Australia/Sydney"), "Seoul": (4, "Asia/Seoul"), "India": (1, "Asia/Kolkata"),
    "EST": (19, None),      # IANA 'EST' = fixed UTC-5, no daylight saving; AutoSys: not in ujo_timezones
    "^": (319, None),       # not a timezone
}
DEFAULT_TZ_JOBS = 81229     # jobs with no timezone in JIL (AutoSys scheduler default timezone)
CONN_ID = "calendar_db"
CALENDAR_SCHEMA = "calendar"
WORKAROUND_ZIP_BUG = True     # True: inside the TEST pods only, fix the plugin's zip(..., False) bug (31 Dec 2026)
                              # so timetables can be created. The plugin file is NOT changed.
# ==========================================================

DAG_ID = "calendar_timezone_test"
START_DATE = datetime(2026, 12, 1, tzinfo=timezone.utc)
log = logging.getLogger("airflow.task")
BAR = "█" * 100
TASKS = ["tz_function_today", "tz_next_run", "tz_dst", "tz_autosys_names", "tz_cron_and_multi",
         "tz_default_invalid", "tz_coverage"]
# daylight saving changes in 2027: (zone, label, a few days before the change)
DST_CHANGES = [
    ("America/New_York", "NY spring forward 14 Mar", date(2027, 3, 10)),
    ("America/New_York", "NY fall back 7 Nov", date(2027, 11, 3)),
    ("America/Toronto", "Toronto spring forward 14 Mar", date(2027, 3, 10)),
    ("Europe/London", "London spring forward 28 Mar", date(2027, 3, 24)),
    ("Europe/London", "London fall back 31 Oct", date(2027, 10, 27)),
    ("Australia/Sydney", "Sydney fall back 4 Apr", date(2027, 3, 31)),
    ("Australia/Sydney", "Sydney spring forward 3 Oct", date(2027, 9, 29)),
]


# ------------------------------------------------------------------ helpers
import builtins as _builtins


def _zip_without_bools(*iterables, strict=False):
    return _builtins.zip(*[i for i in iterables if not isinstance(i, bool)], strict=strict)


from contextlib import contextmanager as _contextmanager


@_contextmanager
def _task_session(scoped=True):
    """Airflow 3 blocks direct metadata-DB sessions inside tasks ('Session must be set before!'). The plugin's
    Variable calls are already routed through the task-safe API above, so they do not need the session."""
    yield None


def _prepare():
    """For THIS task process only: task-safe Variable writes (Airflow 3 blocks session writes in tasks)."""
    calendar_plugin.create_session = _task_session
    if WORKAROUND_ZIP_BUG:
        calendar_plugin.zip = _zip_without_bools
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

    # The plugin reads the global TTL Variable with create_session + MetastoreBackend. Inside a task that session
    # is blocked, so the read fails ('NoneType' object has no attribute 'scalar') and every ask returns no run.
    # Read it through the task-safe Variable API instead (test pods only; the scheduler is not affected).
    def _read_variable(key):
        return SdkVariable.get(key, default=None)

    CustomCalendarTimetable._read_metadata_variable = staticmethod(_read_variable)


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


_RUN_TIME_UNSET_SENTINEL = object()


def _tt(tz_name, **kw):
    _prepare()
    run_time = kw.pop("run_time", RUN_TIME)
    if run_time is not _RUN_TIME_UNSET_SENTINEL:
        kw["run_time"] = run_time
    return CustomCalendarTimetable(run_calendar=TZ_CALENDAR, timezone_name=tz_name,
                                   calendar_schema=CALENDAR_SCHEMA, **kw)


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
        context["ti"].xcom_push(key=f"zone_{tz}", value=mark + (" (date behind UTC)" if lag else ""))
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
    steps, bad, dst_seen = [], [], {}
    hh, mm = int(RUN_TIME[:2]), int(RUN_TIME[3:5])
    for tz, label, start in DST_CHANGES:
        tt = _tt(tz)
        _reset(tt)
        earliest = pendulum.datetime(start.year, start.month, start.day, tz=tz)
        last, runs = None, []
        for _ in range(6):
            got = _ask(tt, earliest=earliest, last=last)
            if got is None:
                break
            runs.append(got)
            last = got
        local = [pendulum.instance(r).in_timezone(tz) for r in runs]
        offsets = sorted({r.utcoffset().total_seconds() / 3600 for r in local})
        same_time = bool(runs) and all((r.hour, r.minute) == (hh, mm) for r in local)
        crossed = len(offsets) == 2
        if not same_time:
            bad.append(label)
        dst_seen.setdefault(tz, []).append("OK" if same_time and crossed else ("FAIL" if not same_time else "NOT CROSSED"))
        steps.append((label, ", ".join(f"{r:%m-%d %H:%M}(UTC{r.utcoffset().total_seconds() / 3600:+g})" for r in local)
                      or "no runs (calendar has no dates there?)"))
        steps.append(("", f"all at {RUN_TIME} local: {same_time}; offsets {offsets}"
                          f"{'' if crossed else '  (change not crossed: calendar dates too sparse)'}"))
    context["ti"].xcom_push(key="dst_zones", value=dst_seen)
    _report(context, "dst", "FAIL" if bad else "PASS",
            f"every run stays at {RUN_TIME} local time across each daylight-saving change (NY, Toronto, London, "
            f"Sydney - southern hemisphere, opposite months)",
            steps, f"run time moved for: {', '.join(bad)}" if bad else "daylight saving handled in all zones")


def tz_autosys_names(**context):
    _prepare()
    steps, raw_rejected, raw_alias, map_bad, review = [], [], [], [], []
    for name, (_jobs, iana) in AUTOSYS_TIMEZONES.items():
        try:
            CustomCalendarTimetable(run_calendar=TZ_CALENDAR, timezone_name=name, calendar_schema=CALENDAR_SCHEMA)
            raw = "accepted"
            if name != iana and iana is not None:
                raw_alias.append(name)
        except Exception as exc:
            raw = f"REJECTED ({type(exc).__name__})"
            raw_rejected.append(name)
        if iana is None:
            mapped = "REVIEW (no safe mapping)"
            review.append(name)
        else:
            try:
                CustomCalendarTimetable(run_calendar=TZ_CALENDAR, timezone_name=iana, calendar_schema=CALENDAR_SCHEMA)
                mapped = f"-> {iana} accepted"
            except Exception as exc:
                mapped = f"-> {iana} REJECTED ({type(exc).__name__})"
                map_bad.append(name)
        steps.append((repr(name), f"as-is {raw:<30} {mapped}"))
    july = pendulum.datetime(2027, 7, 1, 12, tz="UTC")
    est, ny = july.in_timezone("EST").utcoffset(), july.in_timezone("America/New_York").utcoffset()
    steps.append(("EST vs New York (July)", f"EST UTC{est.total_seconds() / 3600:+g}, America/New_York "
                                           f"UTC{ny.total_seconds() / 3600:+g}  -> EST runs 1 h off in summer"))
    status = "FAIL" if map_bad else ("RISK" if review else "PASS")
    _report(context, "autosys_names", status,
            "every AutoSys name has an IANA name the plugin accepts; raw AutoSys names are NOT used in DAGs",
            steps,
            f"{len(raw_rejected)} raw names rejected by the plugin (must be converted): {', '.join(raw_rejected)}. "
            f"Accepted but deprecated aliases (convert anyway): {', '.join(raw_alias) or '-'}. "
            f"REVIEW: {', '.join(review) or '-'}"
            + (f". Mapping broken for: {', '.join(map_bad)}" if map_bad else ""))


def tz_cron_and_multi(**context):
    steps, bad = [], []
    hh, mm = int(RUN_TIME[:2]), int(RUN_TIME[3:5])
    for tz in ("America/New_York", "Asia/Tokyo", "Australia/Sydney"):
        a = _tt(tz)
        _reset(a)
        b = _tt(tz, run_time=_RUN_TIME_UNSET_SENTINEL, cron=f"{mm} {hh} * * *")
        _reset(b)
        ra, rb = _ask(a), _ask(b)
        same = ra == rb and ra is not None
        if not same:
            bad.append(f"cron {tz}")
        steps.append((f"{tz} run_time vs cron", f"{_loc(ra, tz)} | {_loc(rb, tz)}  {'same' if same else 'DIFFERENT'}"))
    tz = "Asia/Tokyo"
    m = _tt(tz, run_time="06:00,18:00")
    _reset(m)
    runs, last = [], None
    for _ in range(4):
        got = _ask(m, last=last)
        if got is None:
            break
        runs.append(got)
        last = got
    times = [pendulum.instance(r).in_timezone(tz) for r in runs]
    ok = len(times) >= 2 and all((t.hour, t.minute) in ((6, 0), (18, 0)) for t in times)
    if not ok:
        bad.append("multi run_time")
    steps.append((f"{tz} run_time 06:00,18:00", ", ".join(f"{t:%m-%d %H:%M}" for t in times) or "no runs"))
    _report(context, "cron_and_multi", "FAIL" if bad else "PASS",
            "cron mode gives the same run as run_time in each zone; several run times a day stay in local time",
            steps, f"different: {', '.join(bad)}" if bad else "cron and multiple run times follow timezone_name")


def _loc(dt, tz):
    return pendulum.instance(dt).in_timezone(tz).strftime("%Y-%m-%d %H:%M") if dt is not None else None


def tz_default_invalid(**context):
    from airflow import settings as airflow_settings
    steps = []
    default = _tt(None)
    steps.append(("timezone_name=None", f"plugin uses {default.timezone_name} "
                                        f"(Airflow default_timezone {getattr(airflow_settings.TIMEZONE, 'name', airflow_settings.TIMEZONE)})"))
    invalid_ok = True
    _prepare()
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


def tz_coverage(**context):
    """One line per AutoSys timezone name (the Confluence table): is it covered by this test?"""
    ti = context["ti"]
    _prepare()
    dst = ti.xcom_pull(task_ids="tz_dst", key="dst_zones") or {}
    default_res = ti.xcom_pull(task_ids="tz_default_invalid", key="result") or {}

    def accepted(name):
        try:
            CustomCalendarTimetable(run_calendar=TZ_CALENDAR, timezone_name=name, calendar_schema=CALENDAR_SCHEMA)
            return True
        except Exception:
            return False

    def zone_check(iana):
        nr = ti.xcom_pull(task_ids="tz_next_run", key=f"zone_{iana}") if iana in TIMEZONES else None
        has_dst = pendulum.datetime(2027, 1, 15, tz=iana).utcoffset() != pendulum.datetime(2027, 7, 15, tz=iana).utcoffset()
        d = ("no DST" if not has_dst else ", ".join(sorted(set(dst[iana]))) if iana in dst else "DST NOT TESTED")
        return nr, d, has_dst

    steps = [("AutoSys name (jobs)", f"{'as-is':<9} {'Airflow timezone_name':<19} {'next run':<10} {'DST':<13} COVERED?")]
    covered_jobs, total_jobs, not_cov, review = 0, DEFAULT_TZ_JOBS, [], []
    d_status = default_res.get("status", "NO RESULT")
    steps.append((f"<Scheduler Default> ({DEFAULT_TZ_JOBS})",
                  f"{'-':<9} {'None -> default':<19} {'-':<10} {'-':<13} "
                  f"{'COVERED' if d_status == 'PASS' else 'NOT COVERED'} - default = {default_res.get('detail', '?')}; "
                  f"must equal the AutoSys server timezone"))
    if d_status == "PASS":
        covered_jobs += DEFAULT_TZ_JOBS
    by_zone = {}
    for name, (jobs, iana) in sorted(AUTOSYS_TIMEZONES.items(), key=lambda kv: -kv[1][0]):
        total_jobs += jobs
        raw = "ok" if accepted(name) else "REJECTED"
        if iana is None:
            verdict = "REVIEW - no safe mapping"
            review.append(f"{name} ({jobs})")
            steps.append((f"{name} ({jobs})", f"{raw:<9} {'?':<19} {'-':<10} {'-':<13} {verdict}"))
            continue
        nr, d, has_dst = zone_check(iana)
        ok = accepted(iana) and nr is not None and nr.startswith("OK") and (not has_dst or d == "OK")
        verdict = "COVERED" if ok else "NOT COVERED"
        if ok:
            covered_jobs += jobs
        else:
            not_cov.append(f"{name} ({jobs})")
        by_zone.setdefault(iana, [0, [], verdict])
        by_zone[iana][0] += jobs
        by_zone[iana][1].append(f"{name}({jobs})")
        steps.append((f"{name} ({jobs})", f"{raw:<9} {iana:<19} {(nr or 'not run'):<10} {d:<13} {verdict}"
                                          f"{'  (convert the name)' if raw != 'ok' or name != iana else ''}"))
    steps.append(("", ""))
    steps.append(("BY ZONE", "jobs  AutoSys names"))
    for iana, (jobs, names, verdict) in sorted(by_zone.items(), key=lambda kv: -kv[1][0]):
        steps.append((iana, f"{jobs:<5} {verdict:<12} {', '.join(names)}"))
    pct = 100.0 * covered_jobs / total_jobs if total_jobs else 0
    status = "FAIL" if not_cov else ("RISK" if review else "PASS")
    _report(context, "coverage", status,
            "every AutoSys timezone (Confluence table) maps to an IANA name that passed next-run and DST checks",
            steps,
            f"{covered_jobs} of {total_jobs} jobs covered ({pct:.2f}%). "
            f"NOT COVERED: {', '.join(not_cov) or '-'}. REVIEW: {', '.join(review) or '-'}")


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
