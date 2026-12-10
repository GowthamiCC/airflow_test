SELECT
    box_name,
    COUNT(*) AS total_jobs,
    SUM(CASE
        WHEN TRIM(run_calendar) IS NOT NULL
          OR TRIM(exclude_calendar) IS NOT NULL
        THEN 1 ELSE 0
    END) AS with_calendar,
    SUM(CASE
        WHEN TRIM(run_calendar) IS NULL
         AND TRIM(exclude_calendar) IS NULL
        THEN 1 ELSE 0
    END) AS without_calendar
FROM aedbadmin.ujo_jobst
WHERE TRIM(box_name) IS NOT NULL
GROUP BY box_name
HAVING
    SUM(CASE
        WHEN TRIM(run_calendar) IS NOT NULL
          OR TRIM(exclude_calendar) IS NOT NULL
        THEN 1 ELSE 0
    END) > 0
AND
    SUM(CASE
        WHEN TRIM(run_calendar) IS NULL
         AND TRIM(exclude_calendar) IS NULL
        THEN 1 ELSE 0
    END) > 0
ORDER BY total_jobs DESC;




SELECT
    box_name,
    job_name,
    job_type,
    date_conditions,
    run_calendar,
    exclude_calendar,
    days_of_week,
    start_times,
    start_mins,
    timezone,
    CASE
        WHEN TRIM(run_calendar) IS NOT NULL
         AND TRIM(exclude_calendar) IS NOT NULL
        THEN 'BOTH CALENDARS'
        WHEN TRIM(run_calendar) IS NOT NULL
        THEN 'RUN CALENDAR ONLY'
        WHEN TRIM(exclude_calendar) IS NOT NULL
        THEN 'EXCLUDE CALENDAR ONLY'
        WHEN date_conditions = 1
        THEN 'DATE/TIME WITHOUT CALENDAR'
        ELSE 'NO DATE CONDITIONS'
    END AS scheduling_type
FROM aedbadmin.ujo_jobst
WHERE box_name = 'YOUR_BOX_NAME'
ORDER BY job_name;
