-- A day with no mentions at all means the pipeline was off, not that nobody posted.
{{ config(severity='warn') }}

SELECT day
FROM generate_series(
    (SELECT min(day) FROM {{ ref('daily_names') }}),
    (SELECT max(day) FROM {{ ref('daily_names') }}),
    '1 day'
) AS day
WHERE day::date NOT IN (SELECT day FROM {{ ref('daily_names') }})
