-- How many people talked about each name, next to its own average for the week before.
SELECT
    day,
    name,
    people,
    round(avg(people) OVER week_before) AS usual,
    round(100 * (people / avg(people) OVER week_before - 1)) AS percent_change
FROM {{ ref('daily_names') }}
WINDOW week_before AS (
    PARTITION BY name ORDER BY day
    RANGE BETWEEN INTERVAL '7 days' PRECEDING AND INTERVAL '1 day' PRECEDING
)
