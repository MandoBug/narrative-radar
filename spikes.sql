-- Compares each name to itself: how many people are talking now, and how many usually do.
CREATE OR REPLACE VIEW activity AS
WITH windows AS (
    SELECT
        name,
        date_bin('10 minutes', seen_at, 'epoch') AS window_start,
        count(DISTINCT author_did) AS people
    FROM mentions
    GROUP BY 1, 2
),
compared AS (
    SELECT
        *,
        avg(people) OVER day_before AS usual,
        count(*) OVER day_before AS windows_seen
    FROM windows
    WINDOW day_before AS (
        PARTITION BY name
        ORDER BY window_start
        RANGE BETWEEN '24 hours' PRECEDING AND '10 minutes' PRECEDING
    )
)
SELECT
    name,
    window_start,
    people,
    round(usual, 1) AS usual,
    round(people / usual, 1) AS times_usual,
    -- 3 times the usual, by enough people to matter, with an hour of history to compare to.
    people >= 3 * usual AND people >= 10 AND windows_seen >= 6 AS is_spike
FROM compared;

GRANT SELECT ON activity TO grafana;
