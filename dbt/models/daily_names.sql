-- One row per name for every finished day. Small enough to keep for years.
{{ config(materialized='incremental', unique_key=['day', 'name']) }}

WITH mentions AS (
    SELECT (seen_at AT TIME ZONE '{{ var("time_zone") }}')::date AS day, name, author_did
    FROM {{ source('radar', 'mentions') }}
),

spikes AS (
    SELECT (window_start AT TIME ZONE '{{ var("time_zone") }}')::date AS day, name, count(*) AS spikes
    FROM {{ source('radar', 'activity') }}
    WHERE is_spike
    GROUP BY 1, 2
)

SELECT
    day,
    name,
    count(*) AS posts,
    count(DISTINCT author_did) AS people,
    coalesce(max(spikes), 0) AS spikes
FROM mentions
LEFT JOIN spikes USING (day, name)
WHERE day < (now() AT TIME ZONE '{{ var("time_zone") }}')::date
{% if is_incremental() %}
  -- Only count the last 3 days again. People still delete posts from those.
  AND day > (SELECT max(day) - 3 FROM {{ this }})
{% endif %}
GROUP BY day, name
