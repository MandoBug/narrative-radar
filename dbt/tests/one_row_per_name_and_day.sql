SELECT day, name
FROM {{ ref('daily_names') }}
GROUP BY day, name
HAVING count(*) > 1
