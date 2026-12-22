SELECT *
FROM {{ ref('daily_names') }}
WHERE people > posts
