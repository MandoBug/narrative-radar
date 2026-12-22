-- Finds the same text posted by several accounts close together.
-- This does not prove they are working together. A shared news headline looks the same.
CREATE OR REPLACE FUNCTION copied_posts(from_time timestamptz, to_time timestamptz)
RETURNS TABLE (
    names     text,
    accounts  bigint,
    posts     bigint,
    minutes   numeric,
    last_seen timestamptz,
    example   text
)
LANGUAGE sql STABLE AS $$

WITH cleaned AS (
    SELECT
        post_uri, name, author_did, text, seen_at,
        -- Links, @names, punctuation and capitals do not make a post different.
        trim(regexp_replace(
            regexp_replace(lower(text), 'https?://\S+|\S+\.\w+/\S*|@\S+', ' ', 'g'),
            '[^[:alnum:]]+', ' ', 'g'
        )) AS words
    FROM mentions
    WHERE seen_at BETWEEN from_time AND to_time
),
timed AS (
    SELECT
        *,
        seen_at - lag(seen_at) OVER (PARTITION BY words ORDER BY seen_at) AS since_last_copy
    FROM cleaned
    -- Short posts like "I love Disney" match by accident.
    WHERE length(words) >= 40
),
grouped AS (
    -- A quiet gap of more than 10 minutes starts a new group.
    SELECT
        *,
        count(*) FILTER (WHERE since_last_copy > '10 minutes')
            OVER (PARTITION BY words ORDER BY seen_at) AS group_number
    FROM timed
)
SELECT
    string_agg(DISTINCT name, ', '),
    count(DISTINCT author_did),
    count(DISTINCT post_uri),
    round(extract(epoch FROM max(seen_at) - min(seen_at)) / 60, 1),
    max(seen_at),
    (array_agg(text ORDER BY seen_at))[1]
FROM grouped
GROUP BY words, group_number
HAVING count(DISTINCT author_did) >= 3

$$;
