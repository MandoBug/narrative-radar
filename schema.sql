CREATE TABLE mentions (
    post_uri   text        NOT NULL,
    name       text        NOT NULL,
    author_did text        NOT NULL,
    text       text        NOT NULL,
    langs      text[]      NOT NULL,
    seen_at    timestamptz NOT NULL,

    -- One row per post and name, so reading a post twice cannot count it twice.
    PRIMARY KEY (post_uri, name)
);

-- The spike chart always asks for one name over a time range.
CREATE INDEX mentions_by_name_and_time ON mentions (name, seen_at);
