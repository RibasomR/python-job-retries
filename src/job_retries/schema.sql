CREATE TABLE IF NOT EXISTS accounts (
    id uuid PRIMARY KEY,
    available integer NOT NULL CHECK (available >= 0)
);

CREATE TABLE IF NOT EXISTS jobs (
    id uuid PRIMARY KEY,
    account_id uuid NOT NULL REFERENCES accounts(id),
    request_key text NOT NULL CHECK (length(request_key) BETWEEN 1 AND 200),
    input text NOT NULL,
    cost integer NOT NULL CHECK (cost > 0),
    state text NOT NULL DEFAULT 'reserved'
        CHECK (state IN ('reserved', 'completed', 'failed')),
    result text,
    UNIQUE (account_id, request_key),
    CHECK ((state = 'completed') = (result IS NOT NULL))
);
