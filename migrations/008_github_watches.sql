CREATE TABLE IF NOT EXISTS github_watches (
    repo TEXT PRIMARY KEY,
    enabled BOOLEAN NOT NULL,
    events TEXT NOT NULL,
    mode TEXT NOT NULL
);
