-- 020_a2a_rooms.sql: Cross-device A2A collaboration rooms with deterministic Lamport ordering,
-- single-writer sequence streams, anti-deadlock ask chains, and hard private-memory isolation.

CREATE TABLE IF NOT EXISTS a2a_rooms (
    room_id               TEXT PRIMARY KEY,
    owner_id              TEXT NOT NULL,
    title                 TEXT NOT NULL,
    topic                 TEXT NOT NULL DEFAULT '',
    task_context          TEXT NOT NULL DEFAULT '',
    allowed_memory_scopes TEXT NOT NULL DEFAULT '[]',
    status                TEXT NOT NULL DEFAULT 'open' CHECK (status IN ('open', 'closed')),
    default_ask_budget    INTEGER NOT NULL DEFAULT 4 CHECK (default_ask_budget BETWEEN 1 AND 16),
    stale_timeout_seconds INTEGER NOT NULL DEFAULT 300 CHECK (stale_timeout_seconds BETWEEN 30 AND 86400),
    created_by            TEXT NOT NULL DEFAULT '',
    created_at            TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at            TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    closed_at             TIMESTAMPTZ
);

CREATE INDEX IF NOT EXISTS idx_a2a_rooms_owner_status
    ON a2a_rooms (owner_id, status, updated_at DESC);

CREATE TABLE IF NOT EXISTS a2a_room_members (
    room_id       TEXT NOT NULL REFERENCES a2a_rooms(room_id) ON DELETE CASCADE,
    agent_id      TEXT NOT NULL,
    device_id     TEXT NOT NULL DEFAULT '',
    role          TEXT NOT NULL DEFAULT 'worker' CHECK (role IN ('super', 'worker', 'reviewer', 'observer')),
    capabilities  TEXT NOT NULL DEFAULT '[]',
    last_read_seq BIGINT NOT NULL DEFAULT 0 CHECK (last_read_seq >= 0),
    last_seen_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    joined_at     TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (room_id, agent_id)
);

CREATE INDEX IF NOT EXISTS idx_a2a_room_members_device
    ON a2a_room_members (device_id, room_id);

CREATE TABLE IF NOT EXISTS a2a_room_messages (
    seq           BIGSERIAL PRIMARY KEY,
    message_id    TEXT NOT NULL UNIQUE,
    room_id       TEXT NOT NULL REFERENCES a2a_rooms(room_id) ON DELETE CASCADE,
    sender_agent  TEXT NOT NULL,
    sender_node   TEXT NOT NULL,
    sender_seq    BIGINT NOT NULL CHECK (sender_seq > 0),
    lamport_clock BIGINT NOT NULL CHECK (lamport_clock > 0),
    kind          TEXT NOT NULL CHECK (kind IN ('post', 'ask', 'answer', 'status', 'watchdog')),
    body          TEXT NOT NULL,
    mentions      TEXT NOT NULL DEFAULT '[]',
    reply_to      TEXT NOT NULL DEFAULT '',
    ask_id        TEXT NOT NULL DEFAULT '',
    parent_ask_id TEXT NOT NULL DEFAULT '',
    ask_target    TEXT NOT NULL DEFAULT '',
    ask_chain     TEXT NOT NULL DEFAULT '[]',
    ask_budget    INTEGER NOT NULL DEFAULT 0 CHECK (ask_budget >= 0),
    ask_status    TEXT NOT NULL DEFAULT '' CHECK (ask_status IN ('', 'open', 'answered', 'timed_out', 'cancelled')),
    created_at    TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (room_id, sender_agent, sender_seq)
);

CREATE INDEX IF NOT EXISTS idx_a2a_room_messages_room_seq
    ON a2a_room_messages (room_id, seq ASC);

CREATE INDEX IF NOT EXISTS idx_a2a_room_messages_room_clock
    ON a2a_room_messages (room_id, lamport_clock ASC, sender_node ASC, seq ASC);

CREATE INDEX IF NOT EXISTS idx_a2a_room_messages_open_asks
    ON a2a_room_messages (room_id, ask_status, created_at ASC)
    WHERE ask_status = 'open';
