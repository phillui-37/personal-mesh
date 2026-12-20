CREATE TABLE IF NOT EXISTS capability_privileges (
    account              TEXT NOT NULL,
    action               TEXT NOT NULL,
    domain               TEXT NOT NULL DEFAULT 'ops' CHECK (domain IN ('ops', 'personal')),
    level                TEXT NOT NULL DEFAULT 'L0' CHECK (level IN ('L0', 'L1', 'L2', 'L3')),
    policy_revision      BIGINT NOT NULL DEFAULT 0 CHECK (policy_revision >= 0),
    breaker_tripped      BOOLEAN NOT NULL DEFAULT FALSE,
    consecutive_failures BIGINT NOT NULL DEFAULT 0 CHECK (consecutive_failures >= 0),
    last_error           TEXT NOT NULL DEFAULT '' CHECK (last_error IN ('', 'failure', 'unknown', 'owner_undo')),
    updated_at           TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_by           TEXT NOT NULL DEFAULT 'system' CHECK (updated_by IN ('system', 'owner', 'breaker')),
    PRIMARY KEY (account, action),
    CHECK (NOT breaker_tripped OR level = 'L2'),
    CHECK (policy_revision > 0 OR level = 'L0')
);

CREATE TABLE IF NOT EXISTS capability_telemetry (
    account          TEXT NOT NULL,
    action           TEXT NOT NULL,
    poll_count       BIGINT NOT NULL DEFAULT 0 CHECK (poll_count >= 0),
    owner_actions    BIGINT NOT NULL DEFAULT 0 CHECK (owner_actions >= 0),
    approvals        BIGINT NOT NULL DEFAULT 0 CHECK (approvals >= 0),
    rejections       BIGINT NOT NULL DEFAULT 0 CHECK (rejections >= 0),
    failures         BIGINT NOT NULL DEFAULT 0 CHECK (failures >= 0),
    unknown_outcomes BIGINT NOT NULL DEFAULT 0 CHECK (unknown_outcomes >= 0),
    updated_at       TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (account, action),
    FOREIGN KEY (account, action) REFERENCES capability_privileges (account, action) ON DELETE CASCADE
);

ALTER TABLE tasks ADD COLUMN IF NOT EXISTS domain TEXT NOT NULL DEFAULT '';
