ALTER TABLE device_outbox_events DROP CONSTRAINT IF EXISTS device_outbox_events_origin_kind_check;
ALTER TABLE device_outbox_events ADD CONSTRAINT device_outbox_events_origin_kind_check
    CHECK (origin_kind IN ('memory_sync','handoff_result','routine_result','conflict_alert','snapshot_diff'));

CREATE TABLE user_snapshots (
 owner_id TEXT NOT NULL, ledger_epoch TEXT NOT NULL, snapshot_version BIGINT NOT NULL CHECK(snapshot_version>=0),
 parent_version BIGINT NOT NULL CHECK(parent_version>=0), base_revision BIGINT NOT NULL CHECK(base_revision>=0),
 compiled_by_model TEXT NOT NULL, created_at TIMESTAMPTZ NOT NULL, command_id TEXT NOT NULL, command_sha256 TEXT NOT NULL,
 PRIMARY KEY(owner_id,ledger_epoch,snapshot_version), UNIQUE(owner_id,ledger_epoch,command_id),
 CHECK(snapshot_version=0 OR snapshot_version=parent_version+1)
);
CREATE TABLE user_snapshot_aspects (
 owner_id TEXT NOT NULL, ledger_epoch TEXT NOT NULL, aspect TEXT NOT NULL CHECK (aspect ~ '^[a-z][a-z0-9_]{0,31}$'),
 introduced_version BIGINT NOT NULL, PRIMARY KEY(owner_id,ledger_epoch,aspect),
 FOREIGN KEY(owner_id,ledger_epoch,introduced_version) REFERENCES user_snapshots(owner_id,ledger_epoch,snapshot_version)
);
CREATE TABLE user_snapshot_slots (
 owner_id TEXT NOT NULL, ledger_epoch TEXT NOT NULL, snapshot_version BIGINT NOT NULL, slot_id TEXT NOT NULL,
 key TEXT NOT NULL, value_code TEXT NOT NULL, scope TEXT NOT NULL, aspect TEXT NOT NULL CHECK (aspect ~ '^[a-z][a-z0-9_]{0,31}$'), kind TEXT NOT NULL,
 tag TEXT NOT NULL, tier TEXT NOT NULL, state TEXT NOT NULL, sensitivity_class TEXT NOT NULL,
 evidence_count INTEGER NOT NULL CHECK(evidence_count>=0), last_reinforced_at TIMESTAMPTZ NOT NULL, expires_at TIMESTAMPTZ,
 PRIMARY KEY(owner_id,ledger_epoch,snapshot_version,slot_id),
 FOREIGN KEY(owner_id,ledger_epoch,snapshot_version) REFERENCES user_snapshots(owner_id,ledger_epoch,snapshot_version),
 FOREIGN KEY(owner_id,ledger_epoch,aspect) REFERENCES user_snapshot_aspects(owner_id,ledger_epoch,aspect)
);
CREATE TABLE user_snapshot_slot_sources (
 owner_id TEXT NOT NULL, ledger_epoch TEXT NOT NULL, snapshot_version BIGINT NOT NULL, slot_id TEXT NOT NULL,
 memory_id TEXT NOT NULL, server_revision BIGINT NOT NULL,
 PRIMARY KEY(owner_id,ledger_epoch,snapshot_version,slot_id,memory_id,server_revision),
 FOREIGN KEY(owner_id,ledger_epoch,snapshot_version,slot_id) REFERENCES user_snapshot_slots(owner_id,ledger_epoch,snapshot_version,slot_id)
);
CREATE INDEX user_snapshot_slot_sources_reverse ON user_snapshot_slot_sources(owner_id,ledger_epoch,memory_id,server_revision);
CREATE TABLE user_snapshot_aspect_proposals (
 owner_id TEXT NOT NULL, ledger_epoch TEXT NOT NULL, proposal_id TEXT NOT NULL, aspect TEXT NOT NULL CHECK (aspect ~ '^[a-z][a-z0-9_]{0,31}$' AND aspect <> 'core'),
 sources JSONB NOT NULL CHECK(jsonb_typeof(sources)='array'), status TEXT NOT NULL CHECK(status IN ('pending','confirmed','rejected')),
 proposed_version BIGINT NOT NULL, PRIMARY KEY(owner_id,ledger_epoch,proposal_id)
);
CREATE UNIQUE INDEX user_snapshot_pending_aspect ON user_snapshot_aspect_proposals(owner_id,ledger_epoch,aspect) WHERE status='pending';
CREATE TABLE user_snapshot_observations (
 owner_id TEXT NOT NULL, ledger_epoch TEXT NOT NULL, snapshot_version BIGINT NOT NULL, slot_id TEXT NOT NULL,
 session_id TEXT NOT NULL, memory_id TEXT NOT NULL, server_revision BIGINT NOT NULL,
 PRIMARY KEY(owner_id,ledger_epoch,snapshot_version,slot_id,session_id),
 FOREIGN KEY(owner_id,ledger_epoch,snapshot_version,slot_id) REFERENCES user_snapshot_slots(owner_id,ledger_epoch,snapshot_version,slot_id)
);
CREATE TABLE user_snapshot_digests (
 owner_id TEXT NOT NULL, ledger_epoch TEXT NOT NULL, digest_id TEXT NOT NULL, from_version BIGINT NOT NULL,
 to_version BIGINT NOT NULL, changes JSONB NOT NULL CHECK(jsonb_typeof(changes)='array'), created_at TIMESTAMPTZ NOT NULL,
 PRIMARY KEY(owner_id,ledger_epoch,digest_id), UNIQUE(owner_id,ledger_epoch,from_version,to_version)
);
CREATE TABLE turn_context_manifests (
 owner_id TEXT NOT NULL, ledger_epoch TEXT NOT NULL, turn_id TEXT NOT NULL, request_id TEXT NOT NULL,
 device_id TEXT NOT NULL, model_route TEXT NOT NULL, purpose TEXT NOT NULL, snapshot_version BIGINT NOT NULL,
 loaded_aspects JSONB NOT NULL CHECK(jsonb_typeof(loaded_aspects)='array'), recorded_at TIMESTAMPTZ NOT NULL,
 PRIMARY KEY(owner_id,ledger_epoch,turn_id), UNIQUE(owner_id,ledger_epoch,request_id),
 FOREIGN KEY(owner_id,ledger_epoch,snapshot_version) REFERENCES user_snapshots(owner_id,ledger_epoch,snapshot_version)
);
CREATE TABLE turn_manifest_materials (
 owner_id TEXT NOT NULL, ledger_epoch TEXT NOT NULL, turn_id TEXT NOT NULL, ordinal INTEGER NOT NULL CHECK(ordinal>=0),
 material_id TEXT NOT NULL, kind TEXT NOT NULL CHECK(kind IN ('slot','revision','attachment','external','tool')),
 ref_id TEXT NOT NULL, sha256 TEXT NOT NULL CHECK(sha256 ~ '^[0-9a-f]{64}$'), scope TEXT NOT NULL, aspect TEXT NOT NULL CHECK (aspect ~ '^[a-z][a-z0-9_]{0,31}$'),
 sources JSONB NOT NULL CHECK(jsonb_typeof(sources)='array'),
 PRIMARY KEY(owner_id,ledger_epoch,turn_id,ordinal), UNIQUE(owner_id,ledger_epoch,turn_id,material_id),
 FOREIGN KEY(owner_id,ledger_epoch,turn_id) REFERENCES turn_context_manifests(owner_id,ledger_epoch,turn_id)
);
