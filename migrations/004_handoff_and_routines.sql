BEGIN;
CREATE TABLE handoffs (
  handoff_id text PRIMARY KEY CHECK (handoff_id ~ '^h_[0-9a-f]{32}$'),
  owner_id text NOT NULL, device_id text NOT NULL, client_request_id text NOT NULL,
  request_hash text NOT NULL CHECK (request_hash ~ '^[0-9a-f]{64}$'),
  offer jsonb NOT NULL CHECK (jsonb_typeof(offer)='object'),
  deadline timestamptz NOT NULL, dagu_dag text NOT NULL, dagu_run_id text NOT NULL,
  worker_route text NOT NULL, selected_worker_id text NOT NULL DEFAULT '', state text NOT NULL CHECK (state IN
    ('accepted','dispatched','uncertain','worker_claimed','verified','verification_failed','expired','cancelled')),
  generation bigint NOT NULL DEFAULT 0 CHECK (generation>=0),
  claim jsonb, claim_device_id text, verification jsonb, verifier_device_id text,
  UNIQUE(owner_id,device_id,client_request_id), UNIQUE(owner_id,handoff_id), UNIQUE(dagu_dag,dagu_run_id),
  CHECK (dagu_run_id=handoff_id),
  CHECK ((claim IS NULL)=(claim_device_id IS NULL)),
  CHECK ((verification IS NULL)=(verifier_device_id IS NULL)),
  CHECK ((state IN ('verified','verification_failed'))=(verification IS NOT NULL)),
  CHECK (state NOT IN ('worker_claimed','verified','verification_failed') OR claim IS NOT NULL)
);
CREATE TABLE routine_versions (
  owner_id text NOT NULL, routine_id text NOT NULL, version bigint NOT NULL CHECK(version>0),
  effective_at timestamptz NOT NULL, definition jsonb NOT NULL CHECK(jsonb_typeof(definition)='object'),
  PRIMARY KEY(owner_id,routine_id,version)
);
CREATE TABLE routine_heads (
  routine_id text PRIMARY KEY CHECK(routine_id ~ '^r_[0-9a-f]{32}$'),
  owner_id text NOT NULL, active_version bigint NOT NULL, cursor_at timestamptz NOT NULL,
  UNIQUE(owner_id,routine_id),
  FOREIGN KEY(owner_id,routine_id,active_version) REFERENCES routine_versions(owner_id,routine_id,version)
    DEFERRABLE INITIALLY DEFERRED
);
ALTER TABLE routine_versions ADD FOREIGN KEY(owner_id,routine_id) REFERENCES routine_heads(owner_id,routine_id)
  DEFERRABLE INITIALLY DEFERRED;
CREATE TABLE routine_occurrences (
  owner_id text NOT NULL, routine_id text NOT NULL, scheduled_for timestamptz NOT NULL,
  version bigint NOT NULL, deadline timestamptz NOT NULL CHECK(deadline>scheduled_for),
  state text NOT NULL CHECK(state IN ('scheduled','dispatched','deferred','uncertain','succeeded','failed','skipped','expired')),
  reason text NOT NULL DEFAULT '', handoff_id text UNIQUE,
  PRIMARY KEY(owner_id,routine_id,scheduled_for),
  FOREIGN KEY(owner_id,routine_id,version) REFERENCES routine_versions(owner_id,routine_id,version),
  FOREIGN KEY(owner_id,handoff_id) REFERENCES handoffs(owner_id,handoff_id),
  CHECK(scheduled_for=date_trunc('second',scheduled_for)),
  CHECK(state NOT IN ('dispatched','uncertain','succeeded') OR handoff_id IS NOT NULL)
);
COMMIT;
