/**
 * Authoritative Executable SQLite Schema SSOT (`v5.3`, DDL format revisions `411` for Host, `412` for Gateway and `411` for Client).
 *
 * Every runtime (`AgentHostRuntime`, `StatelessAgentGateway`, `GatewayClientRuntime`) executes these
 * exact DDL strings directly inside a forward-only `PRAGMA user_version` guarded transaction (refusing
 * to relabel or mutate databases above its supported `*_SCHEMA_VERSION`), and `syncSpec.ts` embeds them
 * verbatim into `agent-messaging-gateway-unified-spec.md` (§5.1, §6.1, §7.1) (`T77` / Probe A).
 */

export const AGENT_HOST_SCHEMA_VERSION = 411;
export const GATEWAY_CONTROL_SCHEMA_VERSION = 416;
export const CLIENT_REPLICA_SCHEMA_VERSION = 412;

export const AGENT_HOST_SCHEMA_SQL = `
CREATE TABLE IF NOT EXISTS sync_state (
  singleton_id               INTEGER PRIMARY KEY CHECK (singleton_id = 1),
  event_log_id               TEXT NOT NULL,
  log_rotation_count         INTEGER NOT NULL DEFAULT 0,
  min_fenced_authority_epoch INTEGER NOT NULL DEFAULT 0,
  disaster_recovery_hold     INTEGER NOT NULL DEFAULT 0,
  receipt_history_floor_ms   INTEGER NOT NULL DEFAULT 0,
  last_pts                   INTEGER NOT NULL,
  min_retained_pts           INTEGER NOT NULL,
  published_pts              INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS host_identity (
  singleton_id           INTEGER PRIMARY KEY CHECK (singleton_id = 1),
  agent_id               TEXT NOT NULL,
  account_id             TEXT NOT NULL,
  needs_disaster_recovery INTEGER NOT NULL DEFAULT 0,
  host_mode              TEXT NOT NULL DEFAULT 'local_hosted'
);

CREATE TABLE IF NOT EXISTS provider_instances (
  provider_instance_id TEXT PRIMARY KEY,
  provider_kind        TEXT NOT NULL,
  capabilities_json    TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS conversations (
  conversation_id              TEXT PRIMARY KEY,
  account_id                   TEXT NOT NULL,
  default_provider_instance_id TEXT NOT NULL,
  default_native_thread_ref    TEXT NOT NULL,
  folder                       TEXT NOT NULL DEFAULT 'primary',
  title                        TEXT NOT NULL,
  pin_order                    INTEGER NOT NULL DEFAULT 0,
  muted                        INTEGER NOT NULL DEFAULT 0,
  sync_mode                    TEXT NOT NULL DEFAULT 'normal',
  deleted                      INTEGER NOT NULL DEFAULT 0,
  max_conv_seq                 INTEGER NOT NULL DEFAULT 0,
  max_visible_seq              INTEGER NOT NULL DEFAULT 0,
  read_visible_seq             INTEGER NOT NULL DEFAULT 0,
  timeline_revision            INTEGER NOT NULL DEFAULT 0,
  last_activity_at_ms          INTEGER NOT NULL,
  last_preview_text            TEXT NOT NULL DEFAULT '',
  updated_pts                  INTEGER NOT NULL,
  UNIQUE (default_provider_instance_id, default_native_thread_ref),
  FOREIGN KEY (default_provider_instance_id) REFERENCES provider_instances(provider_instance_id)
);

CREATE INDEX IF NOT EXISTS idx_conv_hot_window
  ON conversations (deleted, folder, pin_order DESC, last_activity_at_ms DESC, conversation_id DESC);

CREATE TABLE IF NOT EXISTS runs (
  run_id                       TEXT PRIMARY KEY,
  conversation_id              TEXT NOT NULL,
  ordinal                      INTEGER NOT NULL,
  queue_state                  TEXT NOT NULL,
  latest_attempt_id            TEXT,
  handoff_generation           INTEGER NOT NULL DEFAULT 0,
  handoff_reserved_attempt_id  TEXT,
  handoff_expires_at_ms        INTEGER,
  crash_recovery_count         INTEGER NOT NULL DEFAULT 0,
  held_incident_resolved_at_ms INTEGER,
  prompt_text                  TEXT NOT NULL,
  assistant_item_id            TEXT NOT NULL,
  created_at_ms                INTEGER NOT NULL,
  UNIQUE (conversation_id, ordinal),
  CHECK (
    (queue_state IN ('queued', 'cancelled_in_queue', 'needs_user_confirmation_in_queue') AND latest_attempt_id IS NULL)
    OR (queue_state IN ('delegated', 'awaiting_handoff') AND latest_attempt_id IS NOT NULL)
  ),
  CHECK (
    (queue_state = 'awaiting_handoff' AND handoff_reserved_attempt_id IS NOT NULL AND handoff_reserved_attempt_id = latest_attempt_id AND handoff_expires_at_ms IS NOT NULL)
    OR (queue_state != 'awaiting_handoff' AND handoff_reserved_attempt_id IS NULL AND handoff_expires_at_ms IS NULL)
  )
);

CREATE INDEX IF NOT EXISTS idx_runs_conv_open
  ON runs (conversation_id, queue_state, ordinal);

CREATE TABLE IF NOT EXISTS run_attempts (
  attempt_id                   TEXT PRIMARY KEY,
  run_id                       TEXT NOT NULL,
  attempt_no                   INTEGER NOT NULL,
  provider_instance_id         TEXT NOT NULL,
  provider_kind                TEXT NOT NULL,
  native_thread_ref            TEXT NOT NULL,
  execution_key                TEXT NOT NULL UNIQUE,
  status                       TEXT NOT NULL,
  failure_reason               TEXT,
  side_effect_may_have_started INTEGER NOT NULL DEFAULT 0,
  provider_turn_started        INTEGER NOT NULL DEFAULT 0,
  stop_requested_at_ms         INTEGER,
  pending_interrupt            INTEGER NOT NULL DEFAULT 0,
  pending_interrupt_at_ms      INTEGER,
  reconciling_marked           INTEGER NOT NULL DEFAULT 0,
  reconciliation_attempt_count INTEGER NOT NULL DEFAULT 0,
  incident_resolved_at_ms      INTEGER,
  created_at_ms                INTEGER NOT NULL,
  settled_at_ms                INTEGER,
  UNIQUE (run_id, attempt_no),
  FOREIGN KEY (run_id) REFERENCES runs(run_id)
);

CREATE TABLE IF NOT EXISTS interactions (
  interaction_uid           INTEGER PRIMARY KEY AUTOINCREMENT,
  interaction_id            TEXT NOT NULL,
  provider_connection_epoch INTEGER,
  attempt_id                TEXT NOT NULL,
  item_id                   TEXT NOT NULL,
  interaction_kind          TEXT NOT NULL,
  prompt_preview            TEXT NOT NULL,
  options_json              TEXT NOT NULL,
  selected_option_id        TEXT,
  selected_decision_effect  TEXT,
  selected_item_revision    INTEGER,
  decided_by_device_id      TEXT,
  decided_at_ms             INTEGER,
  respond_effect_id         INTEGER,
  provider_applied_at_ms    INTEGER,
  cancelled_at_ms           INTEGER,
  UNIQUE (attempt_id, interaction_id),
  UNIQUE (attempt_id, item_id),
  FOREIGN KEY (attempt_id) REFERENCES run_attempts(attempt_id)
);

CREATE TABLE IF NOT EXISTS timeline_items (
  conversation_id  TEXT NOT NULL,
  conv_seq         INTEGER NOT NULL,
  item_id          TEXT NOT NULL,
  run_id           TEXT,
  run_attempt_id   TEXT,
  counts_as_unread INTEGER NOT NULL DEFAULT 0,
  visible_seq      INTEGER,
  item_revision    INTEGER NOT NULL DEFAULT 1,
  created_at_ms    INTEGER NOT NULL,
  updated_at_ms    INTEGER NOT NULL,
  payload_json     TEXT NOT NULL,
  PRIMARY KEY (conversation_id, conv_seq),
  UNIQUE (conversation_id, item_id)
);

CREATE TABLE IF NOT EXISTS pts_batches (
  pts         INTEGER PRIMARY KEY,
  events_json TEXT NOT NULL,
  byte_size   INTEGER NOT NULL CHECK (byte_size <= 32768)
);

CREATE TABLE IF NOT EXISTS command_receipts (
  principal_id   TEXT NOT NULL,
  command_id     TEXT NOT NULL,
  event_log_id   TEXT NOT NULL DEFAULT '',
  payload_sha256 TEXT NOT NULL DEFAULT '',
  receipt_status TEXT NOT NULL DEFAULT 'committed',
  response_json  TEXT NOT NULL,
  created_at_ms  INTEGER NOT NULL DEFAULT 0,
  PRIMARY KEY (principal_id, command_id),
  CHECK (receipt_status IN ('committed', 'expired_closed', 'indeterminate_closed'))
);

CREATE TABLE IF NOT EXISTS effect_outbox (
  effect_id      INTEGER PRIMARY KEY AUTOINCREMENT,
  effect_key     TEXT NOT NULL UNIQUE,
  run_attempt_id TEXT NOT NULL,
  lane           TEXT NOT NULL,
  policy         TEXT NOT NULL,
  effect_type    TEXT NOT NULL,
  payload_json   TEXT NOT NULL,
  status         TEXT NOT NULL,
  claimed_at_ms  INTEGER,
  FOREIGN KEY (run_attempt_id) REFERENCES run_attempts(attempt_id),
  CHECK (
    (status = 'cancelled_before_dispatch' AND claimed_at_ms IS NULL)
    OR status != 'cancelled_before_dispatch'
  )
);

CREATE TABLE IF NOT EXISTS push_outbox (
  push_id               TEXT PRIMARY KEY,
  pts                   INTEGER NOT NULL,
  conversation_id       TEXT NOT NULL,
  target_interaction_id TEXT,
  priority              TEXT NOT NULL,
  expires_at_ms         INTEGER NOT NULL,
  signal_json           TEXT NOT NULL,
  dispatched            INTEGER NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS queue_recovery_operations (
  command_id        TEXT PRIMARY KEY,
  principal_id      TEXT NOT NULL,
  conversation_id   TEXT NOT NULL,
  event_log_id      TEXT NOT NULL,
  payload_sha256    TEXT NOT NULL,
  target_run_ids    TEXT NOT NULL,
  next_chunk_index  INTEGER NOT NULL DEFAULT 1,
  status            TEXT NOT NULL CHECK (status IN ('draining', 'completed', 'aborted_by_dr')),
  created_at_ms     INTEGER NOT NULL,
  completed_at_ms   INTEGER
);

CREATE INDEX IF NOT EXISTS idx_queue_recovery_conv_status
  ON queue_recovery_operations (conversation_id, status);
`.trim();

export const GATEWAY_CONTROL_SCHEMA_SQL = `
CREATE TABLE IF NOT EXISTS agent_registry (
  agent_id                TEXT PRIMARY KEY,
  owner_account_id        TEXT NOT NULL,
  host_mode               TEXT NOT NULL DEFAULT 'local_hosted',
  revoked                 INTEGER NOT NULL DEFAULT 0,
  endpoint_allowlist_json TEXT NOT NULL DEFAULT '["chat"]',
  connection_generation   INTEGER NOT NULL DEFAULT 0,
  authority_epoch         INTEGER NOT NULL DEFAULT 0,
  lease_holder_id         TEXT,
  active_credential_id    TEXT,
  display_name            TEXT
);

CREATE TABLE IF NOT EXISTS agent_credentials (
  credential_id  TEXT PRIMARY KEY,
  agent_id       TEXT NOT NULL,
  public_key_jwk TEXT NOT NULL,
  origin         TEXT NOT NULL CHECK (origin IN ('pairing', 'rotation', 'launch')),
  created_at_ms  INTEGER NOT NULL,
  ended_at_ms    INTEGER,
  end_reason     TEXT CHECK (end_reason IN ('superseded', 'revoked')),
  CHECK ((ended_at_ms IS NULL) = (end_reason IS NULL))
);

CREATE TABLE IF NOT EXISTS agent_launches (
  agent_id                TEXT PRIMARY KEY,
  launch_id               TEXT NOT NULL,
  grant_sha256            TEXT NOT NULL UNIQUE,
  redeemable_at_ms        INTEGER NOT NULL,
  expires_at_ms           INTEGER NOT NULL,
  needs_disaster_recovery INTEGER NOT NULL,
  redeemed_credential_id  TEXT
);

CREATE TABLE IF NOT EXISTS machine_bindings (
  agent_id      TEXT PRIMARY KEY,
  machine_id    TEXT NOT NULL,
  binding_id    TEXT NOT NULL UNIQUE,
  workspace_dir TEXT NOT NULL,
  created_at_ms INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_machine_bindings_machine ON machine_bindings (machine_id);

CREATE TABLE IF NOT EXISTS machine_presence (
  machine_id            TEXT PRIMARY KEY,
  connection_generation INTEGER NOT NULL,
  online_until_ms       INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS cloud_agents (
  agent_id                TEXT PRIMARY KEY,
  orchestrator_id         TEXT NOT NULL,
  host_busy               INTEGER NOT NULL DEFAULT 0,
  host_event_log_id       TEXT,
  host_head_pts           INTEGER NOT NULL DEFAULT 0,
  idle_since_ms           INTEGER NOT NULL,
  wake_requested_until_ms INTEGER NOT NULL DEFAULT 0,
  unbound_at_ms           INTEGER
);
CREATE INDEX IF NOT EXISTS idx_cloud_agents_orchestrator ON cloud_agents (orchestrator_id);

CREATE TABLE IF NOT EXISTS mailbox_commands (
  agent_id                TEXT NOT NULL,
  mailbox_seq             INTEGER NOT NULL,
  account_id              TEXT NOT NULL,
  conversation_id         TEXT NOT NULL DEFAULT '',
  client_command_id       TEXT NOT NULL,
  command_kind            TEXT NOT NULL,
  target_run_id           TEXT,
  payload_sha256          TEXT NOT NULL DEFAULT '',
  submitted_event_log_id  TEXT,
  dispatched_event_log_id TEXT,
  command_json            TEXT,
  status                  TEXT NOT NULL DEFAULT 'pending',
  claim_id                TEXT,
  claim_conn_gen          INTEGER,
  claim_authority_epoch   INTEGER,
  claim_expires_at_ms     INTEGER,
  reject_code             TEXT,
  reject_message          TEXT,
  created_at_ms           INTEGER NOT NULL DEFAULT 0,
  command_expires_at_ms   INTEGER NOT NULL,
  tombstone_expires_at_ms INTEGER NOT NULL,
  PRIMARY KEY (agent_id, mailbox_seq),
  UNIQUE (agent_id, client_command_id),
  CHECK (
    (status IN ('pending', 'rejected') AND command_json IS NOT NULL)
    OR (status IN ('claimed', 'dispatched_unconfirmed'))
    OR (status IN ('committed', 'cancelled', 'expired', 'indeterminate') AND command_json IS NULL)
  )
);

CREATE INDEX IF NOT EXISTS idx_mailbox_commands_ordering
  ON mailbox_commands (agent_id, conversation_id, status, mailbox_seq);
`.trim();

export const CLIENT_REPLICA_SCHEMA_SQL = `
CREATE TABLE IF NOT EXISTS local_agent_cursors (
  agent_id             TEXT PRIMARY KEY,
  event_log_id         TEXT NOT NULL,
  last_pts             INTEGER NOT NULL,
  epoch_rotation_seen  INTEGER NOT NULL DEFAULT 0,
  epoch_observed_at_ms INTEGER NOT NULL DEFAULT 0,
  agent_online         INTEGER NOT NULL DEFAULT 1,
  upgrade_required     INTEGER NOT NULL DEFAULT 0,
  upgrade_blocked_by   TEXT
);

CREATE TABLE IF NOT EXISTS local_conversations (
  agent_id                 TEXT NOT NULL,
  conversation_id          TEXT NOT NULL,
  row_json                 TEXT NOT NULL,
  cached_timeline_revision INTEGER NOT NULL DEFAULT 0,
  timeline_stale           INTEGER NOT NULL DEFAULT 0,
  synced_event_log_id      TEXT NOT NULL DEFAULT '',
  folder                   TEXT GENERATED ALWAYS AS (json_extract(row_json, '$.folder')) VIRTUAL,
  pin_order                INTEGER GENERATED ALWAYS AS (json_extract(row_json, '$.pinOrder')) VIRTUAL,
  last_activity_at_ms      INTEGER GENERATED ALWAYS AS (json_extract(row_json, '$.lastActivityAtMs')) VIRTUAL,
  max_conv_seq             INTEGER GENERATED ALWAYS AS (json_extract(row_json, '$.maxConvSeq')) VIRTUAL,
  timeline_revision        INTEGER GENERATED ALWAYS AS (json_extract(row_json, '$.timelineRevision')) VIRTUAL,
  PRIMARY KEY (agent_id, conversation_id)
);

CREATE INDEX IF NOT EXISTS idx_unified_chat_list
  ON local_conversations (folder, pin_order DESC, last_activity_at_ms DESC, agent_id DESC, conversation_id DESC);

CREATE TABLE IF NOT EXISTS local_chat_list_holes (
  agent_id              TEXT NOT NULL,
  folder                TEXT NOT NULL,
  upper_pin_order       INTEGER NOT NULL,
  upper_activity_at_ms  INTEGER NOT NULL,
  upper_conversation_id TEXT NOT NULL,
  PRIMARY KEY (agent_id, folder)
);

CREATE TABLE IF NOT EXISTS local_timeline_items (
  agent_id            TEXT NOT NULL,
  conversation_id     TEXT NOT NULL,
  conv_seq            INTEGER NOT NULL,
  row_json            TEXT NOT NULL,
  stale               INTEGER NOT NULL DEFAULT 0,
  synced_revision     INTEGER NOT NULL DEFAULT 0,
  synced_event_log_id TEXT NOT NULL DEFAULT '',
  item_id             TEXT GENERATED ALWAYS AS (json_extract(row_json, '$.itemId')) VIRTUAL,
  item_revision       INTEGER GENERATED ALWAYS AS (json_extract(row_json, '$.itemRevision')) VIRTUAL,
  PRIMARY KEY (agent_id, conversation_id, conv_seq)
);

CREATE INDEX IF NOT EXISTS idx_local_items_conv_synced
  ON local_timeline_items (agent_id, conversation_id, synced_revision, stale);

CREATE TRIGGER IF NOT EXISTS require_source_insert_local_timeline_items
  BEFORE INSERT ON local_timeline_items
  WHEN NEW.synced_event_log_id = ''
  BEGIN
    SELECT RAISE(ABORT, 'CLIENT_ROW_SOURCE_REQUIRED');
  END;

CREATE TRIGGER IF NOT EXISTS require_source_update_local_timeline_items
  BEFORE UPDATE ON local_timeline_items
  WHEN NEW.synced_event_log_id = '' AND NEW.stale = 0
  BEGIN
    SELECT RAISE(ABORT, 'CLIENT_ROW_SOURCE_REQUIRED');
  END;

CREATE TRIGGER IF NOT EXISTS require_source_insert_local_conversations
  BEFORE INSERT ON local_conversations
  WHEN NEW.synced_event_log_id = ''
  BEGIN
    SELECT RAISE(ABORT, 'CLIENT_ROW_SOURCE_REQUIRED');
  END;

CREATE TRIGGER IF NOT EXISTS require_source_update_local_conversations
  BEFORE UPDATE ON local_conversations
  WHEN NEW.synced_event_log_id = '' AND NEW.timeline_stale = 0
  BEGIN
    SELECT RAISE(ABORT, 'CLIENT_ROW_SOURCE_REQUIRED');
  END;

CREATE TABLE IF NOT EXISTS local_timeline_holes (
  agent_id        TEXT NOT NULL,
  conversation_id TEXT NOT NULL,
  from_seq        INTEGER NOT NULL,
  to_seq          INTEGER NOT NULL,
  PRIMARY KEY (agent_id, conversation_id, from_seq)
);

CREATE TABLE IF NOT EXISTS local_pending_commands (
  seq                      INTEGER PRIMARY KEY AUTOINCREMENT,
  account_id               TEXT NOT NULL,
  agent_id                 TEXT NOT NULL,
  client_command_id        TEXT UNIQUE NOT NULL,
  conversation_id          TEXT NOT NULL,
  command_kind             TEXT NOT NULL,
  origin_event_log_id      TEXT,
  enqueued_boot_id         TEXT NOT NULL DEFAULT '',
  enqueued_monotonic_ms    REAL,
  enqueued_wall_clock_ms   INTEGER NOT NULL DEFAULT 0,
  enqueued_server_clock_ms INTEGER,
  payload_json             TEXT NOT NULL,
  -- 'queued' | 'rejected'
  status                   TEXT NOT NULL,
  -- 至少发出过一次，网关可能已经受理
  attempted                INTEGER NOT NULL DEFAULT 0,
  reject_code              TEXT,
  reject_message           TEXT
);

CREATE TABLE IF NOT EXISTS local_approval_commands (
  account_id          TEXT NOT NULL,
  agent_id            TEXT NOT NULL,
  client_command_id   TEXT NOT NULL,
  conversation_id     TEXT NOT NULL,
  conv_seq            INTEGER NOT NULL,
  item_id             TEXT NOT NULL,
  interaction_id      TEXT NOT NULL,
  expected_revision   INTEGER NOT NULL,
  option_id           TEXT NOT NULL,
  origin_device_id    TEXT NOT NULL,
  origin_event_log_id TEXT NOT NULL,
  payload_sha256      TEXT NOT NULL,
  local_status        TEXT NOT NULL DEFAULT 'submitting',
  reject_code         TEXT,
  PRIMARY KEY (account_id, agent_id, client_command_id),
  CHECK (local_status IN ('submitting', 'committed', 'rejected_pre_commit'))
);
`.trim();
