PRAGMA foreign_keys = ON;

CREATE TABLE IF NOT EXISTS faults (
    id                 TEXT PRIMARY KEY,
    device_id          TEXT NOT NULL,
    device_name        TEXT NOT NULL,
    device_type        TEXT NOT NULL,
    severity           TEXT NOT NULL,
    description        TEXT NOT NULL,
    location           TEXT NOT NULL DEFAULT '',
    reporter_id        TEXT NOT NULL,
    required_attempts  INTEGER NOT NULL DEFAULT 1,
    status             TEXT NOT NULL,
    version            INTEGER NOT NULL DEFAULT 1,
    created_at         TEXT NOT NULL,
    updated_at         TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS repair_teams (
    id              TEXT PRIMARY KEY,
    name            TEXT NOT NULL,
    daily_capacity  INTEGER NOT NULL,
    used_today      INTEGER NOT NULL DEFAULT 0,
    capacity_date   TEXT NOT NULL,
    max_queue       INTEGER NOT NULL DEFAULT 64,
    active          INTEGER NOT NULL DEFAULT 1,
    version         INTEGER NOT NULL DEFAULT 1,
    created_at      TEXT NOT NULL,
    updated_at      TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS repair_batches (
    id              TEXT PRIMARY KEY,
    plan_name       TEXT NOT NULL,
    status          TEXT NOT NULL,
    supervisor_id   TEXT NOT NULL,
    team_id         TEXT,
    priority        INTEGER NOT NULL DEFAULT 0,
    sla_hours       INTEGER NOT NULL DEFAULT 48,
    deadline_at     TEXT,
    paused          INTEGER NOT NULL DEFAULT 0,
    version         INTEGER NOT NULL DEFAULT 1,
    created_at      TEXT NOT NULL,
    updated_at      TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS repair_items (
    id              TEXT PRIMARY KEY,
    batch_id        TEXT NOT NULL,
    fault_id        TEXT NOT NULL,
    team_id         TEXT,
    status          TEXT NOT NULL,
    repair_order    INTEGER NOT NULL DEFAULT 0,
    attempt_count   INTEGER NOT NULL DEFAULT 0,
    last_error      TEXT NOT NULL DEFAULT '',
    queued_position INTEGER NOT NULL DEFAULT 0,
    dispatched_at   TEXT,
    repaired_at     TEXT,
    accepted_at     TEXT,
    closed_at       TEXT,
    overdue         INTEGER NOT NULL DEFAULT 0,
    version         INTEGER NOT NULL DEFAULT 1,
    created_at      TEXT NOT NULL,
    updated_at      TEXT NOT NULL,
    FOREIGN KEY (batch_id) REFERENCES repair_batches(id) ON DELETE RESTRICT,
    FOREIGN KEY (fault_id) REFERENCES faults(id) ON DELETE RESTRICT,
    FOREIGN KEY (team_id) REFERENCES repair_teams(id) ON DELETE SET NULL
);

CREATE TABLE IF NOT EXISTS dispatches (
    id              TEXT PRIMARY KEY,
    item_id         TEXT NOT NULL,
    team_id         TEXT NOT NULL,
    batch_id        TEXT NOT NULL,
    status          TEXT NOT NULL,
    dispatched_at   TEXT NOT NULL,
    revoked_at      TEXT,
    version         INTEGER NOT NULL DEFAULT 1,
    created_at      TEXT NOT NULL,
    FOREIGN KEY (item_id) REFERENCES repair_items(id) ON DELETE CASCADE,
    FOREIGN KEY (team_id) REFERENCES repair_teams(id) ON DELETE CASCADE,
    FOREIGN KEY (batch_id) REFERENCES repair_batches(id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS audit_logs (
    id              TEXT PRIMARY KEY,
    actor_id        TEXT NOT NULL,
    action          TEXT NOT NULL,
    entity_type     TEXT NOT NULL,
    entity_id       TEXT NOT NULL,
    detail          TEXT NOT NULL DEFAULT '',
    created_at      TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS stream_events (
    seq             INTEGER PRIMARY KEY AUTOINCREMENT,
    event_type      TEXT NOT NULL,
    entity_type     TEXT NOT NULL,
    entity_id       TEXT NOT NULL,
    payload         TEXT NOT NULL,
    created_at      TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_stream_events_seq ON stream_events(seq);

CREATE TABLE IF NOT EXISTS permanent_failures (
    id              TEXT PRIMARY KEY,
    task_type       TEXT NOT NULL,
    entity_id       TEXT NOT NULL,
    attempt_count   INTEGER NOT NULL,
    last_error      TEXT NOT NULL,
    status          TEXT NOT NULL,
    next_retry_at   TEXT,
    created_at      TEXT NOT NULL,
    updated_at      TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS schema_version (
    version         INTEGER PRIMARY KEY,
    applied_at      TEXT NOT NULL
);
