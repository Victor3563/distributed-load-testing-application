BEGIN;

CREATE EXTENSION IF NOT EXISTS pgcrypto;

CREATE TYPE controller_run_status AS ENUM (
    'created',
    'validated',
    'queued',
    'waiting_for_nodes',
    'ready',
    'starting',
    'running',
    'finished',
    'failed',
    'cancelled'
);

CREATE TYPE controller_node_state AS ENUM (
    'created',
    'preparing',
    'ready',
    'running',
    'finished',
    'failed',
    'skipped',
    'timed_out'
);

CREATE TABLE controller_nodes (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    node_key TEXT NOT NULL UNIQUE,
    display_name TEXT,
    advertised_addr TEXT,
    metadata JSONB NOT NULL DEFAULT '{}'::jsonb,
    last_heartbeat_at TIMESTAMPTZ,
    last_heartbeat_status TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CHECK (jsonb_typeof(metadata) = 'object')
);

CREATE TABLE controller_node_heartbeats (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    node_id UUID NOT NULL REFERENCES controller_nodes(id) ON DELETE CASCADE,
    heartbeat_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    status TEXT,
    source_ip INET,
    payload JSONB NOT NULL DEFAULT '{}'::jsonb,
    CHECK (jsonb_typeof(payload) = 'object')
);

CREATE INDEX idx_controller_node_heartbeats_node_time
    ON controller_node_heartbeats (node_id, heartbeat_at DESC);

CREATE TABLE controller_runs (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    configuration_version TEXT NOT NULL DEFAULT 'v1',
    configuration_hash TEXT,
    scenario_version TEXT,
    status controller_run_status NOT NULL DEFAULT 'created',
    requested_by TEXT,
    ready_timeout_seconds INTEGER,
    original_payload JSONB NOT NULL,
    metadata JSONB NOT NULL DEFAULT '{}'::jsonb,
    result_summary JSONB NOT NULL DEFAULT '{}'::jsonb,
    expected_node_count INTEGER NOT NULL DEFAULT 0,
    selected_node_count INTEGER NOT NULL DEFAULT 0,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    scheduled_at TIMESTAMPTZ,
    started_at TIMESTAMPTZ,
    finished_at TIMESTAMPTZ,
    cancelled_at TIMESTAMPTZ,
    start_command_sent_at TIMESTAMPTZ,
    CHECK (ready_timeout_seconds IS NULL OR ready_timeout_seconds > 0),
    CHECK (expected_node_count >= 0),
    CHECK (selected_node_count >= 0),
    CHECK (jsonb_typeof(original_payload) = 'object'),
    CHECK (jsonb_typeof(metadata) = 'object'),
    CHECK (jsonb_typeof(result_summary) = 'object')
);

CREATE INDEX idx_controller_runs_status_created_at
    ON controller_runs (status, created_at DESC);

CREATE TABLE controller_run_tasks (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    run_id UUID NOT NULL REFERENCES controller_runs(id) ON DELETE CASCADE,
    task_order INTEGER NOT NULL,
    name TEXT NOT NULL,
    description TEXT NOT NULL,
    url TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CHECK (task_order >= 0),
    UNIQUE (run_id, task_order)
);

CREATE INDEX idx_controller_run_tasks_run_id
    ON controller_run_tasks (run_id);

CREATE TABLE controller_run_methods (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    task_id UUID NOT NULL REFERENCES controller_run_tasks(id) ON DELETE CASCADE,
    method_order INTEGER NOT NULL,
    http_method TEXT NOT NULL,
    body JSONB NOT NULL,
    load_profile_type TEXT NOT NULL,
    load_profile JSONB NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CHECK (method_order >= 0),
    CHECK (http_method IN ('GET', 'POST', 'PUT', 'PATCH', 'DELETE')),
    CHECK (load_profile_type IN ('uniform', 'stepped', 'linear_ramp', 'spike')),
    CHECK (jsonb_typeof(load_profile) = 'object'),
    UNIQUE (task_id, method_order)
);

CREATE INDEX idx_controller_run_methods_task_id
    ON controller_run_methods (task_id);

CREATE TABLE controller_run_method_query_parameters (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    method_id UUID NOT NULL REFERENCES controller_run_methods(id) ON DELETE CASCADE,
    parameter_order INTEGER NOT NULL,
    name TEXT NOT NULL,
    value TEXT NOT NULL,
    CHECK (parameter_order >= 0),
    UNIQUE (method_id, parameter_order)
);

CREATE INDEX idx_controller_run_method_query_parameters_method_id
    ON controller_run_method_query_parameters (method_id);

CREATE TABLE controller_run_method_headers (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    method_id UUID NOT NULL REFERENCES controller_run_methods(id) ON DELETE CASCADE,
    header_order INTEGER NOT NULL,
    name TEXT NOT NULL,
    value TEXT NOT NULL,
    CHECK (header_order >= 0),
    UNIQUE (method_id, header_order)
);

CREATE INDEX idx_controller_run_method_headers_method_id
    ON controller_run_method_headers (method_id);

CREATE TABLE controller_run_participants (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    run_id UUID NOT NULL REFERENCES controller_runs(id) ON DELETE CASCADE,
    node_id UUID NOT NULL REFERENCES controller_nodes(id) ON DELETE RESTRICT,
    included BOOLEAN NOT NULL DEFAULT TRUE,
    assignment_version INTEGER NOT NULL DEFAULT 1,
    assigned_weight NUMERIC(12,6),
    exclusion_reason TEXT,
    current_state controller_node_state NOT NULL DEFAULT 'created',
    current_attempt INTEGER NOT NULL DEFAULT 1,
    last_state_changed_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    last_heartbeat_at TIMESTAMPTZ,
    last_error TEXT,
    assignment_metadata JSONB NOT NULL DEFAULT '{}'::jsonb,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CHECK (assignment_version >= 1),
    CHECK (assigned_weight IS NULL OR assigned_weight >= 0),
    CHECK (current_attempt >= 1),
    CHECK (included OR exclusion_reason IS NOT NULL),
    CHECK (jsonb_typeof(assignment_metadata) = 'object'),
    UNIQUE (run_id, node_id)
);

CREATE INDEX idx_controller_run_participants_run_state
    ON controller_run_participants (run_id, current_state);

CREATE INDEX idx_controller_run_participants_node_id
    ON controller_run_participants (node_id);

CREATE TABLE controller_run_state_history (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    participant_id UUID NOT NULL REFERENCES controller_run_participants(id) ON DELETE CASCADE,
    run_id UUID NOT NULL REFERENCES controller_runs(id) ON DELETE CASCADE,
    node_id UUID NOT NULL REFERENCES controller_nodes(id) ON DELETE CASCADE,
    from_state controller_node_state,
    to_state controller_node_state NOT NULL,
    attempt_no INTEGER NOT NULL DEFAULT 1,
    transition_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    reason TEXT,
    source TEXT NOT NULL DEFAULT 'node',
    details JSONB NOT NULL DEFAULT '{}'::jsonb,
    CHECK (attempt_no >= 1),
    CHECK (source <> ''),
    CHECK (jsonb_typeof(details) = 'object')
);

CREATE INDEX idx_controller_run_state_history_run_node_time
    ON controller_run_state_history (run_id, node_id, transition_at DESC);

CREATE INDEX idx_controller_run_state_history_participant_time
    ON controller_run_state_history (participant_id, transition_at DESC);

CREATE TABLE controller_run_results (
    run_id UUID PRIMARY KEY REFERENCES controller_runs(id) ON DELETE CASCADE,
    final_status controller_run_status NOT NULL,
    total_requests BIGINT,
    successful_requests BIGINT,
    failed_requests BIGINT,
    summary JSONB NOT NULL DEFAULT '{}'::jsonb,
    artifacts JSONB NOT NULL DEFAULT '{}'::jsonb,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    completed_at TIMESTAMPTZ,
    CHECK (total_requests IS NULL OR total_requests >= 0),
    CHECK (successful_requests IS NULL OR successful_requests >= 0),
    CHECK (failed_requests IS NULL OR failed_requests >= 0),
    CHECK (jsonb_typeof(summary) = 'object'),
    CHECK (jsonb_typeof(artifacts) = 'object')
);

CREATE TABLE controller_node_run_results (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    participant_id UUID NOT NULL UNIQUE REFERENCES controller_run_participants(id) ON DELETE CASCADE,
    run_id UUID NOT NULL REFERENCES controller_runs(id) ON DELETE CASCADE,
    node_id UUID NOT NULL REFERENCES controller_nodes(id) ON DELETE CASCADE,
    final_state controller_node_state NOT NULL,
    total_requests BIGINT,
    successful_requests BIGINT,
    failed_requests BIGINT,
    summary JSONB NOT NULL DEFAULT '{}'::jsonb,
    artifacts JSONB NOT NULL DEFAULT '{}'::jsonb,
    report_location TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    completed_at TIMESTAMPTZ,
    CHECK (total_requests IS NULL OR total_requests >= 0),
    CHECK (successful_requests IS NULL OR successful_requests >= 0),
    CHECK (failed_requests IS NULL OR failed_requests >= 0),
    CHECK (jsonb_typeof(summary) = 'object'),
    CHECK (jsonb_typeof(artifacts) = 'object'),
    UNIQUE (run_id, node_id)
);

CREATE INDEX idx_controller_node_run_results_run_id
    ON controller_node_run_results (run_id);

COMMIT;
