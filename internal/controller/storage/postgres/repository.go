package postgres

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	controllerapi "github.com/FoggGhostt/distributed-load-testing-application/gen/openapi/controller"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

var ErrRunNotFound = errors.New("run not found")

type Repository struct {
	pool *pgxpool.Pool
}

func New(ctx context.Context, databaseURL string) (*Repository, error) {
	cfg, err := pgxpool.ParseConfig(databaseURL)
	if err != nil {
		return nil, fmt.Errorf("parse postgres config: %w", err)
	}

	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, fmt.Errorf("create postgres pool: %w", err)
	}

	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("ping postgres: %w", err)
	}

	return &Repository{pool: pool}, nil
}

func NewWithPool(pool *pgxpool.Pool) *Repository {
	return &Repository{pool: pool}
}

func (r *Repository) Close() {
	if r.pool != nil {
		r.pool.Close()
	}
}

func (r *Repository) Ping(ctx context.Context) error {
	return r.pool.Ping(ctx)
}

func (r *Repository) CreateRun(ctx context.Context, input CreateRunInput) (CreateRunResult, error) {
	req, ok := input.Request.(controllerapi.LoadConfigurationRequest)
	if !ok {
		return CreateRunResult{}, errors.New("request must be controllerapi.LoadConfigurationRequest")
	}

	payloadJSON, err := json.Marshal(req)
	if err != nil {
		return CreateRunResult{}, fmt.Errorf("marshal load configuration payload: %w", err)
	}

	hash := sha256.Sum256(payloadJSON)
	configurationHash := hex.EncodeToString(hash[:])
	metadataJSON, err := marshalJSONObject(input.Metadata)
	if err != nil {
		return CreateRunResult{}, err
	}

	tx, err := r.pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return CreateRunResult{}, fmt.Errorf("begin transaction: %w", err)
	}
	defer rollbackUnlessCommitted(ctx, tx)

	var result CreateRunResult
	err = tx.QueryRow(
		ctx,
		`INSERT INTO controller_runs (
			configuration_hash,
			status,
			requested_by,
			original_payload,
			metadata
		)
		VALUES ($1, 'validated', $2, $3::jsonb, $4::jsonb)
		RETURNING id::text, created_at`,
		configurationHash,
		nullableString(input.RequestedBy),
		payloadJSON,
		metadataJSON,
	).Scan(&result.RunID, &result.CreatedAt)
	if err != nil {
		return CreateRunResult{}, fmt.Errorf("insert run: %w", err)
	}

	result.TaskIDs = make([]string, 0, len(req.Tasks))
	for taskIndex, task := range req.Tasks {
		var taskID string
		err = tx.QueryRow(
			ctx,
			`INSERT INTO controller_run_tasks (
				run_id,
				task_order,
				name,
				description,
				url
			)
			VALUES ($1::uuid, $2, $3, $4, $5)
			RETURNING id::text`,
			result.RunID,
			taskIndex,
			task.Name,
			task.Description,
			task.Url,
		).Scan(&taskID)
		if err != nil {
			return CreateRunResult{}, fmt.Errorf("insert task %q: %w", task.Name, err)
		}

		result.TaskIDs = append(result.TaskIDs, taskID)

		for methodIndex, method := range task.Methods {
			bodyJSON, err := json.Marshal(method.Body)
			if err != nil {
				return CreateRunResult{}, fmt.Errorf("marshal body for task %q method %d: %w", task.Name, methodIndex, err)
			}

			loadProfileJSON, err := json.Marshal(method.LoadProfile)
			if err != nil {
				return CreateRunResult{}, fmt.Errorf("marshal load profile for task %q method %d: %w", task.Name, methodIndex, err)
			}

			loadProfileType, err := extractLoadProfileType(method.LoadProfile)
			if err != nil {
				return CreateRunResult{}, fmt.Errorf("detect load profile type for task %q method %d: %w", task.Name, methodIndex, err)
			}

			var methodID string
			err = tx.QueryRow(
				ctx,
				`INSERT INTO controller_run_methods (
					task_id,
					method_order,
					http_method,
					body,
					load_profile_type,
					load_profile
				)
				VALUES ($1::uuid, $2, $3, $4::jsonb, $5, $6::jsonb)
				RETURNING id::text`,
				taskID,
				methodIndex,
				string(method.Method),
				bodyJSON,
				loadProfileType,
				loadProfileJSON,
			).Scan(&methodID)
			if err != nil {
				return CreateRunResult{}, fmt.Errorf("insert method for task %q: %w", task.Name, err)
			}

			if method.QueryParameters != nil {
				for paramIndex, queryParameter := range *method.QueryParameters {
					_, err = tx.Exec(
						ctx,
						`INSERT INTO controller_run_method_query_parameters (
							method_id,
							parameter_order,
							name,
							value
						)
						VALUES ($1::uuid, $2, $3, $4)`,
						methodID,
						paramIndex,
						queryParameter.Name,
						queryParameter.Value,
					)
					if err != nil {
						return CreateRunResult{}, fmt.Errorf("insert query parameter for task %q: %w", task.Name, err)
					}
				}
			}

			for headerIndex, header := range method.Headers {
				_, err = tx.Exec(
					ctx,
					`INSERT INTO controller_run_method_headers (
						method_id,
						header_order,
						name,
						value
					)
					VALUES ($1::uuid, $2, $3, $4)`,
					methodID,
					headerIndex,
					header.Name,
					header.Value,
				)
				if err != nil {
					return CreateRunResult{}, fmt.Errorf("insert header for task %q: %w", task.Name, err)
				}
			}
		}
	}

	if err := tx.Commit(ctx); err != nil {
		return CreateRunResult{}, fmt.Errorf("commit run transaction: %w", err)
	}

	return result, nil
}

func (r *Repository) GetRun(ctx context.Context, runID string) (RunSummary, error) {
	const query = `SELECT
		r.id::text,
		r.status::text,
		COALESCE(r.configuration_hash, ''),
		COUNT(t.id) AS task_count,
		r.created_at,
		r.started_at,
		r.finished_at
	FROM controller_runs r
	LEFT JOIN controller_run_tasks t ON t.run_id = r.id
	WHERE r.id = $1::uuid
	GROUP BY r.id`

	var run RunSummary
	err := r.pool.QueryRow(ctx, query, runID).Scan(
		&run.ID,
		&run.Status,
		&run.ConfigurationHash,
		&run.TaskCount,
		&run.CreatedAt,
		&run.StartedAt,
		&run.FinishedAt,
	)
	if errors.Is(err, pgx.ErrNoRows) {
		return RunSummary{}, ErrRunNotFound
	}
	if err != nil {
		return RunSummary{}, fmt.Errorf("query run: %w", err)
	}

	return run, nil
}

func (r *Repository) ListRuns(ctx context.Context, options ListRunsOptions) ([]RunSummary, error) {
	limit := options.Limit
	if limit <= 0 {
		limit = 50
	}

	const query = `SELECT
		r.id::text,
		r.status::text,
		COALESCE(r.configuration_hash, ''),
		COUNT(t.id) AS task_count,
		r.created_at,
		r.started_at,
		r.finished_at
	FROM controller_runs r
	LEFT JOIN controller_run_tasks t ON t.run_id = r.id
	GROUP BY r.id
	ORDER BY r.created_at DESC
	LIMIT $1`

	rows, err := r.pool.Query(ctx, query, limit)
	if err != nil {
		return nil, fmt.Errorf("list runs: %w", err)
	}
	defer rows.Close()

	var runs []RunSummary
	for rows.Next() {
		var run RunSummary
		if err := rows.Scan(
			&run.ID,
			&run.Status,
			&run.ConfigurationHash,
			&run.TaskCount,
			&run.CreatedAt,
			&run.StartedAt,
			&run.FinishedAt,
		); err != nil {
			return nil, fmt.Errorf("scan run summary: %w", err)
		}
		runs = append(runs, run)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate run summaries: %w", err)
	}

	return runs, nil
}

func (r *Repository) GetRunDetails(ctx context.Context, runID string) (RunDetails, error) {
	const query = `SELECT
		r.id::text,
		r.status::text,
		r.configuration_version,
		r.configuration_hash,
		r.scenario_version,
		r.requested_by,
		r.ready_timeout_seconds,
		COUNT(t.id) AS task_count,
		r.expected_node_count,
		r.selected_node_count,
		r.metadata,
		r.result_summary,
		r.original_payload,
		r.created_at,
		r.scheduled_at,
		r.started_at,
		r.finished_at,
		r.cancelled_at,
		r.start_command_sent_at
	FROM controller_runs r
	LEFT JOIN controller_run_tasks t ON t.run_id = r.id
	WHERE r.id = $1::uuid
	GROUP BY r.id`

	var (
		run           RunDetails
		metadataJSON  []byte
		resultSummary []byte
		configuration []byte
	)

	err := r.pool.QueryRow(ctx, query, runID).Scan(
		&run.ID,
		&run.Status,
		&run.ConfigurationVersion,
		&run.ConfigurationHash,
		&run.ScenarioVersion,
		&run.RequestedBy,
		&run.ReadyTimeoutSeconds,
		&run.TaskCount,
		&run.ExpectedNodeCount,
		&run.SelectedNodeCount,
		&metadataJSON,
		&resultSummary,
		&configuration,
		&run.CreatedAt,
		&run.ScheduledAt,
		&run.StartedAt,
		&run.FinishedAt,
		&run.CancelledAt,
		&run.StartCommandSentAt,
	)
	if errors.Is(err, pgx.ErrNoRows) {
		return RunDetails{}, ErrRunNotFound
	}
	if err != nil {
		return RunDetails{}, fmt.Errorf("query run details: %w", err)
	}

	if err := json.Unmarshal(configuration, &run.Configuration); err != nil {
		return RunDetails{}, fmt.Errorf("decode run configuration: %w", err)
	}

	run.Metadata, err = decodeJSONObject(metadataJSON)
	if err != nil {
		return RunDetails{}, fmt.Errorf("decode run metadata: %w", err)
	}

	run.ResultSummary, err = decodeJSONObject(resultSummary)
	if err != nil {
		return RunDetails{}, fmt.Errorf("decode run result summary: %w", err)
	}

	return run, nil
}

func (r *Repository) GetRunResults(ctx context.Context, runID string) (RunResults, error) {
	const runQuery = `SELECT
		r.id::text,
		r.status::text,
		rr.run_id IS NOT NULL AS result_available,
		rr.final_status::text,
		rr.total_requests,
		rr.successful_requests,
		rr.failed_requests,
		COALESCE(rr.summary, '{}'::jsonb),
		COALESCE(rr.artifacts, '{}'::jsonb),
		rr.completed_at
	FROM controller_runs r
	LEFT JOIN controller_run_results rr ON rr.run_id = r.id
	WHERE r.id = $1::uuid`

	var (
		results       RunResults
		finalStatus   *string
		summaryJSON   []byte
		artifactsJSON []byte
	)

	err := r.pool.QueryRow(ctx, runQuery, runID).Scan(
		&results.RunID,
		&results.Status,
		&results.ResultAvailable,
		&finalStatus,
		&results.TotalRequests,
		&results.SuccessfulRequests,
		&results.FailedRequests,
		&summaryJSON,
		&artifactsJSON,
		&results.CompletedAt,
	)
	if errors.Is(err, pgx.ErrNoRows) {
		return RunResults{}, ErrRunNotFound
	}
	if err != nil {
		return RunResults{}, fmt.Errorf("query run results: %w", err)
	}

	results.FinalStatus = finalStatus
	results.Summary, err = decodeJSONObject(summaryJSON)
	if err != nil {
		return RunResults{}, fmt.Errorf("decode run results summary: %w", err)
	}
	results.Artifacts, err = decodeJSONObject(artifactsJSON)
	if err != nil {
		return RunResults{}, fmt.Errorf("decode run results artifacts: %w", err)
	}

	const nodeResultsQuery = `SELECT
		n.node_key,
		n.display_name,
		n.advertised_addr,
		nrr.final_state::text,
		nrr.total_requests,
		nrr.successful_requests,
		nrr.failed_requests,
		nrr.summary,
		nrr.artifacts,
		nrr.report_location,
		nrr.completed_at
	FROM controller_node_run_results nrr
	INNER JOIN controller_nodes n ON n.id = nrr.node_id
	WHERE nrr.run_id = $1::uuid
	ORDER BY n.node_key ASC`

	rows, err := r.pool.Query(ctx, nodeResultsQuery, runID)
	if err != nil {
		return RunResults{}, fmt.Errorf("query node run results: %w", err)
	}
	defer rows.Close()

	for rows.Next() {
		var (
			node          NodeRunResult
			nodeSummary   []byte
			nodeArtifacts []byte
		)

		if err := rows.Scan(
			&node.NodeKey,
			&node.DisplayName,
			&node.AdvertisedAddr,
			&node.FinalState,
			&node.TotalRequests,
			&node.SuccessfulRequests,
			&node.FailedRequests,
			&nodeSummary,
			&nodeArtifacts,
			&node.ReportLocation,
			&node.CompletedAt,
		); err != nil {
			return RunResults{}, fmt.Errorf("scan node run result: %w", err)
		}

		node.Summary, err = decodeJSONObject(nodeSummary)
		if err != nil {
			return RunResults{}, fmt.Errorf("decode node result summary: %w", err)
		}
		node.Artifacts, err = decodeJSONObject(nodeArtifacts)
		if err != nil {
			return RunResults{}, fmt.Errorf("decode node result artifacts: %w", err)
		}

		results.NodeResults = append(results.NodeResults, node)
	}
	if err := rows.Err(); err != nil {
		return RunResults{}, fmt.Errorf("iterate node run results: %w", err)
	}

	return results, nil
}

func (r *Repository) GetRunOrchestrationState(ctx context.Context, runID string) (RunOrchestrationState, error) {
	const query = `SELECT
		id::text,
		status::text,
		ready_timeout_seconds,
		expected_node_count,
		selected_node_count,
		created_at,
		started_at,
		finished_at,
		start_command_sent_at
	FROM controller_runs
	WHERE id = $1::uuid`

	var state RunOrchestrationState
	err := r.pool.QueryRow(ctx, query, runID).Scan(
		&state.ID,
		&state.Status,
		&state.ReadyTimeoutSeconds,
		&state.ExpectedNodeCount,
		&state.SelectedNodeCount,
		&state.CreatedAt,
		&state.StartedAt,
		&state.FinishedAt,
		&state.StartCommandSentAt,
	)
	if errors.Is(err, pgx.ErrNoRows) {
		return RunOrchestrationState{}, ErrRunNotFound
	}
	if err != nil {
		return RunOrchestrationState{}, fmt.Errorf("query run orchestration state: %w", err)
	}

	return state, nil
}

func (r *Repository) UpdateRunLifecycle(ctx context.Context, input UpdateRunLifecycleInput) error {
	if strings.TrimSpace(input.RunID) == "" {
		return errors.New("run_id is required")
	}
	if strings.TrimSpace(input.Status) == "" {
		return errors.New("status is required")
	}

	resultSummaryJSON, err := marshalJSONObject(input.ResultSummary)
	if err != nil {
		return err
	}

	commandTag, err := r.pool.Exec(
		ctx,
		`UPDATE controller_runs
		SET status = $2::controller_run_status,
			expected_node_count = COALESCE($3, expected_node_count),
			selected_node_count = COALESCE($4, selected_node_count),
			scheduled_at = COALESCE($5, scheduled_at),
			started_at = COALESCE($6, started_at),
			finished_at = COALESCE($7, finished_at),
			start_command_sent_at = COALESCE($8, start_command_sent_at),
			ready_timeout_seconds = COALESCE($9, ready_timeout_seconds),
			result_summary = CASE
				WHEN $10::jsonb = '{}'::jsonb THEN result_summary
				ELSE $10::jsonb
			END,
			updated_at = NOW()
		WHERE id = $1::uuid`,
		input.RunID,
		input.Status,
		input.ExpectedNodeCount,
		input.SelectedNodeCount,
		input.ScheduledAt,
		input.StartedAt,
		input.FinishedAt,
		input.StartCommandSentAt,
		input.ReadyTimeoutSeconds,
		resultSummaryJSON,
	)
	if err != nil {
		return fmt.Errorf("update run lifecycle: %w", err)
	}
	if commandTag.RowsAffected() == 0 {
		return ErrRunNotFound
	}

	return nil
}

func (r *Repository) ListNodes(ctx context.Context, options ListNodesOptions) ([]NodeRecord, error) {
	limit := options.Limit
	if limit <= 0 {
		limit = 100
	}

	rows, err := r.pool.Query(
		ctx,
		`SELECT
			node_key,
			COALESCE(display_name, ''),
			COALESCE(advertised_addr, ''),
			last_heartbeat_at,
			COALESCE(last_heartbeat_status, ''),
			metadata
		FROM controller_nodes
		ORDER BY COALESCE(last_heartbeat_at, created_at) DESC
		LIMIT $1`,
		limit,
	)
	if err != nil {
		return nil, fmt.Errorf("list nodes: %w", err)
	}
	defer rows.Close()

	nodes := make([]NodeRecord, 0, limit)
	for rows.Next() {
		var node NodeRecord
		var metadataJSON []byte
		if err := rows.Scan(
			&node.NodeKey,
			&node.DisplayName,
			&node.AdvertisedAddr,
			&node.LastHeartbeatAt,
			&node.LastHeartbeatStatus,
			&metadataJSON,
		); err != nil {
			return nil, fmt.Errorf("scan node: %w", err)
		}
		node.Metadata, err = unmarshalJSONObject(metadataJSON)
		if err != nil {
			return nil, fmt.Errorf("decode node metadata: %w", err)
		}
		nodes = append(nodes, node)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate nodes: %w", err)
	}

	return nodes, nil
}

func (r *Repository) ListRunParticipants(ctx context.Context, runID string) ([]ParticipantRecord, error) {
	rows, err := r.pool.Query(
		ctx,
		`SELECT
			p.run_id::text,
			n.node_key,
			COALESCE(n.display_name, ''),
			COALESCE(n.advertised_addr, ''),
			p.included,
			p.assignment_version,
			p.current_state::text,
			p.current_attempt,
			p.last_heartbeat_at,
			p.last_error,
			p.assignment_metadata,
			p.last_state_changed_at
		FROM controller_run_participants p
		INNER JOIN controller_nodes n ON n.id = p.node_id
		WHERE p.run_id = $1::uuid
		ORDER BY n.node_key`,
		runID,
	)
	if err != nil {
		return nil, fmt.Errorf("list run participants: %w", err)
	}
	defer rows.Close()

	var participants []ParticipantRecord
	for rows.Next() {
		var participant ParticipantRecord
		var metadataJSON []byte
		if err := rows.Scan(
			&participant.RunID,
			&participant.NodeKey,
			&participant.DisplayName,
			&participant.AdvertisedAddr,
			&participant.Included,
			&participant.AssignmentVersion,
			&participant.CurrentState,
			&participant.CurrentAttempt,
			&participant.LastHeartbeatAt,
			&participant.LastError,
			&metadataJSON,
			&participant.LastStateChangedAt,
		); err != nil {
			return nil, fmt.Errorf("scan participant: %w", err)
		}
		participant.AssignmentMetadata, err = unmarshalJSONObject(metadataJSON)
		if err != nil {
			return nil, fmt.Errorf("decode participant assignment metadata: %w", err)
		}
		participants = append(participants, participant)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate participants: %w", err)
	}

	return participants, nil
}

func (r *Repository) RegisterNodeHeartbeat(ctx context.Context, input NodeHeartbeatInput) error {
	if strings.TrimSpace(input.NodeKey) == "" {
		return errors.New("node_key is required")
	}

	metadataJSON, err := marshalJSONObject(input.Metadata)
	if err != nil {
		return err
	}
	payloadJSON, err := marshalJSONObject(input.Payload)
	if err != nil {
		return err
	}

	heartbeatAt := input.HeartbeatAt
	if heartbeatAt.IsZero() {
		heartbeatAt = time.Now().UTC()
	}

	tx, err := r.pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return fmt.Errorf("begin transaction: %w", err)
	}
	defer rollbackUnlessCommitted(ctx, tx)

	var nodeID string
	err = tx.QueryRow(
		ctx,
		`INSERT INTO controller_nodes (
			node_key,
			display_name,
			advertised_addr,
			metadata,
			last_heartbeat_at,
			last_heartbeat_status
		)
		VALUES ($1, $2, $3, $4::jsonb, $5, $6)
		ON CONFLICT (node_key) DO UPDATE
		SET display_name = COALESCE(NULLIF(EXCLUDED.display_name, ''), controller_nodes.display_name),
			advertised_addr = COALESCE(NULLIF(EXCLUDED.advertised_addr, ''), controller_nodes.advertised_addr),
			metadata = EXCLUDED.metadata,
			last_heartbeat_at = EXCLUDED.last_heartbeat_at,
			last_heartbeat_status = EXCLUDED.last_heartbeat_status,
			updated_at = NOW()
		RETURNING id::text`,
		input.NodeKey,
		nullableString(input.DisplayName),
		nullableString(input.AdvertisedAddr),
		metadataJSON,
		heartbeatAt,
		nullableString(input.Status),
	).Scan(&nodeID)
	if err != nil {
		return fmt.Errorf("upsert node heartbeat state: %w", err)
	}

	_, err = tx.Exec(
		ctx,
		`INSERT INTO controller_node_heartbeats (
			node_id,
			heartbeat_at,
			status,
			source_ip,
			payload
		)
		VALUES ($1::uuid, $2, $3, NULLIF($4, '')::inet, $5::jsonb)`,
		nodeID,
		heartbeatAt,
		nullableString(input.Status),
		input.SourceIP,
		payloadJSON,
	)
	if err != nil {
		return fmt.Errorf("insert node heartbeat history: %w", err)
	}

	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit heartbeat transaction: %w", err)
	}

	return nil
}

func (r *Repository) UpsertParticipantState(ctx context.Context, input ParticipantStateInput) error {
	if strings.TrimSpace(input.RunID) == "" {
		return errors.New("run_id is required")
	}
	if strings.TrimSpace(input.NodeKey) == "" {
		return errors.New("node_key is required")
	}
	if strings.TrimSpace(input.CurrentState) == "" {
		return errors.New("current_state is required")
	}

	metadataJSON, err := marshalJSONObject(input.AssignmentMetadata)
	if err != nil {
		return err
	}
	detailsJSON, err := marshalJSONObject(input.TransitionDetails)
	if err != nil {
		return err
	}

	transitionAt := input.TransitionTimestamp
	if transitionAt.IsZero() {
		transitionAt = time.Now().UTC()
	}

	if input.AssignmentVersion <= 0 {
		input.AssignmentVersion = 1
	}
	if input.CurrentAttempt <= 0 {
		input.CurrentAttempt = 1
	}
	if strings.TrimSpace(input.TransitionSource) == "" {
		input.TransitionSource = "controller"
	}

	tx, err := r.pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return fmt.Errorf("begin transaction: %w", err)
	}
	defer rollbackUnlessCommitted(ctx, tx)

	var nodeID string
	err = tx.QueryRow(
		ctx,
		`INSERT INTO controller_nodes (
			node_key,
			display_name,
			advertised_addr,
			metadata
		)
		VALUES ($1, $2, $3, '{}'::jsonb)
		ON CONFLICT (node_key) DO UPDATE
		SET display_name = COALESCE(NULLIF(EXCLUDED.display_name, ''), controller_nodes.display_name),
			advertised_addr = COALESCE(NULLIF(EXCLUDED.advertised_addr, ''), controller_nodes.advertised_addr),
			updated_at = NOW()
		RETURNING id::text`,
		input.NodeKey,
		nullableString(input.DisplayName),
		nullableString(input.AdvertisedAddr),
	).Scan(&nodeID)
	if err != nil {
		return fmt.Errorf("upsert node before participant state: %w", err)
	}

	var previousState *string
	err = tx.QueryRow(
		ctx,
		`SELECT current_state::text
		FROM controller_run_participants
		WHERE run_id = $1::uuid AND node_id = $2::uuid`,
		input.RunID,
		nodeID,
	).Scan(&previousState)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return fmt.Errorf("query previous participant state: %w", err)
	}

	var participantID string
	err = tx.QueryRow(
		ctx,
		`INSERT INTO controller_run_participants (
			run_id,
			node_id,
			included,
			assignment_version,
			assigned_weight,
			exclusion_reason,
			current_state,
			current_attempt,
			last_state_changed_at,
			last_heartbeat_at,
			last_error,
			assignment_metadata
		)
		VALUES (
			$1::uuid,
			$2::uuid,
			$3,
			$4,
			$5,
			$6,
			$7::controller_node_state,
			$8,
			$9,
			$10,
			$11,
			$12::jsonb
		)
		ON CONFLICT (run_id, node_id) DO UPDATE
		SET included = EXCLUDED.included,
			assignment_version = EXCLUDED.assignment_version,
			assigned_weight = EXCLUDED.assigned_weight,
			exclusion_reason = EXCLUDED.exclusion_reason,
			current_state = EXCLUDED.current_state,
			current_attempt = EXCLUDED.current_attempt,
			last_state_changed_at = EXCLUDED.last_state_changed_at,
			last_heartbeat_at = COALESCE(EXCLUDED.last_heartbeat_at, controller_run_participants.last_heartbeat_at),
			last_error = EXCLUDED.last_error,
			assignment_metadata = EXCLUDED.assignment_metadata,
			updated_at = NOW()
		RETURNING id::text`,
		input.RunID,
		nodeID,
		input.Included,
		input.AssignmentVersion,
		input.AssignedWeight,
		input.ExclusionReason,
		input.CurrentState,
		input.CurrentAttempt,
		transitionAt,
		input.LastHeartbeatAt,
		input.LastError,
		metadataJSON,
	).Scan(&participantID)
	if err != nil {
		return fmt.Errorf("upsert participant state: %w", err)
	}

	_, err = tx.Exec(
		ctx,
		`INSERT INTO controller_run_state_history (
			participant_id,
			run_id,
			node_id,
			from_state,
			to_state,
			attempt_no,
			transition_at,
			reason,
			source,
			details
		)
		VALUES (
			$1::uuid,
			$2::uuid,
			$3::uuid,
			$4::controller_node_state,
			$5::controller_node_state,
			$6,
			$7,
			$8,
			$9,
			$10::jsonb
		)`,
		participantID,
		input.RunID,
		nodeID,
		previousState,
		input.CurrentState,
		input.CurrentAttempt,
		transitionAt,
		input.TransitionReason,
		input.TransitionSource,
		detailsJSON,
	)
	if err != nil {
		return fmt.Errorf("insert participant state history: %w", err)
	}

	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit participant transaction: %w", err)
	}

	return nil
}

func (r *Repository) SaveRunResult(ctx context.Context, input RunResultInput) error {
	if strings.TrimSpace(input.RunID) == "" {
		return errors.New("run_id is required")
	}
	if strings.TrimSpace(input.FinalStatus) == "" {
		return errors.New("final_status is required")
	}

	summaryJSON, err := marshalJSONObject(input.Summary)
	if err != nil {
		return err
	}
	artifactsJSON, err := marshalJSONObject(input.Artifacts)
	if err != nil {
		return err
	}

	tx, err := r.pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return fmt.Errorf("begin transaction: %w", err)
	}
	defer rollbackUnlessCommitted(ctx, tx)

	_, err = tx.Exec(
		ctx,
		`INSERT INTO controller_run_results (
			run_id,
			final_status,
			total_requests,
			successful_requests,
			failed_requests,
			summary,
			artifacts,
			completed_at
		)
		VALUES ($1::uuid, $2::controller_run_status, $3, $4, $5, $6::jsonb, $7::jsonb, $8)
		ON CONFLICT (run_id) DO UPDATE
		SET final_status = EXCLUDED.final_status,
			total_requests = EXCLUDED.total_requests,
			successful_requests = EXCLUDED.successful_requests,
			failed_requests = EXCLUDED.failed_requests,
			summary = EXCLUDED.summary,
			artifacts = EXCLUDED.artifacts,
			completed_at = EXCLUDED.completed_at,
			updated_at = NOW()`,
		input.RunID,
		input.FinalStatus,
		input.TotalRequests,
		input.SuccessfulRequests,
		input.FailedRequests,
		summaryJSON,
		artifactsJSON,
		input.CompletedAt,
	)
	if err != nil {
		return fmt.Errorf("upsert run result: %w", err)
	}

	_, err = tx.Exec(
		ctx,
		`UPDATE controller_runs
		SET status = $2::controller_run_status,
			result_summary = $3::jsonb,
			finished_at = COALESCE($4, finished_at),
			updated_at = NOW()
		WHERE id = $1::uuid`,
		input.RunID,
		input.FinalStatus,
		summaryJSON,
		input.CompletedAt,
	)
	if err != nil {
		return fmt.Errorf("update run with result summary: %w", err)
	}

	for _, nodeResult := range input.NodeResults {
		err := r.upsertNodeRunResult(ctx, tx, input.RunID, nodeResult)
		if err != nil {
			return err
		}
	}

	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit run result transaction: %w", err)
	}

	return nil
}

func (r *Repository) upsertNodeRunResult(ctx context.Context, tx pgx.Tx, runID string, input NodeRunResultInput) error {
	if strings.TrimSpace(input.NodeKey) == "" {
		return errors.New("node_result.node_key is required")
	}

	summaryJSON, err := marshalJSONObject(input.Summary)
	if err != nil {
		return err
	}
	artifactsJSON, err := marshalJSONObject(input.Artifacts)
	if err != nil {
		return err
	}

	var nodeID string
	err = tx.QueryRow(
		ctx,
		`INSERT INTO controller_nodes (
			node_key,
			display_name,
			advertised_addr,
			metadata
		)
		VALUES ($1, $2, $3, '{}'::jsonb)
		ON CONFLICT (node_key) DO UPDATE
		SET display_name = COALESCE(NULLIF(EXCLUDED.display_name, ''), controller_nodes.display_name),
			advertised_addr = COALESCE(NULLIF(EXCLUDED.advertised_addr, ''), controller_nodes.advertised_addr),
			updated_at = NOW()
		RETURNING id::text`,
		input.NodeKey,
		nullableString(input.DisplayName),
		nullableString(input.AdvertisedAddr),
	).Scan(&nodeID)
	if err != nil {
		return fmt.Errorf("upsert node for node result: %w", err)
	}

	var participantID string
	err = tx.QueryRow(
		ctx,
		`SELECT id::text
		FROM controller_run_participants
		WHERE run_id = $1::uuid AND node_id = $2::uuid`,
		runID,
		nodeID,
	).Scan(&participantID)
	if err != nil {
		return fmt.Errorf("lookup participant for node result: %w", err)
	}

	_, err = tx.Exec(
		ctx,
		`INSERT INTO controller_node_run_results (
			participant_id,
			run_id,
			node_id,
			final_state,
			total_requests,
			successful_requests,
			failed_requests,
			summary,
			artifacts,
			report_location,
			completed_at
		)
		VALUES (
			$1::uuid,
			$2::uuid,
			$3::uuid,
			$4::controller_node_state,
			$5,
			$6,
			$7,
			$8::jsonb,
			$9::jsonb,
			$10,
			$11
		)
		ON CONFLICT (participant_id) DO UPDATE
		SET final_state = EXCLUDED.final_state,
			total_requests = EXCLUDED.total_requests,
			successful_requests = EXCLUDED.successful_requests,
			failed_requests = EXCLUDED.failed_requests,
			summary = EXCLUDED.summary,
			artifacts = EXCLUDED.artifacts,
			report_location = EXCLUDED.report_location,
			completed_at = EXCLUDED.completed_at,
			updated_at = NOW()`,
		participantID,
		runID,
		nodeID,
		input.FinalState,
		input.TotalRequests,
		input.SuccessfulRequests,
		input.FailedRequests,
		summaryJSON,
		artifactsJSON,
		input.ReportLocation,
		input.CompletedAt,
	)
	if err != nil {
		return fmt.Errorf("upsert node run result: %w", err)
	}

	return nil
}

func marshalJSONObject(v map[string]any) ([]byte, error) {
	if len(v) == 0 {
		return []byte("{}"), nil
	}

	b, err := json.Marshal(v)
	if err != nil {
		return nil, fmt.Errorf("marshal json object: %w", err)
	}

	return b, nil
}

func unmarshalJSONObject(data []byte) (map[string]any, error) {
	if len(data) == 0 {
		return map[string]any{}, nil
	}

	var value map[string]any
	if err := json.Unmarshal(data, &value); err != nil {
		return nil, err
	}
	if value == nil {
		return map[string]any{}, nil
	}

	return value, nil
}

func decodeJSONObject(raw []byte) (controllerapi.JsonObject, error) {
	if len(raw) == 0 {
		return controllerapi.JsonObject{}, nil
	}

	var result controllerapi.JsonObject
	if err := json.Unmarshal(raw, &result); err != nil {
		return nil, err
	}
	if result == nil {
		return controllerapi.JsonObject{}, nil
	}

	return result, nil
}

func extractLoadProfileType(loadProfile controllerapi.LoadProfile) (string, error) {
	raw, err := json.Marshal(loadProfile)
	if err != nil {
		return "", err
	}

	var probe struct {
		ProfileType string `json:"profileType"`
	}
	if err := json.Unmarshal(raw, &probe); err != nil {
		return "", err
	}
	if probe.ProfileType == "" {
		return "", errors.New("profileType is required")
	}
	return probe.ProfileType, nil
}

func rollbackUnlessCommitted(ctx context.Context, tx pgx.Tx) {
	_ = tx.Rollback(ctx)
}

func nullableString(v string) *string {
	if strings.TrimSpace(v) == "" {
		return nil
	}
	return &v
}
