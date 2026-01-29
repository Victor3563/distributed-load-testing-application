BEGIN;

DROP TABLE IF EXISTS controller_node_run_results;
DROP TABLE IF EXISTS controller_run_results;
DROP TABLE IF EXISTS controller_run_state_history;
DROP TABLE IF EXISTS controller_run_participants;
DROP TABLE IF EXISTS controller_run_method_headers;
DROP TABLE IF EXISTS controller_run_method_query_parameters;
DROP TABLE IF EXISTS controller_run_methods;
DROP TABLE IF EXISTS controller_run_tasks;
DROP TABLE IF EXISTS controller_runs;
DROP TABLE IF EXISTS controller_node_heartbeats;
DROP TABLE IF EXISTS controller_nodes;

DROP TYPE IF EXISTS controller_node_state;
DROP TYPE IF EXISTS controller_run_status;

COMMIT;
