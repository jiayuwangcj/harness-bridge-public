CREATE TABLE IF NOT EXISTS hb_schema (version INTEGER PRIMARY KEY);
INSERT INTO hb_schema(version) VALUES (1) ON CONFLICT DO NOTHING;
CREATE TABLE IF NOT EXISTS hb_clock (id INTEGER PRIMARY KEY CHECK (id=1), revision BIGINT NOT NULL);
INSERT INTO hb_clock(id,revision) VALUES (1,0) ON CONFLICT DO NOTHING;
CREATE TABLE IF NOT EXISTS hb_nodes (
 id TEXT PRIMARY KEY, epoch BIGINT NOT NULL, incarnation TEXT NOT NULL, seen TEXT NOT NULL, data TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS hb_pools (id TEXT PRIMARY KEY, capacity BIGINT NOT NULL CHECK(capacity>0));
CREATE TABLE IF NOT EXISTS hb_node_scan (node_id TEXT PRIMARY KEY REFERENCES hb_nodes(id), cursor BIGINT NOT NULL DEFAULT 0);
CREATE TABLE IF NOT EXISTS hb_sessions (id TEXT PRIMARY KEY, workspace_resource TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS hb_tasks (
 id TEXT PRIMARY KEY, attempt TEXT NOT NULL UNIQUE, owner TEXT NOT NULL, submitter TEXT NOT NULL,
 request_key TEXT NOT NULL UNIQUE, fingerprint TEXT NOT NULL, ordinal BIGINT NOT NULL UNIQUE,
 node_id TEXT NOT NULL REFERENCES hb_nodes(id), state TEXT NOT NULL,
 session_key TEXT NOT NULL, event_seq BIGINT NOT NULL DEFAULT 0, data TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS hb_tasks_node_state ON hb_tasks(node_id,state,ordinal);
CREATE INDEX IF NOT EXISTS hb_tasks_outstanding ON hb_tasks(node_id,session_key) WHERE state NOT IN ('succeeded','failed','cancelled');
CREATE INDEX IF NOT EXISTS hb_tasks_session ON hb_tasks(session_key,ordinal);
CREATE TABLE IF NOT EXISTS hb_claims (
 task_id TEXT NOT NULL REFERENCES hb_tasks(id), pool_id TEXT NOT NULL REFERENCES hb_pools(id),
 units BIGINT NOT NULL CHECK(units>0), PRIMARY KEY(task_id,pool_id)
);
CREATE TABLE IF NOT EXISTS hb_events (
 task_id TEXT NOT NULL REFERENCES hb_tasks(id), sequence BIGINT NOT NULL CHECK(sequence>0),
 fingerprint TEXT NOT NULL, data TEXT NOT NULL, PRIMARY KEY(task_id,sequence)
);
CREATE TABLE IF NOT EXISTS hb_controls (
 task_id TEXT NOT NULL REFERENCES hb_tasks(id), id TEXT NOT NULL, fingerprint TEXT NOT NULL,
 status TEXT NOT NULL, data TEXT NOT NULL, PRIMARY KEY(task_id,id)
);
CREATE TABLE IF NOT EXISTS hb_deliveries (
 id TEXT PRIMARY KEY, task_id TEXT NOT NULL UNIQUE REFERENCES hb_tasks(id), owner TEXT NOT NULL,
 frontend TEXT NOT NULL, ordinal BIGINT NOT NULL, acked INTEGER NOT NULL DEFAULT 0, data TEXT NOT NULL
);
