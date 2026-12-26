CREATE TABLE IF NOT EXISTS workspaces (
  id TEXT PRIMARY KEY,
  name TEXT NOT NULL,
  domain TEXT NOT NULL,
  node_id TEXT NOT NULL,
  root_path TEXT NOT NULL,
  metadata_json TEXT NOT NULL,
  created_at TEXT NOT NULL,
  updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS runs (
  id TEXT PRIMARY KEY,
  workspace_id TEXT NOT NULL REFERENCES workspaces(id) ON DELETE CASCADE,
  title TEXT,
  status TEXT NOT NULL,
  metadata_json TEXT NOT NULL,
  created_at TEXT NOT NULL,
  updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS tasks (
  run_id TEXT NOT NULL REFERENCES runs(id) ON DELETE CASCADE,
  task_id TEXT NOT NULL,
  title TEXT,
  executor_kind TEXT NOT NULL,
  depends_on_json TEXT NOT NULL,
  target_json TEXT,
  input_json TEXT NOT NULL,
  gate_meta_json TEXT NOT NULL,
  status TEXT NOT NULL,
  assigned_node_id TEXT,
  current_dispatch_id TEXT,
  attempts INTEGER NOT NULL DEFAULT 0,
  max_retries INTEGER NOT NULL DEFAULT 0,
  summary TEXT,
  output_json TEXT,
  error TEXT,
  created_at TEXT NOT NULL,
  updated_at TEXT NOT NULL,
  PRIMARY KEY (run_id, task_id)
);

CREATE TABLE IF NOT EXISTS dispatches (
  id TEXT PRIMARY KEY,
  run_id TEXT NOT NULL,
  task_id TEXT NOT NULL,
  node_id TEXT NOT NULL,
  attempt INTEGER NOT NULL,
  status TEXT NOT NULL,
  started_at TEXT NOT NULL,
  finished_at TEXT
);

CREATE TABLE IF NOT EXISTS gates (
  id TEXT PRIMARY KEY,
  run_id TEXT NOT NULL REFERENCES runs(id) ON DELETE CASCADE,
  task_id TEXT NOT NULL,
  phase TEXT NOT NULL,
  prompt TEXT NOT NULL,
  status TEXT NOT NULL,
  feedback TEXT,
  resolved_by TEXT,
  created_at TEXT NOT NULL,
  resolved_at TEXT
);

CREATE TABLE IF NOT EXISTS artifacts (
  id TEXT PRIMARY KEY,
  workspace_id TEXT NOT NULL,
  run_id TEXT NOT NULL,
  task_id TEXT NOT NULL,
  dispatch_id TEXT NOT NULL,
  kind TEXT NOT NULL,
  mime_type TEXT NOT NULL,
  uri TEXT NOT NULL,
  size_bytes INTEGER,
  sha256 TEXT,
  parent_artifact_id TEXT,
  metadata_json TEXT NOT NULL,
  created_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS artifact_annotations (
  id TEXT PRIMARY KEY,
  artifact_id TEXT NOT NULL REFERENCES artifacts(id) ON DELETE CASCADE,
  author TEXT NOT NULL,
  anchor_json TEXT NOT NULL,
  comment TEXT NOT NULL,
  created_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS mailbox_messages (
  id TEXT PRIMARY KEY,
  run_id TEXT NOT NULL REFERENCES runs(id) ON DELETE CASCADE,
  sender TEXT NOT NULL,
  recipient TEXT NOT NULL,
  subject TEXT,
  body_json TEXT NOT NULL,
  created_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS events (
  seq INTEGER PRIMARY KEY AUTOINCREMENT,
  ts INTEGER NOT NULL,
  run_id TEXT,
  workspace_id TEXT,
  payload_json TEXT NOT NULL
);

INSERT INTO workspaces VALUES ('w','Demo','test','node','/demo','{}','2026-01-01','2026-01-01');
INSERT INTO runs VALUES ('r','w','Demo','succeeded','{}','2026-01-01','2026-01-02');
INSERT INTO tasks (run_id,task_id,executor_kind,depends_on_json,input_json,gate_meta_json,status,attempts,created_at,updated_at)
  VALUES ('r','t','mock','[]','{}','{"gateAfter":true}','succeeded',1,'2026-01-01','2026-01-02');
INSERT INTO dispatches VALUES ('d','r','t','node',1,'succeeded','2026-01-01','2026-01-02');
INSERT INTO gates VALUES ('g','r','t','after','Review','approved','OK','operator','2026-01-01','2026-01-02');
INSERT INTO artifacts VALUES ('a','w','r','t','d','text','text/plain','file:///demo/result',12,NULL,NULL,'{}','2026-01-01');
INSERT INTO artifact_annotations VALUES ('n','a','operator','{"type":"text-range","startLine":1,"endLine":2}','Looks good','2026-01-02');
INSERT INTO events VALUES (42,1000,'r','w','{"type":"run.created","runId":"r","workspaceId":"w"}');
