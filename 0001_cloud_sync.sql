CREATE TABLE IF NOT EXISTS cloud_state (
  google_sub TEXT PRIMARY KEY NOT NULL,
  owner_email TEXT NOT NULL,
  payload_json TEXT NOT NULL,
  version INTEGER NOT NULL DEFAULT 1,
  updated_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_cloud_state_updated_at ON cloud_state(updated_at);
