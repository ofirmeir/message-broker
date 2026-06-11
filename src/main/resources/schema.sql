-- SQLite schema for simple message broker
PRAGMA journal_mode=WAL;
PRAGMA synchronous=NORMAL;

CREATE TABLE IF NOT EXISTS messages (
  id TEXT PRIMARY KEY,
  from_client TEXT NOT NULL,
  to_client TEXT NOT NULL,
  seq INTEGER,
  body TEXT,
  state TEXT NOT NULL DEFAULT 'queued', -- queued, in_flight, delivered
  locked_by TEXT,
  locked_at INTEGER,
  attempts INTEGER DEFAULT 0,
  created_at INTEGER NOT NULL,
  updated_at INTEGER
);

CREATE INDEX IF NOT EXISTS idx_messages_to_state_created ON messages (to_client, state, created_at);

CREATE TABLE IF NOT EXISTS delivered_log (
  id TEXT PRIMARY KEY,
  to_client TEXT,
  delivered_at INTEGER,
  delivered_by TEXT
);

CREATE TABLE IF NOT EXISTS clients (
  client_id TEXT PRIMARY KEY,
  last_seen INTEGER,
  available INTEGER DEFAULT 0
);

-- Outbox holds messages pending delivery. message_id is FK to messages.id
CREATE TABLE IF NOT EXISTS outbox (
  id TEXT PRIMARY KEY, -- same as message id
  message_id TEXT NOT NULL,
  to_client TEXT NOT NULL,
  state TEXT NOT NULL DEFAULT 'pending', -- pending, in_flight, delivered
  locked_by TEXT,
  locked_at INTEGER,
  attempts INTEGER DEFAULT 0,
  created_at INTEGER NOT NULL,
  delivered_at INTEGER
);

CREATE INDEX IF NOT EXISTS idx_outbox_to_state_created ON outbox (to_client, state, created_at);




