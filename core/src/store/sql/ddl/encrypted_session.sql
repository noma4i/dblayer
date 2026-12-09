CREATE TABLE IF NOT EXISTS encrypted_session (
  id INTEGER PRIMARY KEY CHECK (id = 1),
  credential_digest TEXT NOT NULL,
  sequence INTEGER NOT NULL,
  pending_authentication INTEGER NOT NULL DEFAULT 0 CHECK (pending_authentication IN (0, 1))
) STRICT
