-- Whether a lost membership has dropped projects from the confirmed scope of a session. While it is set, a write
-- names its project.
ALTER TABLE oauth_sessions ADD COLUMN scope_narrowed BOOLEAN NOT NULL DEFAULT FALSE;
