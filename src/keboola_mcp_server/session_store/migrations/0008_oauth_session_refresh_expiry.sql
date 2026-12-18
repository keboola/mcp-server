-- When Connection stops accepting the session's refresh token (its `refreshTokenExpiresAt`). The ceiling is fixed at
-- sign-in, so the server records it once and warns the client before it is reached. NULL for every session created
-- before this column, until the next Keboola token refresh of that session fills it.
ALTER TABLE oauth_sessions ADD COLUMN kbc_refresh_expires_at TIMESTAMPTZ;
