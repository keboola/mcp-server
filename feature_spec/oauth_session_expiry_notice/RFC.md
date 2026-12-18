# RFC: Notice before an OAuth connector's Keboola session ends

Linear: [DMD-3638](https://linear.app/keboola/issue/DMD-3638)

## Problem

A client connected to the hosted server through OAuth (claude.ai connectors, Claude Code routines, Cursor, ChatGPT) holds an
opaque token pair that never expires on the client side. Behind it sits a Keboola programmatic session whose refresh token
has a fixed ceiling set by Connection (`AUTH_SESSION_REFRESH_TOKEN_LIFETIME_SECONDS`, 30 days by default). Refresh rotates the
tokens but never extends the ceiling, so after that time Connection answers the refresh with 401, the server revokes the
session and the client gets a bare 401 `Authentication required`.

For an interactive user this means one confusing re-login. For a scheduled workflow nobody watches, it means the workflow
stops without a visible reason (see https://github.com/anthropics/claude-code/issues/58130 for the client side of it).

## Required Behavior

| Situation | Behavior |
|---|---|
| A tool call succeeds while the session ends within the warning window (default 7 days, `KBC_OAUTH_SESSION_EXPIRY_WARNING_DAYS`, `0` = off) | The result gets one extra text block naming the end date and asking to reconnect the connector. `structured_content` is untouched. |
| The date is not known (session created before this change, lookup failed) | No notice. |
| A request presents a bearer token that is rejected (unknown, revoked, ended session) | Still HTTP 401 with `WWW-Authenticate` (this is what makes an MCP client restart OAuth), but `error_description` says the Keboola session has ended and the connector must be reconnected. A request with no token keeps the SDK text. |
| The OAuth refresh grant finds the session ended | `invalid_grant` with the same reconnect text. |

Out of scope: accepting a PAT or Storage token as a bearer on the hosted endpoint (separate follow-up), changing the 30-day
ceiling, any change in Connection.

## Resolution Strategy

- Connection's refresh and introspection responses do not carry the ceiling; `GET /v1/auth/sessions` does
  (`refreshTokenExpiresAt` of the entry with `isCurrent: true`, no Manage access needed). `auth_login.fetch_refresh_expiry`
  reads it, following `links.next` for at most five pages of 200.
- The lookup runs once per session, right after the OAuth code exchange (`exchange_authorization_code`), because every call to
  that endpoint is audited by Connection and the value never changes. Sessions created earlier have it filled at their next
  Keboola token refresh (`load_access_token`), at most once an hour.
- The value is stored in the new nullable column `oauth_sessions.kbc_refresh_expires_at` (migration `0008`), exposed as
  `OAuthSession.kbc_refresh_expires_at` and carried to the request on `ProxyAccessToken`.
- `mcp.SessionExpiryNoticeMiddleware` (outermost tool middleware) appends the notice to `ToolResult.content`.
- `oauth.ExpiredSessionMiddleware` rewrites only the description of the SDK's generic `invalid_token` 401
  ("Authentication required") that answers a request with an `Authorization` header; a 401 with a specific description is
  untouched. Status, error code and the other challenge parameters stay, and the body is replaced once, at the last chunk of
  the original. The cause (ended vs revoked vs unknown) is not distinguishable at that point, so the text covers all.
- The migration job must run before the new code, as for every earlier migration.

## Scope

In: the items above, config field `oauth_session_expiry_warning_days`, tests. Out: Connection changes, other credential types.

## Testing / Verification

- Unit: `fetch_refresh_expiry` (first page, second page via `next`, not listed), recording at exchange and at refresh
  (including a failing lookup), notice middleware (within window, past ceiling, outside window, unknown date, disabled, not an
  OAuth session), 401 rewrite (rejected token, no token, other status), `invalid_grant` text, repository round trip.
- Manual: with a session whose `refreshTokenExpiresAt` is inside the window, a tool call returns the notice; with an expired
  session the 401 carries the reconnect description.
