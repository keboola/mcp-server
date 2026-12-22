# RFC: exchange the caller's credential once, then send only the assertion

Linear: [DMD-3510](https://linear.app/keboola/issue/DMD-3510)

## Problem

The server sends the caller's credential to every service it calls, and exchanges a programmatic token for a
legacy Storage token for jobs-queue, AI-service and sync-actions. Any of those services, or anything that reads
their traffic, holds a credential that is valid on the whole platform. The platform's authorization RFC
(decisions D97 and D100) forbids that: a service where a request enters shows the credential to Connection once
and sends only a short-lived assertion bound to one project.

## Required behavior

Behind `KEBOOLA_MCP_ASSERTION_ENABLED` (deployment level, off unless set). Off: nothing changes. On:

* The credential (session, PAT, OAuth session token or Storage token) goes only to Connection: to
  `POST /manage/internal/auth-bridge/assertions/exchange` with the purpose `mcpServer`, and to the `/v1/auth`
  endpoints this server already uses for scoping, which refuse assertions.
* Every other authenticated request carries `Authorization: Bearer kbc_txn_...`, `X-KBC-ProjectId` and this
  server's `X-Kubernetes-Authorization`. Calls to the encryption service carry no credential, as before.
* A read-only scope exchanges its read-only scoped token, never the writable parent. Without such a token one
  is minted; when that fails, nothing is sent. One exception: `get_accessible_projects` lists what the login
  reaches, so it exchanges the login's own credential for a `tokens/verify` of each project.
* A Kai conversation's stored scope keeps no token and Connection limits how many tokens a person may be issued,
  so the minted read-only token is reused for its lifetime by the same conversation, caller credential and
  projects. It is dropped when the stored scope changes or the token is refused as expired or revoked. A writable
  token is never held. It is held in process memory, so each replica and each renewed caller credential mints
  once. A mint refused by the issuance limit says so and sends nothing.
* A failed exchange ends the call, after a short retry when the connection failed or dropped or Connection answered 502 to
  504. There is no fallback to the credential or to another identity.
* A Kai scope that cannot be read back refuses every tool but `get_accessible_projects` and
  `set_project_scope`; a listing and the preview route send nothing. `tools/list` reads the scope too, and
  mints the read-only token of a read-only one. A listing whose client may send nothing keeps the semantic
  tools: it cannot tell whether there are models.
* A personal access token in a Kai conversation: introspection refuses it, so its person is the `userId` of its
  own exchange, and the token goes to no service. Without a person, read tools run and write tools are refused.
* Requests waiting for an exchange that fails get that failure; a later request tries again.
* The preview route takes the project from the confirmed scope and refuses one outside it. It does not see a
  scope carried only in `scope_token`: such a preview exchanges the caller's credential on a read-only client.
* Step-up requests name their one right in `X-KBC-Service-Scope` (`storage:config:create`,
  `storage:workspace:create`, `storage:events:create`). No other request carries the header.
* The end user's address goes to the exchange only when the deployment declares its proxies
  (`oauth_trusted_proxy_hops`).

## Design

* `clients/assertion.py`: the exchanger (server lifetime, no credential kept), the broker (one incoming request,
  the only holder of assertions, so callers never share one) and an `httpx.Auth` that puts the current assertion
  on each request. Resolving per request covers polling that outlasts the 300 s of an assertion.
* `scope.exchange_grant` is the one place that chooses which credential is exchanged.
* With the switch on, `KeboolaClient` cannot be built without a grant, so a caller that loses it fails instead
  of sending the credential.
* The server refuses to start with the switch on and no ServiceAccount token or stack URL.

A renewal exchanges the credential again rather than the previous assertion: the entry service holds the
credential for the request anyway, Connection re-reads it either way, and there is no chain limit to hit.

## Before switching on

* Connection serves the exchange and the receiving services accept assertions.
* The two ServiceAccounts hold `internal:auth-bridge:assertion-exchange-credential` and
  `storage:assertion:act`, plus the step-up scopes above.
* Under an assertion Connection refuses to create a Storage token, so `create_oauth_url` refuses the call and
  sends the user to the Keboola UI.
* Work that stores a credential for later (a job, a data app with Kai) needs its own support in the receiving
  service.

## Follow-up

* Connection lets this server get the token of the OAuth wizard under an assertion, for that one purpose, and
  `create_oauth_url` works again.

## Out of scope

Removing the `resolve-storage-token` scope from the stack wiring, and the legacy exchange code with it.
