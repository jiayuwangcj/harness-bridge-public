# External Agent delegation: hb.delegate.v1

This optional API connects a host-bound Agent tool to a platform adapter. It is independent of Hub/node scheduling and does not grant external agents native session, filesystem, user credential or control access.

Every request requires the gateway's distinct bearer credential. Use HTTPS outside a deliberately configured private HTTP network. Unknown request fields, redirects and oversized bodies are rejected. Credentials, exact origins and peer identities stay in private host configuration/state.

- `POST /v1/delegations`: JSON `DelegationRequest` from `pkg/protocol/delegation.go`. The requester is a user Subject derived from the exact Origin. The gateway fetches the real parent task to check task ID, attempt, Origin, running state and absence of a delegated parent. Target aliases and complete origins must match the gateway's grants. The trigger message comes from the real parent, never from model arguments.
- `GET /v1/delegations/{id}`: observe an existing authorized handoff. A lost submit response is reconciled through this read, never by generating another request.
- `POST /v1/delegations/{id}/cancel`: stop local waiting. This does not cancel or prove the end of remote execution. Repeated cancellation is harmless; it cannot replace an observed reply.

The tool generates the 64-hex ID from the trusted parent task, attempt and native tool call ID. Identical submissions return the same durable observation; changed payloads under one ID conflict. Different aliases bound to the same peer cannot bypass an uncertain in-flight operation. v1 allows one external hop and a configured total call budget per parent attempt (default 4, maximum 20).

| State | Evidence |
| --- | --- |
| `queued` | Accepted locally; not yet sent |
| `sending` | Durable send ownership recorded; send may have reached the platform |
| `waiting` | Platform returned a message receipt; external execution is unconfirmed |
| `reply_received` | One correlated message from the configured peer was stored; its contents remain untrusted |
| `unknown` | Send outcome or timely reply is unconfirmed; no automatic resubmission |
| `cancelled` | Local waiting stopped; remote cancellation unconfirmed |
| `rejected` | Queue admission was withdrawn before sending (deadline, ended parent or revoked binding) |

The response is `DelegationStatus`: `id`, `state`, optional `text` and `error_code`. A peer reply does not claim successful remote model/tool execution. Errors contain stable classifications, without raw SDK causes or response bodies.

The SQLite journal is owned by the platform frontend's exclusive database connection. A process restart converts interrupted `sending` rows to `unknown`; `waiting` rows are observed, not resent. A matching reply before the original deadline may reconcile an uncertain send. Cancelled or expired requests are not revived by late messages. Reply message identities are consumed once and cannot satisfy another handoff.

The Feishu adapter currently requires an explicitly configured group thread. It sends one `post` with a structured `at` node and a stable UUID. Both the host and its HTTP transport prohibit resubmission, including the pinned SDK's internal token-error retry. A reply must come from the exact configured bot/app/tenant/chat/thread, explicitly mention this bot and begin (after the mention) with `[hb-result:<id>]`. v1 handles text and text-like post content; attachments are unsupported. It does not accept unsolicited bot messages as tasks, support peer-initiated jobs, arbitrary cross-agent chains, remote cancel/steer, or automatically create bots.

Implementations: `pkg/port/delegation.go`, `internal/delegation`, `internal/tool/delegate`, `internal/frontend/feishu/collaboration.go`. New transports implement the peer port; the coordinator has no platform-name branches.
