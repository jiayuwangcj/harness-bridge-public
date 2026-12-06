# hb.conversation-card.v1

Optional authenticated frontend endpoint `POST /v1/conversation/cards`.
Independent of task scheduling transport, provider, or optional Hub. Go types:
`pkg/protocol/cards.go`; ports: `pkg/port/cards.go`.

The private request contains `version`, stable host-generated `id`, `parent`,
`attempt`, full `origin`, `action` (`send`, `update`, `status`), optional `handle`
and structured `card`. `send` requires card and forbids handle; `update` requires
card and handle; `status` requires handle and forbids card. Mutation IDs derive
from parent task, attempt and tool call identity. A handle references the initial
send; an operation ID can query a specific mutation. No raw recipient/platform
message IDs, account selectors, credentials or raw card JSON are model inputs.

`card` has required `text`, optional `title` and up to three `buttons` with `text`
and HTTPS `url`. No callback payloads. Limits and rendering are frontend validated.

Response: `version`, `operation`, `handle`, `state`, optional stable `error_code`.
States: `sending`, `delivered`, `rejected`, `unknown`. `delivered` confirms only the
platform API. Querying a send handle returns its latest mutation so an uncertain
update cannot be concealed by an earlier successful send. Querying an update
operation ID returns that operation. Private platform message IDs remain in the
frontend journal.

Bearer authentication and exact configured Origin plus real parent/attempt checks
are mandatory. New mutations require an active nondelegated parent. Status reads
and identical previously recorded mutations remain available after completion.
Mutation limit is 12 per parent; each card's updates are serialized. Unauthorized
scope returns 403; malformed input 400; unknown handle 404; conflicting identity,
payload, inactive parent or unresolved update 409. Infrastructure errors return
503 without raw platform diagnostics. JSON rejects unknown fields and trailing
values. TLS is required except explicitly trusted HTTP deployments.

Persist `sending` before I/O; save delivered/rejected/unknown separately from model
task completion. Same ID and payload reads existing evidence, never resends. Same
ID with a changed payload conflicts. Interrupted sending becomes unknown on
restart. Neither HTTP redirects nor SDK token refresh/dial retry may resubmit a
mutation. An uncertain result requires querying the original operation and human
reconciliation; do not run another model/tool action to repair it automatically.

See [configuration and implementation](../docs/CONVERSATION_CARDS.md).
