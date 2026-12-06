# Model catalogue contract — hb.models.v1

Optional `hb.agent.v1` management action `models` returns a platform-independent
directory. It does not start/resume an engineering turn or invoke a model.

```json
{
  "catalog_version": "hb.models.v1",
  "catalog_source": "native_catalog",
  "selection_available": true,
  "catalog_is_entitlement": false,
  "models": [
    {
      "id": "opaque-native-catalog-id",
      "model": "synthetic-model-v2",
      "displayName": "Synthetic Model V2",
      "isDefault": true,
      "defaultReasoningEffort": "medium",
      "supportedReasoningEfforts": [
        {"reasoningEffort": "medium"},
        {"reasoningEffort": "high"}
      ]
    }
  ]
}
```

`model` is the canonical execution identifier. `id` is an optional native
directory identifier. Display names and derived aliases do not grant access.
Model IDs must be unique; absent effort options do not imply support. The host
validates bounded entries before offering choices. An empty directory is valid.

`catalog_source=operator_configured_allowlist` identifies an administrator's
allowed models, rather than an authenticated upstream model catalogue. Entries
with `effort_source=runtime_configuration` describe accepted runtime settings;
the UI must distinguish these from provider-confirmed effective reasoning.
Neither catalogue source establishes account entitlement or remaining quota.

Action `model` retains existing next-turn semantics. A setting can include
optional `exact: true` alongside `model` and `effort`. This pins the canonical
model in a frozen offer and prohibits alias reinterpretation after catalogue
changes. Without `exact`, resolution uses the current advertised directory,
prefers literal IDs and rejects ambiguous names. It never guesses versions.

An entry may advertise `effort_family` to group canonical model variants with
distinct reasoning strengths. The model ID combines the family, a hyphen and
`defaultReasoningEffort`. For an unavailable strength or a removed variant in
an advertised family, selection uses the closest variant in that family by
the order `low`, `medium`, `high`, `xhigh`, `max`. Equal distances favor the
lower strength. The provider returns `next_model` with the selection it saved
and `adjusted_from` with the canonical request when it made this adjustment.

Mutation IDs and full origin/target/workspace/session scope are immutable.
Providers persist their response before reporting a saved setting, and check
existing mutation receipts before repeating catalogue reads. A lost response
can be inspected through a fresh read-only `model`/`status` call; delivery
recovery never repeats inference or a settings mutation.

The Feishu frontend freezes the canonical model request in private
`hb_feishu_model_intents`, before the provider call. Existing notice receipts
freeze menu text, action scope, UUID and expiry. Buttons cannot provide paths,
origins, provider names or arbitrary commands in their callback payload.

Legacy `models` envelopes without the catalogue version remain readable.
They do not advertise the new interactive-selection contract; new buttons are
offered only when version and `selection_available` are both present. Legacy
direct model operations retain their existing argument shape.
