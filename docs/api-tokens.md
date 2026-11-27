---
title: API tokens
---

# API tokens

API tokens let a script, a CI job or a Flower-era tool call the REST API
without a browser session: `Authorization: Bearer cmk_...`. This page walks
through a token's life. The limits every token is held to (mandatory expiry,
role ceiling, owner binding, scopes, task allow-list, tenant binding) are
listed under [Security](security.md#api-tokens), the scope-to-route table is in
[Roles](roles.md#api-token-scopes), and the request and response fields are in
the [REST API reference](rest-api.md#api-tokens).

Tokens are managed through the API only, by an admin signed in with a
browser session or a host-app identity: a token cannot create, list, rotate
or revoke tokens, its own included.

## Decide what the token may do

Give each script its own token, with the least it needs:

| Use | Role | Scopes | `allowed_tasks` |
|---|---|---|---|
| A monitor that reads `/api/flower/...` | `viewer` | `flower:read` | none |
| A dashboard widget that reads run status | `viewer` | `tasks:read` | none |
| A CI job that starts the nightly reports | `operator` | `tasks:start`, `tasks:read` | `reports.*` |
| A cleanup job that cancels stuck imports | `operator` | `tasks:cancel`, `tasks:read` | none (cancel is not filtered by name) |
| A deploy script that edits schedules | `operator` | `schedules:write`, `tasks:read` | none |

- An empty scope list means everything the role allows. A token with scopes
  is refused on every route that declares none (users, alerts, queue purge,
  settings, retention, token management).
- `allowed_tasks` applies to start, retry and rerun, on top of
  `startable_tasks`. A name outside it is a `403`.
- The role is capped by `api_token_max_role` (default `operator`) and, on
  every request, by the owner's current role. An admin token needs
  `api_token_max_role="admin"` on purpose.

## Create it

```http
POST /api/tokens
{"name": "reports-ci", "role": "operator", "expires_at": "2026-12-31T00:00:00Z",
 "scopes": ["tasks:start", "tasks:read"], "allowed_tasks": ["reports.*"]}
```

`expires_at` is required and must fall within `api_token_max_days` (default
90) from now. The answer carries the secret in `token`, once: store it in the
script's secret store at once. Only a hash is kept, and `GET /api/tokens`
never shows it.

Each token name is unique (`409` otherwise), including revoked tokens, so a
replacement needs a new name; `ci-reports-2026q4` style names also tell you at
a glance which one a log line refers to.

## Use it

```shell
curl -H "Authorization: Bearer $CM_TOKEN" https://ops.example.test/celery/api/whoami
```

`GET /api/whoami` answers with the effective role, which is the place to check
that a demotion of the owner has reached the token. `last_used_at` in the
token list moves as the token is used (it is not rewritten on every request),
which tells you whether a token is still needed before you revoke it.

Bearer requests do not need the same-origin headers that cookie requests do.

## Rotate it

Rotation replaces the secret without a gap:

```http
POST /api/tokens/7/rotate
{"overlap_seconds": 3600}
```

1. Call rotate. The answer holds the new secret; the old one stays valid until
   `previous_valid_until` (`overlap_seconds`, default one hour, at most seven
   days).
2. Deploy the new secret to every place that uses the token.
3. Check `last_used_at` and your logs; once nothing sends the old secret,
   either let the overlap run out or rotate again with `overlap_seconds: 0`.

Rotation keeps the token's expiry. Pass a new `expires_at` (within
`api_token_max_days` from now) to extend it; a token that has already expired
can be rotated only with one. A revoked token cannot be rotated, and a token
created before the role ceiling existed with a role above it cannot be
rotated until the ceiling is raised or it is replaced.

## Revoke it

```http
DELETE /api/tokens/7
```

The next request with either secret answers `401`. Deleting a dashboard user
revokes all of their tokens in the same transaction, so off-boarding a person
also ends their scripts' access: create a token for a long-lived job under a
service account rather than a person's account.

## Audit and check

- Creating, rotating and revoking a token each write an audit row
  (`api_token_create`, `api_token_rotate`, `api_token_revoke`) with the role,
  expiry, scopes and allow-list; the secret is never recorded.
- `celery-manager doctor` warns about live tokens with no expiry, an expiry
  beyond `api_token_max_days`, or a role above `api_token_max_role`
  (tokens from before these limits).
- With `tenant_resolver` configured, a token must carry a `tenant_id` and sees
  only that tenant's history; see [Tenant-scoped history](tenancy.md).

## Example

[`examples/features/api_tokens/`](https://github.com/Pythondeveloper6/celery-manager/tree/main/examples/features/api_tokens)
runs this whole lifecycle in-process: the refused creations, a scoped token
limited to `reports.*`, a rotation with an overlap and a revocation.
