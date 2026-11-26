---
title: Security
---

--8<-- "SECURITY.md"

## API tokens

API tokens (`Authorization: Bearer cmk_...`) are for scripts. They are limited
so a forgotten credential cannot keep full access:

- **Mandatory, bounded expiry.** `expires_at` is required and must fall within
  `api_token_max_days` (default 90). A token without an expiry is refused.
- **Role ceiling.** A token's role may not exceed `api_token_max_role`
  (default `operator`). An admin token needs the setting raised to `admin` on
  purpose.
- **Owner binding.** A token records who created it. Its effective role is the
  lower of its own role and its owner's current role, read on every request,
  so demoting the owner limits their tokens on the next request. Deleting a
  dashboard user revokes their tokens in the same transaction. For an owner
  signed in through a host app the role comes from their newest recorded
  browser session; when none is on record the role is "unknown" (shown in the
  token list) and the token's own role applies. Tokens made before this
  release have no owner binding.
- **Scopes.** `flower:read`, `tasks:read`, `tasks:start`, `tasks:cancel`,
  `workers:control`, `schedules:write`. An empty list means everything the role
  allows. A token with scopes can use only routes that declare one of them;
  user, alert, queue, settings and token administration declare none, so a
  scoped token is refused there.
- **Task allow-list.** `allowed_tasks` holds glob patterns; the token can start
  or retry only matching tasks, on top of `startable_tasks`.
- **Tenant binding.** With `tenant_resolver` configured, a token must carry a
  `tenant_id` and sees only that tenant's history (the host resolver is not
  asked). A token without one is refused.
- **Rotation.** `POST /api/tokens/{id}/rotate` issues a new secret; the old one
  keeps working for `overlap_seconds` (default 3600, at most 7 days).
- **Lifecycle.** Tokens cannot manage tokens. `celery-manager doctor` warns
  about live tokens with no expiry, an expiry beyond the maximum, or a role
  above the ceiling.
