# OIDC sign-in and bearer-mode embedding

`demo.py` holds two configurations built on the same `OIDCBearerProvider`:

| Config | Who signs in | What the browser sends |
|---|---|---|
| `signin_config` | the dashboard, through the provider (authorization code + PKCE) | a session cookie |
| `embed_config` | the host page, which already holds an access token | `Authorization: Bearer ...` set from `postMessage`, no cookies |

Settings to notice:

- `dashboard_url`: the public address. The OIDC redirect URI
  (`<dashboard_url>api/auth/oidc/callback`) is built from it; register that URL
  with the provider. Without it the redirect URI would come from the request's
  `Host` header: this release logs a warning, the next one refuses to start.
- `oidc_store_refresh_token=True` (default): the provider's refresh token is
  stored sealed with `secret_key` and used to re-read the role every
  `oidc_role_refresh_seconds`. With `False` nothing is stored and the session
  ends at the first refresh. Rotating `secret_key` ends OIDC sessions at
  their next refresh.
- `auth_mode="bearer"` with `trusted_origins` and `frame_ancestors`: only the
  listed page may frame the dashboard and post it a token.

## Run it

From this directory, with celery-manager, `httpx` (the `dev` extra) and PyJWT
(the `oidc` extra) installed:

```shell
python demo.py
```

It builds both apps without contacting the provider and prints what the
login screen reads from `GET /api/auth/options`, then shows the warning a
config without `dashboard_url` logs.

To try a real sign-in, replace the issuer, audience and client id with your
provider's, register `https://<your host>/celery/api/auth/oidc/callback`,
and run `celery-manager serve --config demo:config` behind HTTPS.

## What to look at

- `signin_config`: `oidc_login_url` is set and `local_login` is `False`, so
  the login page goes straight to the provider.
- `embed_config`: `auth_mode: bearer`, `trusted_origins` lists the portal,
  `renew_after: 240` (80% of `bridge_max_age_seconds=300`).
- `host_page.html`: the embedding side of the token handshake
  (`cm-token` / `cm-token-request`).

Reference: [Browser sign-in with an OIDC provider](../../../docs/production.md#browser-sign-in-with-an-oidc-provider)
and [API and embedding](../../../docs/embedding.md).
