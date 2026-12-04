// Built-in sign-in with an OIDC provider (CeleryManagerConfig.oidc_client_id).
// The server answers GET /api/auth/options with `oidc_login_url`, a path
// relative to the dashboard ("api/auth/oidc/login"); following it starts the
// authorization-code flow and the callback lands back on the dashboard.

export interface OidcOptions {
  local_login: boolean;
  oidc_login_url?: string | null;
}

/** Where the provider sign-in button points, or null when there is none. */
export function oidcSignInHref(options: OidcOptions): string | null {
  const url = options.oidc_login_url;
  return typeof url === "string" && url.trim() ? url : null;
}

/** A browser that was sent to the provider this recently and is back on the
 *  login screen did not get a session (cancelled, no role, misconfigured):
 *  show the button instead of sending it round again. */
export const REDIRECT_LOOP_WINDOW_MS = 60_000;

/** Go straight to the provider: only when it is the one way in, and not
 *  again right after a round trip that ended back here. */
export function shouldRedirectToProvider(options: OidcOptions, lastRedirectAt: number | null, nowMs: number): boolean {
  if (options.local_login || !oidcSignInHref(options)) return false;
  if (lastRedirectAt === null) return true;
  const since = nowMs - lastRedirectAt;
  return since < 0 || since >= REDIRECT_LOOP_WINDOW_MS;
}
