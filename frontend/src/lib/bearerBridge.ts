// Bearer mode (CeleryManagerConfig.auth_mode = "bearer"): the host page that
// embeds the dashboard owns the sign-in and posts it a token:
//
//   frame.contentWindow.postMessage({ type: "cm-token", token }, dashboardOrigin)
//
// Only messages from an origin in `trusted_origins` (GET /api/auth/options)
// are accepted; anything else is ignored without a word, so a page that
// merely frames or opens the dashboard can't sign it in as someone else.
// At `renew_after` seconds after each token the dashboard asks the page
// that sent it for a fresh one with {type: "cm-token-request"}.

export const TOKEN_MESSAGE = "cm-token";
export const TOKEN_REQUEST = "cm-token-request";

export interface MessageLike {
  origin: string;
  data: unknown;
}

export interface MessageTarget {
  postMessage(message: unknown, targetOrigin: string): void;
}

export interface MessageSource {
  addEventListener(type: "message", listener: (event: MessageLike) => void): void;
  removeEventListener(type: "message", listener: (event: MessageLike) => void): void;
}

function normalizeOrigin(origin: string): string {
  return origin.trim().replace(/\/+$/, "");
}

/** The token in `event`, or null unless it is a well-formed token message
 *  from one of `trustedOrigins`. */
export function tokenFromMessage(event: MessageLike, trustedOrigins: readonly string[]): string | null {
  if (typeof event.origin !== "string" || event.origin === "null") return null;
  const origin = normalizeOrigin(event.origin);
  if (!trustedOrigins.some((trusted) => normalizeOrigin(trusted) === origin)) return null;
  const data = event.data as { type?: unknown; token?: unknown } | null;
  if (!data || typeof data !== "object" || data.type !== TOKEN_MESSAGE) return null;
  if (typeof data.token !== "string") return null;
  const token = data.token.trim();
  // A token is one header value: no spaces or line breaks.
  if (!token || token.length > 16384 || /\s/.test(token)) return null;
  return token;
}

/** Milliseconds until the renewal request, or null when there is none. */
export function renewDelayMs(renewAfter: number | null | undefined): number | null {
  return typeof renewAfter === "number" && Number.isFinite(renewAfter) && renewAfter > 0 ? renewAfter * 1000 : null;
}

export interface BridgeOptions {
  trustedOrigins: readonly string[];
  renewAfter?: number | null;
  /** Stores the accepted token (setBearerToken). */
  setToken: (token: string) => void;
  /** Called after each accepted token; `first` is true for the first one. */
  onToken?: (first: boolean) => void;
  source: MessageSource;
  /** The embedding page (window.parent), or null when not framed. */
  parent: MessageTarget | null;
  setTimer?: (callback: () => void, ms: number) => unknown;
  clearTimer?: (handle: unknown) => void;
}

/** Listen for token messages; returns the function that stops listening. */
export function installBearerBridge(options: BridgeOptions): () => void {
  const setTimer = options.setTimer ?? ((callback: () => void, ms: number) => setTimeout(callback, ms));
  const clearTimer = options.clearTimer ?? ((handle: unknown) => clearTimeout(handle as ReturnType<typeof setTimeout>));
  let timer: unknown = null;
  let received = false;

  const ask = (origin: string) => {
    try {
      options.parent?.postMessage({ type: TOKEN_REQUEST }, origin);
    } catch {
      // A closed or navigated-away parent: nothing to ask.
    }
  };

  const listener = (event: MessageLike) => {
    const token = tokenFromMessage(event, options.trustedOrigins);
    if (token === null) return;
    const first = !received;
    received = true;
    options.setToken(token);
    if (timer !== null) clearTimer(timer);
    timer = null;
    const delay = renewDelayMs(options.renewAfter);
    const origin = normalizeOrigin(event.origin);
    if (delay !== null) timer = setTimer(() => ask(origin), delay);
    options.onToken?.(first);
  };

  options.source.addEventListener("message", listener);
  // Say we are ready; only the trusted origin among these receives it.
  for (const origin of options.trustedOrigins) ask(normalizeOrigin(origin));
  return () => {
    options.source.removeEventListener("message", listener);
    if (timer !== null) clearTimer(timer);
  };
}
