import test from "node:test";
import assert from "node:assert/strict";
import { createRequire } from "node:module";
import { readdirSync, readFileSync } from "node:fs";
import { resolve, dirname } from "node:path";
import vm from "node:vm";
const require = createRequire(import.meta.url);
const ts = require("typescript");
const here = dirname(new URL(import.meta.url).pathname);

function load(relative) {
  const file = resolve(here, relative);
  const source = ts.transpileModule(readFileSync(file, "utf8"), { compilerOptions: { module: ts.ModuleKind.CommonJS, target: ts.ScriptTarget.ES2022 } }).outputText;
  const mod = { exports: {} };
  // Relative imports resolve against the module's own folder, as .ts files.
  const local = (name) => (name.startsWith(".") ? load(resolve(dirname(file), `${name}.ts`)) : require(name));
  vm.runInThisContext(`(function(require,module,exports){${source}\n})`, { filename: file })(local, mod, mod.exports);
  return mod.exports;
}

const { oidcSignInHref, shouldRedirectToProvider, REDIRECT_LOOP_WINDOW_MS } = load("../src/lib/oidcSignIn.ts");
const OIDC = { local_login: false, oidc_login_url: "api/auth/oidc/login" };

test("sign-in link uses oidc_login_url", () => {
  assert.equal(oidcSignInHref(OIDC), "api/auth/oidc/login");
  assert.equal(oidcSignInHref({ local_login: true, oidc_login_url: null }), null);
  assert.equal(oidcSignInHref({ local_login: true }), null);
  assert.equal(oidcSignInHref({ local_login: true, oidc_login_url: "  " }), null);
});

test("local login off redirects straight to the provider", () => {
  assert.equal(shouldRedirectToProvider(OIDC, null, 1_000_000), true);
  assert.equal(shouldRedirectToProvider({ ...OIDC, local_login: true }, null, 1_000_000), false);
  assert.equal(shouldRedirectToProvider({ local_login: false, oidc_login_url: null }, null, 1_000_000), false);
});

test("a round trip that ended back on the login screen is not repeated at once", () => {
  const now = 10_000_000;
  assert.equal(shouldRedirectToProvider(OIDC, now - 5_000, now), false);
  assert.equal(shouldRedirectToProvider(OIDC, now - REDIRECT_LOOP_WINDOW_MS, now), true);
  assert.equal(shouldRedirectToProvider(OIDC, now + 5_000, now), true); // clock moved back
});

test("the login page and the options type use the helper", () => {
  const login = readFileSync(resolve(here, "../src/pages/Login.tsx"), "utf8");
  assert.match(login, /oidcSignInHref\(options\)/);
  assert.match(login, /window\.location\.assign\(href\)/);
  const client = readFileSync(resolve(here, "../src/api/client.ts"), "utf8");
  assert.match(client, /oidc_login_url\?: string \| null/);
});

// --- bearer mode ---------------------------------------------------------------

function captureFetch(client) {
  const calls = [];
  const original = globalThis.fetch;
  globalThis.fetch = async (input, init) => {
    calls.push({ input, init });
    return new Response("{}", { status: 200, headers: { "Content-Type": "application/json" } });
  };
  return { calls, restore: () => { globalThis.fetch = original; client.setAuthMode("cookie"); client.setBearerToken(null); } };
}

test("bearer mode sends the Authorization header and no credentials", async () => {
  const client = load("../src/api/client.ts");
  const net = captureFetch(client);
  try {
    client.setAuthMode("bearer");
    client.setBearerToken("tok-123");
    await client.request("api/tasks", { method: "POST", headers: { "Content-Type": "application/json" }, body: "{}" });
    const { init } = net.calls[0];
    assert.equal(init.credentials, "omit");
    assert.equal(init.headers.get("Authorization"), "Bearer tok-123");
    assert.equal(init.headers.get("Content-Type"), "application/json");
    assert.equal(init.method, "POST");

    // Cookie mode: the cookie, never a header, even with a token left over.
    client.setAuthMode("cookie");
    await client.request("api/tasks");
    assert.equal(net.calls[1].init.credentials, "include");
    assert.equal(new Headers(net.calls[1].init.headers).get("Authorization"), null);
  } finally {
    net.restore();
  }
});

test("the options decide the mode for every later request", async () => {
  const client = load("../src/api/client.ts");
  const original = globalThis.fetch;
  const seen = [];
  globalThis.fetch = async (input, init) => {
    seen.push(init);
    return new Response(JSON.stringify({ auth_mode: "bearer", trusted_origins: ["https://host.example.test"], renew_after: 240 }), { status: 200 });
  };
  try {
    const options = await client.getAuthOptions();
    assert.equal(options.auth_mode, "bearer");
    assert.deepEqual(options.trusted_origins, ["https://host.example.test"]);
    assert.equal(client.getAuthMode(), "bearer");
    client.setBearerToken("abc");
    await client.whoami();
    assert.equal(seen[1].credentials, "omit");
    assert.equal(seen[1].headers.get("Authorization"), "Bearer abc");
  } finally {
    globalThis.fetch = original;
    client.setAuthMode("cookie");
    client.setBearerToken(null);
  }
});

test("no API module calls fetch directly", () => {
  const root = resolve(here, "../src");
  const offenders = [];
  const walk = (dir) => {
    for (const entry of readdirSync(dir, { withFileTypes: true })) {
      const path = resolve(dir, entry.name);
      if (entry.isDirectory()) walk(path);
      else if (/\.tsx?$/.test(entry.name) && !path.endsWith("api/client.ts")) {
        if (/(?<![\w.])fetch\((?!\))/.test(readFileSync(path, "utf8"))) offenders.push(path);
      }
    }
  };
  walk(root);
  assert.deepEqual(offenders, []);
});

const bridge = load("../src/lib/bearerBridge.ts");
const TRUSTED = ["https://host.example.test"];

function fakeWindow() {
  const listeners = [];
  const posted = [];
  const timers = [];
  return {
    listeners, posted, timers,
    source: { addEventListener: (_t, l) => listeners.push(l), removeEventListener: (_t, l) => listeners.splice(listeners.indexOf(l), 1) },
    parent: { postMessage: (message, origin) => posted.push({ message, origin }) },
    setTimer: (callback, ms) => { timers.push({ callback, ms }); return timers.length; },
    clearTimer: () => {},
    send(origin, data) { for (const l of [...listeners]) l({ origin, data }); },
  };
}

test("token messages from untrusted origins are ignored", () => {
  const w = fakeWindow();
  const tokens = [];
  const stop = bridge.installBearerBridge({ trustedOrigins: TRUSTED, renewAfter: 240, setToken: (t) => tokens.push(t), source: w.source, parent: w.parent, setTimer: w.setTimer, clearTimer: w.clearTimer });
  w.send("https://evil.example.test", { type: "cm-token", token: "stolen" });
  w.send("https://host.example.test.evil.example", { type: "cm-token", token: "stolen" });
  w.send("null", { type: "cm-token", token: "stolen" });
  w.send("https://host.example.test", { type: "something-else", token: "x" });
  w.send("https://host.example.test", { type: "cm-token", token: "has space" });
  w.send("https://host.example.test", "cm-token");
  assert.deepEqual(tokens, []);
  assert.equal(w.timers.length, 0);
  w.send("https://host.example.test", { type: "cm-token", token: "good" });
  assert.deepEqual(tokens, ["good"]);
  stop();
  w.send("https://host.example.test", { type: "cm-token", token: "after-stop" });
  assert.deepEqual(tokens, ["good"]);
});

test("a token schedules a renewal request to the page that sent it", () => {
  const w = fakeWindow();
  const firsts = [];
  bridge.installBearerBridge({ trustedOrigins: [...TRUSTED, "https://ops.example.test/"], renewAfter: 240, setToken: () => {}, onToken: (first) => firsts.push(first), source: w.source, parent: w.parent, setTimer: w.setTimer, clearTimer: w.clearTimer });
  // On start the dashboard asks each trusted origin for a token.
  assert.deepEqual(w.posted.map((p) => p.origin), ["https://host.example.test", "https://ops.example.test"]);
  w.posted.length = 0;
  w.send("https://ops.example.test", { type: "cm-token", token: "t1" });
  assert.equal(w.timers[0].ms, 240_000);
  w.timers[0].callback();
  assert.deepEqual(w.posted, [{ message: { type: "cm-token-request" }, origin: "https://ops.example.test" }]);
  w.send("https://ops.example.test", { type: "cm-token", token: "t2" });
  assert.deepEqual(firsts, [true, false]);
  assert.equal(bridge.renewDelayMs(null), null);
  assert.equal(bridge.renewDelayMs(0), null);
});

test("App wires the bridge only in bearer mode", () => {
  const app = readFileSync(resolve(here, "../src/App.tsx"), "utf8");
  assert.match(app, /installBearerBridge\(/);
  assert.match(app, /if \(!bearer\) return;/);
  assert.match(app, /setToken: setBearerToken/);
});
