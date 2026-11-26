import test from "node:test";
import assert from "node:assert/strict";
import { createRequire } from "node:module";
import { readFileSync } from "node:fs";
import { resolve, dirname } from "node:path";
import vm from "node:vm";
const require = createRequire(import.meta.url);
const ts = require("typescript");
const here = dirname(new URL(import.meta.url).pathname);

function load(relative) {
  const file = resolve(here, relative);
  const source = ts.transpileModule(readFileSync(file, "utf8"), { compilerOptions: { module: ts.ModuleKind.CommonJS, target: ts.ScriptTarget.ES2022 } }).outputText;
  const mod = { exports: {} };
  vm.runInThisContext(`(function(require,module,exports){${source}\n})`, { filename: file })(require, mod, mod.exports);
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
