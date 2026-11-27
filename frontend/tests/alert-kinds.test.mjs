import test from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { resolve, dirname } from "node:path";
const here = dirname(new URL(import.meta.url).pathname);
const page = readFileSync(resolve(here, "../src/pages/Alerts.tsx"), "utf8");
const api = readFileSync(resolve(here, "../src/api/alerts.ts"), "utf8");
const backend = readFileSync(resolve(here, "../../src/celery_manager/alerts/external.py"), "utf8")
  + readFileSync(resolve(here, "../../src/celery_manager/alerts/depth.py"), "utf8");

// The form offers every parameter the server accepts for these kinds, with
// the server's default (a percent field shows the fraction as 1-100).
for (const kind of ["external_error_rate", "external_latency", "retry_rate", "listener_stale"]) {
  test(`${kind} is offered with the server's parameters`, () => {
    assert.match(api, new RegExp(`"${kind}"`));
    for (const table of ["KIND_LABEL", "TARGET_LABEL", "TARGET_PLACEHOLDER", "PARAM_FIELDS"]) {
      const start = page.indexOf(`const ${table}`);
      const block = page.slice(start, page.indexOf("\n};", start));
      assert.match(block, new RegExp(`\\n  ${kind}:`), `${kind} missing from ${table}`);
    }
    const spec = backend.match(new RegExp(`"${kind}": \\{([^}]*)\\}`))[1];
    const fields = page.slice(page.indexOf(`\n  ${kind}: [`, page.indexOf("const PARAM_FIELDS")));
    const row = fields.slice(0, fields.indexOf("],\n") + 2);
    for (const [, key, def] of spec.matchAll(/"(\w+)": \((?:int|float), ([\d._]+)/g)) {
      const field = row.match(new RegExp(`key: ?"${key}"[^}]*fallback: ?([\\d.]+)`)) || row.match(new RegExp(`"key": "${key}"[^}]*"fallback": ([\\d.]+)`));
      assert.ok(field, `${kind}.${key} has no field`);
      assert.equal(Number(field[1]), Number(def.replaceAll("_", "")), `${kind}.${key} default`);
    }
  });
}
