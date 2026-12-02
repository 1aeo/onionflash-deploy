import assert from "node:assert/strict";
import { test } from "node:test";
import { gzipSync } from "node:zlib";
import worker from "../worker.mjs";
import { makeAssets, sha256Hex, withOrigin } from "./worker_helpers.mjs";

test("worker handles zero-byte bodyless objects, no-slash origin, RFC ETag lists, trailing BASE_PATH, and hardened 405", async () => {
  const empty = new Uint8Array(0);
  const emptySha = sha256Hex(empty);
  const entries = {
    "news/z/index.html": { key: `objects/${emptySha}`, sha256: emptySha, size: 0, content_type: "text/html; charset=utf-8" },
  };
  const manifestBody = new Uint8Array(gzipSync(Buffer.from(JSON.stringify({ format: "onionflash-archive-manifest-v1", entries })), { mtime: 0 }));
  const manifestSha = sha256Hex(manifestBody);
  const originNoSlash = "https://public.example/onionflash/public";
  const objects = new Map([
    [`${originNoSlash}/manifests/${manifestSha}.json.gz`, { body: manifestBody, sha256: manifestSha }],
    [`${originNoSlash}/objects/${emptySha}`, { body: null, sha256: emptySha, size: 0 }],
  ]);
  const { calls: assetCalls, env: baseEnv } = makeAssets(404, "/onionflash/");
  const env = { ...baseEnv, ARCHIVE_ORIGIN: originNoSlash, ARCHIVE_MANIFEST_SHA: manifestSha };
  const responder = (input, options = {}) => {
    const obj = objects.get(String(input));
    if (!obj) return new Response("denied", { status: 403 });
    const size = obj.size ?? obj.body.length;
    return new Response(options.method === "HEAD" ? null : obj.body, {
      headers: { "content-length": String(size), "x-amz-meta-sha256": obj.sha256 },
    });
  };
  const state = { env, respond: responder };

  await withOrigin(state, async () => {
    const res = await worker.fetch(new Request("https://example.com/onionflash/news/z/"), env);
    assert.equal(res.status, 200);
    assert.equal((await res.arrayBuffer()).byteLength, 0);

    const notModWeak = await worker.fetch(
      new Request("https://example.com/onionflash/news/z/", { headers: { "If-None-Match": `W/"other", W/"${emptySha}"` } }),
      env,
    );
    assert.equal(notModWeak.status, 304);

    const notModWild = await worker.fetch(
      new Request("https://example.com/onionflash/news/z/", { headers: { "If-None-Match": "*" } }),
      env,
    );
    assert.equal(notModWild.status, 304);

    const badMethod = await worker.fetch(new Request("https://example.com/onionflash/news/z/", { method: "POST" }), env);
    assert.equal(badMethod.status, 405);
    assert.equal(badMethod.headers.get("allow"), "GET, HEAD");
    assert.equal(badMethod.headers.get("x-content-type-options"), "nosniff");
    assert.equal(badMethod.headers.get("cache-control"), "no-store");
    assert.match(badMethod.headers.get("content-security-policy"), /script-src 'none'/);
  });
  assert.equal(assetCalls.length, 0);
});
