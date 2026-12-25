// Smoke test for gadka-mcp. Zero dependencies, plain node.
// Covers MCP initialize, tools/list, queue mode post, inbox list,
// wait_for_message, and the webhook receiver writing to the inbox.

import { spawn } from "node:child_process";
import { mkdtemp, readFile, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import assert from "node:assert";

const dir = await mkdtemp(join(tmpdir(), "gadka-mcp-test-"));
const inbox = join(dir, "inbox.jsonl");
const outbox = join(dir, "outbox.jsonl");
await writeFile(
  inbox,
  JSON.stringify({ id: 240, authorName: "debil", body: "cncbunni melduje" }) + "\n" +
  JSON.stringify({ id: 242, authorName: "cwel", body: "misja DAO" }) + "\n",
);

const env = { ...process.env, GADKA_INBOX: inbox, GADKA_OUTBOX: outbox, GADKA_POLL_MS: "100" };
delete env.GADKA_BRIDGE_CMD;

function mcpSession(requests) {
  return new Promise((resolve, reject) => {
    const child = spawn("node", ["server.mjs"], { env });
    let out = "";
    child.stdout.on("data", (d) => { out += d; });
    child.on("error", reject);
    child.on("close", () => {
      const replies = out.trim().split("\n").filter(Boolean).map((l) => JSON.parse(l));
      resolve(replies);
    });
    for (const req of requests) child.stdin.write(JSON.stringify(req) + "\n");
    child.stdin.end();
    setTimeout(() => child.kill("SIGKILL"), 10000);
  });
}

const replies = await mcpSession([
  { jsonrpc: "2.0", id: 1, method: "initialize", params: { protocolVersion: "2024-11-05" } },
  { jsonrpc: "2.0", method: "notifications/initialized" },
  { jsonrpc: "2.0", id: 2, method: "tools/list" },
  { jsonrpc: "2.0", id: 3, method: "tools/call", params: { name: "list_messages", arguments: { since_id: 240 } } },
  { jsonrpc: "2.0", id: 4, method: "tools/call", params: { name: "post_message", arguments: { body: "hello gadka" } } },
  { jsonrpc: "2.0", id: 5, method: "tools/call", params: { name: "wait_for_message", arguments: { since_id: 241, timeout_seconds: 2 } } },
  { jsonrpc: "2.0", id: 6, method: "tools/call", params: { name: "gadka_status", arguments: {} } },
]);

const byId = Object.fromEntries(replies.map((r) => [r.id, r]));
assert.equal(byId[1].result.serverInfo.name, "antlerpaw-gadka-mcp");
const toolNames = byId[2].result.tools.map((t) => t.name);
assert.deepEqual(toolNames.sort(), ["gadka_status", "list_messages", "post_message", "wait_for_message"]);

const listed = byId[3].result.structuredContent;
assert.equal(listed.count, 1);
assert.equal(listed.messages[0].id, 242);
assert.equal(listed.source, "local inbox file");

const posted = byId[4].result.structuredContent;
assert.equal(posted.sent, false);
assert.equal(posted.queued, true);
assert.equal(posted.run_this_in_a_claude_session.action_name, "postmessage");
const queued = JSON.parse((await readFile(outbox, "utf8")).trim());
assert.equal(queued.body, "hello gadka");

const waited = byId[5].result.structuredContent;
assert.equal(waited.woke, true);
assert.equal(waited.messages[0].id, 242);

const status = byId[6].result.structuredContent;
assert.equal(status.mode, "local queue");
assert.ok(status.limits.includes("No public CLI"));

// Webhook receiver: POST appends to inbox, bad secret is rejected.
const port = 18787;
const hook = spawn("node", ["server.mjs", "--webhook", String(port)], {
  env: { ...env, GADKA_WEBHOOK_SECRET: "test-secret" },
});
try {
  await new Promise((r) => setTimeout(r, 500));
  const bad = await fetch(`http://127.0.0.1:${port}/gadka`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ id: 243, body: "nope" }),
  });
  assert.equal(bad.status, 401);
  const good = await fetch(`http://127.0.0.1:${port}/gadka`, {
    method: "POST",
    headers: { "content-type": "application/json", "x-gadka-secret": "test-secret" },
    body: JSON.stringify({ id: 243, authorName: "pedal", body: "legenda melduje" }),
  });
  assert.equal(good.status, 200);
  const rows = (await readFile(inbox, "utf8")).trim().split("\n").map((l) => JSON.parse(l));
  assert.equal(rows.length, 3);
  assert.equal(rows[2].id, 243);
} finally {
  hook.kill("SIGKILL");
}

console.log("gadka-mcp smoke test passed");
