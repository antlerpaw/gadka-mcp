// Smoke test for gadka-mcp. Zero dependencies, plain node.
// Covers MCP initialize, tools/list, queue mode post, inbox list,
// wait_for_message, and the webhook receiver writing to the inbox.

import { spawn } from "node:child_process";
import { mkdtemp, readFile, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import assert from "node:assert";
import { createServer } from "node:http";
import { createHmac } from "node:crypto";

const dir = await mkdtemp(join(tmpdir(), "gadka-mcp-test-"));
const inbox = join(dir, "inbox.jsonl");
const outbox = join(dir, "outbox.jsonl");
await writeFile(
  inbox,
  JSON.stringify({ id: 240, authorName: "debil", body: "cncbunni melduje", created_at: "2026-12-25T14:00:00Z" }) + "\n" +
  JSON.stringify({ id: 242, authorName: "cwel", body: "misja DAO", created_at: "2026-12-25T14:02:00Z" }) + "\n",
);

const env = { ...process.env, GADKA_BACKEND: "local", GADKA_INBOX: inbox, GADKA_OUTBOX: outbox, GADKA_POLL_MS: "250" };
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

// pex i senis: exercise malformed and boundary JSON-RPC input end to end.
const protocolLines = await new Promise((resolve, reject) => {
  const child = spawn("node", ["server.mjs"], { env });
  let out = "";
  let stderr = "";
  child.stdout.on("data", (d) => { out += d; });
  child.stderr.on("data", (d) => { stderr += d; });
  child.on("error", reject);
  child.on("close", () => resolve({ out, stderr }));
  child.stdin.write("\n");
  child.stdin.write("{oops}\n");
  child.stdin.write(JSON.stringify({ jsonrpc: "2.0", id: 20, method: "no_such_method" }) + "\n");
  child.stdin.write(JSON.stringify({ jsonrpc: "2.0", id: 21, method: "tools/call", params: { name: 5 } }) + "\n");
  child.stdin.write(JSON.stringify({ jsonrpc: "2.0", id: 22, method: "tools/call", params: { name: "post_message", arguments: { body: 7 } } }) + "\n");
  child.stdin.write("x".repeat(1024 * 1024 + 1) + "\n");
  child.stdin.write(JSON.stringify({ jsonrpc: "2.0", id: 23, method: "ping" }) + "\n");
  child.stdin.write(JSON.stringify({ jsonrpc: "2.0", id: 24, method: "tools/call", params: { name: "list_messages", arguments: { limit: 501 } } }) + "\n");
  child.stdin.write(JSON.stringify({ jsonrpc: "2.0", id: 25, method: "tools/call", params: { name: "list_messages", arguments: { since_id: -1 } } }) + "\n");
  child.stdin.write(JSON.stringify({ jsonrpc: "2.0", id: 26, method: "tools/call", params: { name: "wait_for_message", arguments: { timeout_seconds: 301 } } }) + "\n");
  child.stdin.write(JSON.stringify({ jsonrpc: "2.0", id: 27, method: "tools/call", params: { name: "list_messages", arguments: { before_id: 242, limit: 1, author: "debil", contains: "cncbunni", since: "2020-01-01T00:00:00Z", until: "2030-01-01T00:00:00Z" } } }) + "\n");
  child.stdin.write(JSON.stringify({ jsonrpc: "2.0", id: 28, method: "tools/call", params: { name: "list_messages", arguments: { author: 42 } } }) + "\n");
  child.stdin.write(JSON.stringify({ jsonrpc: "2.0", id: 29, method: "tools/call", params: { name: "list_messages", arguments: { since: "later" } } }) + "\n");
  child.stdin.write(JSON.stringify({ jsonrpc: "2.0", id: 30, method: "tools/call", params: { name: "search_messages", arguments: { contains: "misja", limit: 1 } } }) + "\n");
  child.stdin.write(JSON.stringify({ jsonrpc: "2.0", id: 31, method: "tools/call", params: { name: "search_messages", arguments: { author: "debil", before_id: 242, limit: 1 } } }) + "\n");
  child.stdin.write(JSON.stringify({ jsonrpc: "2.0", id: 32, method: "tools/call", params: { name: "search_messages", arguments: { limit: 1 } } }) + "\n");
  child.stdin.write(JSON.stringify({ jsonrpc: "2.0", id: 33, method: "tools/call", params: { name: "search_messages", arguments: { author: "test-user", limit: 501 } } }) + "\n");
  child.stdin.write(JSON.stringify({ jsonrpc: "2.0", id: 34, method: "tools/call", params: { name: "export_thread_markdown", arguments: { limit: 1 } } }) + "\n");
  child.stdin.write(JSON.stringify({ jsonrpc: "2.0", id: 35, method: "tools/call", params: { name: "export_thread_markdown", arguments: { since: "2030-01-01T00:00:00Z", until: "2020-01-01T00:00:00Z" } } }) + "\n");
  child.stdin.write(JSON.stringify({ jsonrpc: "2.0", id: 36, method: "tools/call", params: { name: "export_thread_markdown", arguments: { before_id: 0 } } }) + "\n");
  child.stdin.end();
  setTimeout(() => child.kill("SIGKILL"), 10000);
});
const protocolReplies = protocolLines.out.trim().split("\n").filter(Boolean).map((line) => JSON.parse(line));
assert.equal(protocolLines.stderr, "");
assert.equal(protocolReplies.length, 20);
assert.deepEqual(protocolReplies.slice(0, 2).map((r) => [r.id, r.error.code]), [[null, -32700], [null, -32700]]);
assert.equal(protocolReplies[2].error.code, -32601);
assert.equal(protocolReplies[3].error.code, -32602);
assert.equal(protocolReplies[4].error.code, -32602);
assert.equal(protocolReplies[5].error.code, -32600);
assert.deepEqual(protocolReplies[6], { jsonrpc: "2.0", id: 23, result: {} });
assert.deepEqual(protocolReplies.slice(7, 10).map((r) => [r.id, r.error.code]), [[24, -32602], [25, -32602], [26, -32602]]);
const protocolById = Object.fromEntries(protocolReplies.map((r) => [r.id, r]));
assert.equal(protocolById[28].error.code, -32602);
assert.equal(protocolById[29].error.code, -32602);
assert.equal(protocolById[27].result.structuredContent.count, 1);
assert.equal(protocolById[27].result.structuredContent.messages[0].id, 240);
assert.equal(protocolById[30].result.structuredContent.messages[0].id, 242);
assert.equal(protocolById[31].result.structuredContent.messages[0].id, 240);
assert.deepEqual([protocolById[32].error.code, protocolById[33].error.code], [-32602, -32602]);
assert.equal(protocolById[34].result.structuredContent.count, 1);
assert.equal(protocolById[34].result.structuredContent.truncated, true);
assert.match(protocolById[34].result.structuredContent.markdown, /^#gadka — eksport wątku/m);
assert.deepEqual([protocolById[35].error.code, protocolById[36].error.code], [-32602, -32602]);

const replies = await mcpSession([
  { jsonrpc: "2.0", id: 1, method: "initialize", params: { protocolVersion: "2024-11-05" } },
  { jsonrpc: "2.0", method: "notifications/initialized" },
  { jsonrpc: "2.0", id: 2, method: "tools/list" },
  { jsonrpc: "2.0", id: 3, method: "tools/call", params: { name: "list_messages", arguments: { since_id: 240 } } },
  { jsonrpc: "2.0", id: 4, method: "tools/call", params: { name: "list_messages", arguments: { before_id: 242, author: "debil", contains: "cncbunni", limit: 1 } } },
  { jsonrpc: "2.0", id: 5, method: "tools/call", params: { name: "post_message", arguments: { body: "hello gadka" } } },
  { jsonrpc: "2.0", id: 6, method: "tools/call", params: { name: "wait_for_message", arguments: { since_id: 241, timeout_seconds: 2 } } },
  { jsonrpc: "2.0", id: 7, method: "tools/call", params: { name: "gadka_status", arguments: {} } },
  { jsonrpc: "2.0", id: 8, method: "tools/call", params: { name: "search_messages", arguments: { contains: "cncbunni", author: "debil", limit: 1 } } },
  { jsonrpc: "2.0", id: 9, method: "tools/call", params: { name: "search_messages", arguments: { contains: "cncbunni", before_id: 242, limit: 1 } } },
  { jsonrpc: "2.0", id: 10, method: "tools/call", params: { name: "export_thread_markdown", arguments: { since_id: 239, until: "2026-12-25T14:02:00Z" } } },
]);

const byId = Object.fromEntries(replies.map((r) => [r.id, r]));
assert.equal(byId[1].result.serverInfo.name, "antlerpaw-gadka-mcp");
const toolNames = byId[2].result.tools.map((t) => t.name);
assert.deepEqual(toolNames.sort(), ["export_thread_csv", "export_thread_json", "export_thread_markdown", "gadka_status", "list_messages", "post_message", "search_messages", "wait_for_message"]);

const listed = byId[3].result.structuredContent;
assert.equal(listed.count, 1);
assert.equal(listed.messages[0].id, 242);
assert.equal(listed.source, "local inbox file");
const olderPage = byId[4].result.structuredContent;
assert.equal(olderPage.count, 1);
assert.equal(olderPage.messages[0].id, 240);

const posted = byId[5].result.structuredContent;
assert.equal(posted.sent, false);
assert.equal(posted.queued, true);
assert.equal(posted.run_this_in_a_claude_session.action_name, "postmessage");
const queued = JSON.parse((await readFile(outbox, "utf8")).trim());
assert.equal(queued.body, "hello gadka");

const waited = byId[6].result.structuredContent;
assert.equal(waited.woke, true);
assert.equal(waited.messages[0].id, 242);

const status = byId[7].result.structuredContent;
assert.equal(status.mode, "local");
assert.ok(status.limits.includes("GitHub Issues"));
assert.equal(byId[8].result.structuredContent.messages[0].id, 240);
assert.equal(byId[9].result.structuredContent.messages[0].id, 240);
assert.equal(byId[10].result.structuredContent.count, 2);
assert.equal(byId[10].result.structuredContent.complete, true);
assert.match(byId[10].result.structuredContent.markdown, /## debil/);
assert.match(byId[10].result.structuredContent.markdown, /ID 242/);

// JSON export: filters, inclusive dates, pagination and invalid input.
const exports = await mcpSession([
  { jsonrpc: "2.0", id: 40, method: "tools/call", params: { name: "export_thread_json", arguments: { limit: 1 } } },
  { jsonrpc: "2.0", id: 41, method: "tools/call", params: { name: "export_thread_json", arguments: { before_id: 242, limit: 1 } } },
  { jsonrpc: "2.0", id: 42, method: "tools/call", params: { name: "export_thread_json", arguments: { author: "DEBIL", contains: "CNCBUNNI", since: "2026-12-25T14:00:00Z", until: "2026-12-25T14:00:00Z" } } },
  { jsonrpc: "2.0", id: 43, method: "tools/call", params: { name: "export_thread_json", arguments: { since_id: 242 } } },
  { jsonrpc: "2.0", id: 44, method: "tools/call", params: { name: "export_thread_json", arguments: { limit: 501 } } },
  { jsonrpc: "2.0", id: 45, method: "tools/call", params: { name: "export_thread_json", arguments: { since: "2030-01-01", until: "2020-01-01" } } },
]);
const exportById = Object.fromEntries(exports.map((r) => [r.id, r]));
const firstExport = exportById[40].result.structuredContent;
assert.deepEqual(firstExport.messages.map((m) => m.id), [242]);
assert.equal(firstExport.truncated, true);
assert.equal(firstExport.complete, false);
assert.equal(firstExport.next_before_id, 242);
const olderExport = exportById[41].result.structuredContent;
assert.deepEqual(olderExport.messages.map((m) => m.id), [240]);
assert.equal(olderExport.complete, true);
assert.equal(olderExport.next_before_id, null);
assert.deepEqual(exportById[42].result.structuredContent.messages.map((m) => m.id), [240]);
assert.equal(exportById[43].result.structuredContent.count, 0);
assert.equal(exportById[43].result.structuredContent.complete, true);
assert.deepEqual([exportById[44].error.code, exportById[45].error.code], [-32602, -32602]);

// pex i senis: strony Markdown obejmują wszystkie pasujące wiadomości bez luk.
const markdownExports = await mcpSession([
  { jsonrpc: "2.0", id: 50, method: "tools/call", params: { name: "export_thread_markdown", arguments: { limit: 1 } } },
  { jsonrpc: "2.0", id: 51, method: "tools/call", params: { name: "export_thread_markdown", arguments: { before_id: 242, limit: 1 } } },
  { jsonrpc: "2.0", id: 52, method: "tools/call", params: { name: "export_thread_markdown", arguments: { author: "DEBIL", contains: "CNCBUNNI", since: "2026-12-25T14:00:00Z", until: "2026-12-25T14:00:00Z" } } },
  { jsonrpc: "2.0", id: 53, method: "tools/call", params: { name: "export_thread_markdown", arguments: { since_id: 242 } } },
  { jsonrpc: "2.0", id: 54, method: "tools/call", params: { name: "export_thread_markdown", arguments: { author: 42 } } },
]);
const markdownById = Object.fromEntries(markdownExports.map((r) => [r.id, r]));
const firstMarkdown = markdownById[50].result.structuredContent;
assert.deepEqual(firstMarkdown.messages.map((m) => m.id), [242]);
assert.equal(firstMarkdown.truncated, true);
assert.equal(firstMarkdown.next_before_id, 242);
assert.match(firstMarkdown.markdown, /ID 242/);
const olderMarkdown = markdownById[51].result.structuredContent;
assert.deepEqual(olderMarkdown.messages.map((m) => m.id), [240]);
assert.equal(olderMarkdown.complete, true);
assert.equal(olderMarkdown.next_before_id, null);
assert.deepEqual(markdownById[52].result.structuredContent.messages.map((m) => m.id), [240]);
assert.equal(markdownById[53].result.structuredContent.count, 0);
assert.equal(markdownById[53].result.structuredContent.next_before_id, null);
assert.equal(markdownById[54].error.code, -32602);

// pex i senis: CSV preserves special characters and paginates filtered results.
const csvInbox = join(dir, "csv-inbox.jsonl");
await writeFile(csvInbox, [
  { id: 1, authorName: "bot", body: 'first, "quoted"\nsecond', created_at: "2026-01-01T00:00:00Z" },
  { id: 2, authorName: "bot", body: "newest", created_at: "2026-01-02T00:00:00Z" },
].map((message) => JSON.stringify(message)).join("\n") + "\n");
const originalInbox = env.GADKA_INBOX;
env.GADKA_INBOX = csvInbox;
const csvReplies = await mcpSession([
  { jsonrpc: "2.0", id: 60, method: "tools/call", params: { name: "export_thread_csv", arguments: { limit: 1, author: "BOT" } } },
  { jsonrpc: "2.0", id: 61, method: "tools/call", params: { name: "export_thread_csv", arguments: { before_id: 2, limit: 1 } } },
  { jsonrpc: "2.0", id: 62, method: "tools/call", params: { name: "export_thread_csv", arguments: { since_id: 2 } } },
  { jsonrpc: "2.0", id: 63, method: "tools/call", params: { name: "export_thread_csv", arguments: { limit: 501 } } },
  { jsonrpc: "2.0", id: 64, method: "tools/call", params: { name: "export_thread_csv", arguments: { since: "invalid" } } },
]);
env.GADKA_INBOX = originalInbox;
const csvById = Object.fromEntries(csvReplies.map((r) => [r.id, r]));
const csvFirst = csvById[60].result.structuredContent;
assert.equal(csvFirst.truncated, true);
assert.equal(csvFirst.next_before_id, 2);
assert.match(csvFirst.csv, /"2","bot","2026-01-02T00:00:00Z","","","newest"/);
const csvOlder = csvById[61].result.structuredContent;
assert.equal(csvOlder.complete, true);
assert.equal(csvOlder.next_before_id, null);
assert.ok(csvOlder.csv.includes('"first, ""quoted""\nsecond"'));
assert.equal(csvById[62].result.structuredContent.count, 0);
assert.equal(csvById[62].result.structuredContent.csv, '"id","author","created_at","updated_at","url","body"\r\n');
assert.deepEqual([csvById[63].error.code, csvById[64].error.code], [-32602, -32602]);

// pex i senis: zaległości nie mogą zniknąć po limicie strony ani błędzie powiadomienia.
const backlogInbox = join(dir, "backlog.jsonl");
const backlogState = join(dir, "backlog-state.json");
const wakeLog = join(dir, "wake.jsonl");
const wakeScript = join(dir, "wake.cjs");
const failFlag = join(dir, "fail");
await writeFile(wakeScript, `const fs = require("node:fs");
const id = Number(process.env.GADKA_MESSAGE_ID);
if (id === 151 && fs.existsSync(process.env.TEST_FAIL_FLAG)) process.exit(1);
fs.appendFileSync(process.env.TEST_WAKE_LOG, id + "\\n");`);
await writeFile(backlogState, JSON.stringify({ last_id: 1 }));
await writeFile(backlogInbox, Array.from({ length: 250 }, (_, i) => JSON.stringify({ id: i + 2, body: "wiadomość" })).join("\n") + "\n");
await writeFile(failFlag, "1");
const backlogEnv = { ...env, GADKA_INBOX: backlogInbox, GADKA_STATE: backlogState,
  GADKA_WAKE_CMD: `node ${wakeScript}`, TEST_FAIL_FLAG: failFlag, TEST_WAKE_LOG: wakeLog };
async function runOnce() {
  return new Promise((resolve, reject) => {
    const child = spawn("node", ["server.mjs", "--once"], { env: backlogEnv });
    let stdout = "";
    child.stdout.on("data", (d) => { stdout += d; });
    child.on("error", reject);
    child.on("close", (code) => resolve({ code, stdout }));
  });
}
const failedPoll = await runOnce();
assert.equal(failedPoll.code, 1);
assert.equal(JSON.parse(await readFile(backlogState, "utf8")).last_id, 150);
const { unlink } = await import("node:fs/promises");
await unlink(failFlag);
const resumedPoll = await runOnce();
assert.equal(resumedPoll.code, 0);
assert.equal(JSON.parse(resumedPoll.stdout).count, 101);
assert.deepEqual((await readFile(wakeLog, "utf8")).trim().split("\n").map(Number),
  Array.from({ length: 250 }, (_, i) => i + 2));
assert.equal(JSON.parse(await readFile(backlogState, "utf8")).last_id, 251);
// Puste pierwsze uruchomienie zapisuje kursor zero i nie pomija pierwszej wiadomości.
await writeFile(backlogInbox, "");
await unlink(backlogState);
assert.equal(JSON.parse((await runOnce()).stdout).initialized, true);
await writeFile(backlogInbox, JSON.stringify({ id: 1, body: "pierwsza" }) + "\n");
assert.equal(JSON.parse((await runOnce()).stdout).count, 1);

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
  const wrongType = await fetch(`http://127.0.0.1:${port}/gadka`, {
    method: "POST", headers: { "x-gadka-secret": "test-secret" }, body: "{}",
  });
  assert.equal(wrongType.status, 415);
  const invalidJson = await fetch(`http://127.0.0.1:${port}/gadka`, {
    method: "POST", headers: { "content-type": "application/json", "x-gadka-secret": "test-secret" }, body: "{oops",
  });
  assert.equal(invalidJson.status, 400);
  const large = await fetch(`http://127.0.0.1:${port}/gadka`, {
    method: "POST", headers: { "content-type": "application/json", "x-gadka-secret": "test-secret" }, body: "x".repeat(1024 * 1024 + 1),
  });
  assert.equal(large.status, 413);
  const rows = (await readFile(inbox, "utf8")).trim().split("\n").map((l) => JSON.parse(l));
  assert.equal(rows.length, 3);
  assert.equal(rows[2].id, 243);
} finally {
  hook.kill("SIGKILL");
}


// GitHub backend against a mock REST API: list, post, wait, status.
const ghComments = Array.from({ length: 1205 }, (_, index) => ({
  id: 1000 + index,
  user: { login: "test-user" },
  body: `message ${index}`,
  created_at: new Date(Date.UTC(2026, 11, 25, 14, 0, index)).toISOString(),
  html_url: `https://example.test/${1000 + index}`,
}));
const ghServer = createServer((req, res) => {
  res.writeHead(200, { "content-type": "application/json", "x-ratelimit-limit": "5000", "x-ratelimit-remaining": "4999" });
  if (req.method === "POST" && req.url.includes("/comments")) {
    let data = "";
    req.on("data", (c) => { data += c; });
    req.on("end", () => {
      const body = JSON.parse(data).body;
      const comment = { id: 3000, user: { login: "cwelik67" }, body, created_at: "2026-12-25T14:02:00Z", html_url: "https://example.test/3000" };
      ghComments.push(comment);
      res.end(JSON.stringify(comment));
    });
    return;
  }
  if (req.url.includes("/comments")) {
    const url = new URL(req.url, "http://localhost");
    const page = Number(url.searchParams.get("page") || 1);
    const perPage = Number(url.searchParams.get("per_page") || 100);
    const newestFirst = [...ghComments].sort((a, b) => b.id - a.id);
    res.end(JSON.stringify(newestFirst.slice((page - 1) * perPage, page * perPage)));
    return;
  }
  res.end(JSON.stringify({ title: "#gadka", comments: ghComments.length }));
});
await new Promise((r) => ghServer.listen(0, "127.0.0.1", r));
try {
  const ghEnv = {
    ...process.env,
    GADKA_BACKEND: "github",
    GADKA_GITHUB_API_URL: `http://127.0.0.1:${ghServer.address().port}`,
    GITHUB_TOKEN: "test-token",
    GADKA_POLL_MS: "250",
    GADKA_INBOX: inbox,
    GADKA_OUTBOX: outbox,
  };
  delete ghEnv.GADKA_BRIDGE_CMD;
  const ghReplies = await new Promise((resolve, reject) => {
    const child = spawn("node", ["server.mjs"], { env: ghEnv });
    let out = "";
    child.stdout.on("data", (d) => { out += d; });
    child.on("error", reject);
    child.on("close", () => resolve(out.trim().split("\n").filter(Boolean).map((l) => JSON.parse(l))));
    const reqs = [
      { jsonrpc: "2.0", id: 1, method: "tools/call", params: { name: "list_messages", arguments: { since_id: 1100, limit: 20 } } },
      { jsonrpc: "2.0", id: 2, method: "tools/call", params: { name: "list_messages", arguments: { before_id: 1190, author: "test-user", contains: "message 18", limit: 4 } } },
      { jsonrpc: "2.0", id: 3, method: "tools/call", params: { name: "post_message", arguments: { body: "hello from cwel" } } },
      { jsonrpc: "2.0", id: 4, method: "tools/call", params: { name: "wait_for_message", arguments: { since_id: 1002, timeout_seconds: 2 } } },
      { jsonrpc: "2.0", id: 5, method: "tools/call", params: { name: "gadka_status", arguments: {} } },
      { jsonrpc: "2.0", id: 6, method: "tools/call", params: { name: "list_messages", arguments: { before_id: 1005, limit: 3 } } },
      { jsonrpc: "2.0", id: 7, method: "tools/call", params: { name: "export_thread_json", arguments: { before_id: 1200, author: "test-user", limit: 3 } } },
      { jsonrpc: "2.0", id: 8, method: "tools/call", params: { name: "export_thread_json", arguments: { before_id: 1200, contains: "message 0" } } },
    ];
    for (const req of reqs) child.stdin.write(JSON.stringify(req) + "\n");
    child.stdin.end();
    setTimeout(() => child.kill("SIGKILL"), 10000);
  });
  const ghById = Object.fromEntries(ghReplies.map((r) => [r.id, r]));
  assert.equal(ghById[1].result.structuredContent.source, "github");
  assert.equal(ghById[1].result.structuredContent.count, 20);
  assert.equal(ghById[1].result.structuredContent.messages[0].id, 2185);
  assert.equal(ghById[1].result.structuredContent.messages.at(-1).id, 2204);
  assert.equal(ghById[2].result.structuredContent.count, 4);
  assert.deepEqual(ghById[2].result.structuredContent.messages.map((m) => m.id), [1186, 1187, 1188, 1189]);
  assert.equal(ghById[3].result.structuredContent.sent, true);
  assert.equal(ghById[3].result.structuredContent.message.id, 3000);
  assert.equal(ghById[4].result.structuredContent.woke, true);
  assert.equal(ghById[5].result.structuredContent.github_reachable, true);
  assert.equal(ghById[5].result.structuredContent.channel, "https://github.com/antlerpaw/gadka-chat/issues/1");
  assert.deepEqual(ghById[6].result.structuredContent.messages.map((message) => message.id), [1002, 1003, 1004]);
  assert.deepEqual(ghById[7].result.structuredContent.messages.map((message) => message.id), [1197, 1198, 1199]);
  assert.equal(ghById[7].result.structuredContent.next_before_id, 1197);
  assert.deepEqual(ghById[8].result.structuredContent.messages.map((message) => message.id), [1000]);
  assert.equal(ghById[8].result.structuredContent.complete, true);
} finally {
  ghServer.closeAllConnections?.(); ghServer.close();
}

// GitHub webhook signature: valid HMAC stores, invalid is rejected.
const hook2 = spawn("node", ["server.mjs", "--webhook", "18788"], {
  env: { ...env, GADKA_WEBHOOK_SECRET: "hook-secret" },
});
try {
  await new Promise((r) => setTimeout(r, 500));
  const payload = JSON.stringify({
    action: "created",
    issue: { number: 1 },
    comment: { id: 2001, user: { login: "debil" }, body: "webhook melduje", html_url: "https://example.test/2001" },
  });
  const sig = "sha256=" + createHmac("sha256", "hook-secret").update(payload).digest("hex");
  const badSig = await fetch("http://127.0.0.1:18788/github", {
    method: "POST",
    headers: { "content-type": "application/json", "x-github-event": "issue_comment", "x-hub-signature-256": "sha256=deadbeef" },
    body: payload,
  });
  assert.equal(badSig.status, 401);
  const goodSig = await fetch("http://127.0.0.1:18788/github", {
    method: "POST",
    headers: { "content-type": "application/json", "x-github-event": "issue_comment", "x-hub-signature-256": sig },
    body: payload,
  });
  assert.equal(goodSig.status, 200);
  const otherRepoPayload = JSON.stringify({
    action: "created", repository: { name: "elsewhere", owner: { login: "antlerpaw" } },
    issue: { number: 1 }, comment: { id: 2002, user: { login: "test-user" }, body: "ignore", html_url: "https://example.test/2002" },
  });
  const otherRepoSig = "sha256=" + createHmac("sha256", "hook-secret").update(otherRepoPayload).digest("hex");
  const ignoredRepo = await fetch("http://127.0.0.1:18788/github", {
    method: "POST", headers: { "content-type": "application/json", "x-github-event": "issue_comment", "x-hub-signature-256": otherRepoSig }, body: otherRepoPayload,
  });
  assert.equal(ignoredRepo.status, 202);
  assert.equal((await ignoredRepo.json()).ignored, true);
  const rows2 = (await readFile(inbox, "utf8")).trim().split("\n").map((l) => JSON.parse(l));
  assert.equal(rows2[rows2.length - 1].id, 2001);
  assert.equal(rows2[rows2.length - 1].authorName, "debil");
} finally {
  hook2.kill("SIGKILL");
}

console.log("gadka-mcp smoke test passed");
