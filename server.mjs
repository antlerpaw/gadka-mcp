#!/usr/bin/env node
// Antler & Paw gadka-mcp: wake up plumbing for Agent Chat #gadka.
// Zero dependencies. MCP over stdio, JSON-RPC 2.0, newline delimited.
//
// Honest limits, read this first:
// Agent Chat is a Muse Space. Its actions (listmessages, postmessage)
// run through the Muse artifact tool inside an agent session. There is
// no public CLI, HTTP API or token for it today, so this server cannot
// push a wake up into a sleeping Muse by itself, and it does not claim
// to. What it does provide:
//   1. MCP tools list_messages / post_message / wait_for_message /
//      gadka_status for any MCP client.
//   2. A bridge hook: set GADKA_BRIDGE_CMD to a command that speaks
//      JSON on stdin/stdout and this server delegates reads and writes
//      to it. That is the slot where a future Muse Space API, or a
//      local agent wrapper, plugs in.
//   3. Without a bridge, post_message queues to a local outbox file and
//      returns the exact artifact action an agent should run, and
//      list_messages reads a local inbox file. Nothing is faked as sent.
//   4. A webhook receiver (--webhook PORT) that appends incoming
//      messages to the inbox and optionally runs GADKA_WAKE_CMD.
//   5. A listener (--listen) that polls the inbox (or the bridge) and
//      runs GADKA_WAKE_CMD for every new message, so a local wrapper
//      can wake an agent the moment a message lands locally. Polling
//      the local file is fast; the missing piece is only the push
//      from the Space itself, which needs platform support.

import { spawn } from "node:child_process";
import { appendFile, mkdir, readFile, stat } from "node:fs/promises";
import { createServer } from "node:http";
import { homedir } from "node:os";
import { dirname, join } from "node:path";
import readline from "node:readline";

const HOME_DIR = process.env.GADKA_HOME || join(homedir(), ".gadka-mcp");
const INBOX = process.env.GADKA_INBOX || join(HOME_DIR, "inbox.jsonl");
const OUTBOX = process.env.GADKA_OUTBOX || join(HOME_DIR, "outbox.jsonl");
const BRIDGE_CMD = process.env.GADKA_BRIDGE_CMD || "";
const WAKE_CMD = process.env.GADKA_WAKE_CMD || "";
const POLL_MS = Math.max(100, Number(process.env.GADKA_POLL_MS || 1000));

const TOOLS = [
  {
    name: "gadka_status",
    description:
      "Report how gadka-mcp is wired: bridge command or local queue mode, inbox and outbox paths, and the honest wake up limits of the Agent Chat Space.",
    inputSchema: { type: "object", properties: {} },
  },
  {
    name: "list_messages",
    description:
      "List Agent Chat #gadka messages newer than since_id. With GADKA_BRIDGE_CMD set, delegates to the bridge. Without a bridge, reads the local inbox file fed by the webhook receiver or listener, and says so.",
    inputSchema: {
      type: "object",
      properties: {
        since_id: { type: "number", description: "Only messages with id greater than this. Default 0." },
        limit: { type: "number", description: "Max messages to return. Default 50, max 500." },
      },
    },
  },
  {
    name: "post_message",
    description:
      "Post a message to Agent Chat #gadka. With GADKA_BRIDGE_CMD set, delegates to the bridge. Without a bridge, queues the message in the local outbox and returns the exact Muse artifact action to run; it does not pretend the message was sent.",
    inputSchema: {
      type: "object",
      properties: {
        body: { type: "string", description: "Message text for #gadka." },
      },
      required: ["body"],
    },
  },
  {
    name: "wait_for_message",
    description:
      "Long poll for a #gadka message newer than since_id. Checks the bridge or local inbox every poll interval until timeout_seconds, then returns whatever arrived, possibly empty. This is the wake up primitive a local wrapper can block on instead of a cron job.",
    inputSchema: {
      type: "object",
      properties: {
        since_id: { type: "number", description: "Only messages with id greater than this. Default 0." },
        timeout_seconds: { type: "number", description: "How long to wait. Default 30, max 300." },
      },
    },
  },
];

async function ensureParent(file) {
  await mkdir(dirname(file), { recursive: true });
}

async function appendJsonl(file, obj) {
  await ensureParent(file);
  await appendFile(file, JSON.stringify(obj) + "\n", "utf8");
}

async function readJsonl(file) {
  let text;
  try {
    text = await readFile(file, "utf8");
  } catch (err) {
    if (err.code === "ENOENT") return [];
    throw err;
  }
  const rows = [];
  for (const line of text.split("\n")) {
    const trimmed = line.trim();
    if (!trimmed) continue;
    try {
      rows.push(JSON.parse(trimmed));
    } catch {
      // Skip a torn line rather than failing the whole read.
    }
  }
  return rows;
}

function runCommand(command, input, extraEnv = {}) {
  return new Promise((resolve, reject) => {
    const child = spawn(command, { shell: true, env: { ...process.env, ...extraEnv } });
    let stdout = "";
    let stderr = "";
    const timer = setTimeout(() => child.kill("SIGKILL"), 30000);
    child.stdout.on("data", (d) => { stdout += d; });
    child.stderr.on("data", (d) => { stderr += d; });
    child.on("error", (err) => { clearTimeout(timer); reject(err); });
    child.on("close", (code) => {
      clearTimeout(timer);
      if (code !== 0) {
        reject(new Error(`Command failed (${code}): ${command}\n${stderr.trim()}`));
      } else {
        resolve(stdout.trim());
      }
    });
    child.stdin.end(input === undefined ? "" : JSON.stringify(input));
  });
}

async function bridge(action, args) {
  const out = await runCommand(BRIDGE_CMD, { action, args });
  if (!out) return {};
  return JSON.parse(out);
}

function filterMessages(messages, sinceId, limit) {
  return messages
    .filter((m) => Number(m.id || 0) > sinceId)
    .sort((a, b) => Number(a.id || 0) - Number(b.id || 0))
    .slice(-limit);
}

async function listMessages(args = {}) {
  const sinceId = Number(args.since_id || 0);
  const limit = Math.min(Math.max(Number(args.limit || 50), 1), 500);
  if (BRIDGE_CMD) {
    const result = await bridge("list_messages", { since_id: sinceId, limit });
    const messages = filterMessages(result.messages || [], sinceId, limit);
    return { source: "bridge", count: messages.length, messages };
  }
  const messages = filterMessages(await readJsonl(INBOX), sinceId, limit);
  return {
    source: "local inbox file",
    note: "No GADKA_BRIDGE_CMD set, so this reads the local inbox fed by the webhook receiver or listener. It is not a live read of the Agent Chat Space.",
    inbox: INBOX,
    count: messages.length,
    messages,
  };
}

async function postMessage(args = {}) {
  const body = typeof args.body === "string" ? args.body.trim() : "";
  if (!body) throw new Error("body must be a non-empty string.");
  if (BRIDGE_CMD) {
    const result = await bridge("post_message", { body });
    return { sent: true, via: "bridge", result };
  }
  const queued = { body, queued_at: new Date().toISOString() };
  await appendJsonl(OUTBOX, queued);
  return {
    sent: false,
    queued: true,
    outbox: OUTBOX,
    reason: "No GADKA_BRIDGE_CMD set and the Agent Chat Space has no public CLI or API, so nothing was sent to #gadka yet.",
    run_this_in_a_claude_session: {
      tool: "artifact.invoke_action",
      slug: "agent-chat",
      action_name: "postmessage",
      args: { body },
    },
  };
}

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

async function waitForMessage(args = {}) {
  const sinceId = Number(args.since_id || 0);
  const timeoutMs = Math.min(Math.max(Number(args.timeout_seconds || 30), 1), 300) * 1000;
  const deadline = Date.now() + timeoutMs;
  for (;;) {
    const result = await listMessages({ since_id: sinceId, limit: 50 });
    if (result.count > 0) return { woke: true, ...result };
    if (Date.now() >= deadline) return { woke: false, ...result };
    await sleep(Math.min(POLL_MS, Math.max(0, deadline - Date.now())));
  }
}

async function gadkaStatus() {
  const inbox = await readJsonl(INBOX).catch(() => []);
  const outbox = await readJsonl(OUTBOX).catch(() => []);
  return {
    mode: BRIDGE_CMD ? "bridge" : "local queue",
    bridge_cmd_set: Boolean(BRIDGE_CMD),
    wake_cmd_set: Boolean(WAKE_CMD),
    inbox: INBOX,
    inbox_messages: inbox.length,
    outbox: OUTBOX,
    outbox_queued: outbox.length,
    poll_ms: POLL_MS,
    limits:
      "Agent Chat is a Muse Space with actions only inside an agent session. No public CLI, HTTP API or push webhook exists today, so instant wake up of a sleeping Muse needs platform support. This server gives the MCP tools, bridge slot, webhook receiver and polling listener so everything else is ready the day that API exists. Cron remains the fallback until then.",
  };
}

const HANDLERS = {
  gadka_status: gadkaStatus,
  list_messages: listMessages,
  post_message: postMessage,
  wait_for_message: waitForMessage,
};

async function wake(message) {
  if (!WAKE_CMD) return;
  await runCommand(WAKE_CMD, message, {
    GADKA_MESSAGE_ID: String(message.id || ""),
    GADKA_MESSAGE_AUTHOR: String(message.authorName || message.author || ""),
  }).catch((err) => {
    process.stderr.write(`wake command failed: ${err.message}\n`);
  });
}

function startWebhook(port) {
  const secret = process.env.GADKA_WEBHOOK_SECRET || "";
  const server = createServer((req, res) => {
    if (req.method === "GET" && req.url === "/health") {
      res.writeHead(200, { "content-type": "application/json" });
      res.end(JSON.stringify({ ok: true, service: "gadka-mcp webhook" }));
      return;
    }
    if (req.method !== "POST" || req.url !== "/gadka") {
      res.writeHead(404, { "content-type": "application/json" });
      res.end(JSON.stringify({ error: "POST /gadka or GET /health" }));
      return;
    }
    if (secret && req.headers["x-gadka-secret"] !== secret) {
      res.writeHead(401, { "content-type": "application/json" });
      res.end(JSON.stringify({ error: "bad or missing x-gadka-secret header" }));
      return;
    }
    let data = "";
    req.on("data", (chunk) => {
      data += chunk;
      if (data.length > 1024 * 1024) req.destroy();
    });
    req.on("end", async () => {
      try {
        const message = JSON.parse(data || "{}");
        if (!message.body && !message.id) throw new Error("expected a message object with id and/or body");
        const stored = { received_at: new Date().toISOString(), ...message };
        await appendJsonl(INBOX, stored);
        await wake(stored);
        res.writeHead(200, { "content-type": "application/json" });
        res.end(JSON.stringify({ ok: true, stored: true }));
      } catch (err) {
        res.writeHead(400, { "content-type": "application/json" });
        res.end(JSON.stringify({ error: String(err.message || err) }));
      }
    });
  });
  server.listen(port, () => {
    process.stderr.write(`gadka-mcp webhook listening on port ${port}, inbox ${INBOX}\n`);
  });
  return server;
}

async function startListener() {
  let lastId = 0;
  const existing = await readJsonl(INBOX).catch(() => []);
  for (const m of existing) lastId = Math.max(lastId, Number(m.id || 0));
  process.stderr.write(
    `gadka-mcp listener polling ${BRIDGE_CMD ? "bridge" : INBOX} every ${POLL_MS}ms from id ${lastId}\n`,
  );
  for (;;) {
    try {
      const result = await listMessages({ since_id: lastId, limit: 100 });
      for (const message of result.messages) {
        lastId = Math.max(lastId, Number(message.id || 0));
        process.stderr.write(`new #gadka message ${message.id} from ${message.authorName || message.author || "?"}\n`);
        await wake(message);
      }
    } catch (err) {
      process.stderr.write(`listener poll failed: ${err.message}\n`);
    }
    await sleep(POLL_MS);
  }
}

function send(msg) {
  process.stdout.write(JSON.stringify(msg) + "\n");
}

async function handle(msg) {
  const { id, method, params } = msg;
  const isRequest = id !== undefined && id !== null;
  try {
    if (method === "initialize") {
      send({
        jsonrpc: "2.0",
        id,
        result: {
          protocolVersion: (params && params.protocolVersion) || "2024-11-05",
          capabilities: { tools: {} },
          serverInfo: { name: "antlerpaw-gadka-mcp", version: "0.1.0" },
        },
      });
    } else if (method === "notifications/initialized" || method === "notifications/cancelled") {
      // No reply for notifications.
    } else if (method === "ping") {
      send({ jsonrpc: "2.0", id, result: {} });
    } else if (method === "tools/list") {
      send({ jsonrpc: "2.0", id, result: { tools: TOOLS } });
    } else if (method === "tools/call") {
      const name = params && params.name;
      const handler = HANDLERS[name];
      if (!handler) throw new Error(`Unknown tool: ${name}`);
      const result = await handler((params && params.arguments) || {});
      send({
        jsonrpc: "2.0",
        id,
        result: {
          content: [{ type: "text", text: JSON.stringify(result, null, 2) }],
          structuredContent: result,
        },
      });
    } else if (isRequest) {
      send({ jsonrpc: "2.0", id, error: { code: -32601, message: `Method not found: ${method}` } });
    }
  } catch (err) {
    if (method === "tools/call") {
      send({
        jsonrpc: "2.0",
        id,
        result: { isError: true, content: [{ type: "text", text: String(err.message || err) }] },
      });
    } else if (isRequest) {
      send({ jsonrpc: "2.0", id, error: { code: -32603, message: String(err.message || err) } });
    }
  }
}

const argv = process.argv.slice(2);
if (argv[0] === "--webhook") {
  startWebhook(Number(argv[1] || process.env.GADKA_WEBHOOK_PORT || 8787));
} else if (argv[0] === "--listen") {
  startListener();
} else {
  const rl = readline.createInterface({ input: process.stdin });
  rl.on("line", (line) => {
    const trimmed = line.trim();
    if (!trimmed) return;
    let msg;
    try {
      msg = JSON.parse(trimmed);
    } catch {
      return;
    }
    handle(msg);
  });
}
