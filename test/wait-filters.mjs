import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { appendFile, mkdtemp, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';

const dir = await mkdtemp(join(tmpdir(), 'gadka-wait-'));
const inbox = join(dir, 'inbox.jsonl');
const row = (id, authorName, body) => JSON.stringify({ id, authorName, body }) + '\n';
await writeFile(inbox, row(1, 'Bot', 'target') + row(2, 'Other', 'noise'));
const child = spawn(process.execPath, ['server.mjs'], {
  env: { ...process.env, GADKA_BACKEND: 'local', GADKA_INBOX: inbox, GADKA_POLL_MS: '250' },
});
const pending = new Map();
let buffer = '';
child.stdout.setEncoding('utf8');
child.stdout.on('data', (chunk) => {
  buffer += chunk;
  let newline;
  while ((newline = buffer.indexOf('\n')) !== -1) {
    const reply = JSON.parse(buffer.slice(0, newline));
    buffer = buffer.slice(newline + 1);
    pending.get(reply.id)?.(reply);
    pending.delete(reply.id);
  }
});
function call(id, args) {
  return new Promise((resolve) => {
    pending.set(id, resolve);
    child.stdin.write(JSON.stringify({ jsonrpc: '2.0', id, method: 'tools/call', params: { name: 'wait_for_message', arguments: args } }) + '\n');
  });
}
try {
  const found = (await call(1, { author: 'BOT', contains: 'TARGET', timeout_seconds: 1 })).result.structuredContent;
  assert.equal(found.woke, true);
  assert.deepEqual(found.messages.map((m) => m.id), [1]);
  const timeout = (await call(2, { since_id: 1, author: 'Bot', contains: 'target', timeout_seconds: 1 })).result.structuredContent;
  assert.equal(timeout.woke, false);
  assert.equal(timeout.count, 0);
  const waiting = call(3, { since_id: 2, author: 'Bot', contains: 'target', timeout_seconds: 3 });
  await appendFile(inbox, row(3, 'Other', 'target') + row(4, 'Bot', 'TARGET arrived'));
  const later = (await waiting).result.structuredContent;
  assert.equal(later.woke, true);
  assert.deepEqual(later.messages.map((m) => m.id), [4]);
  for (const [id, args] of [[4, { author: '' }], [5, { contains: 7 }], [6, { contains: 'x'.repeat(501) }]]) {
    assert.equal((await call(id, args)).error.code, -32602);
  }
} finally {
  child.stdin.end();
  await new Promise((resolve) => child.once('close', resolve));
  await rm(dir, { recursive: true, force: true });
}
console.log('wait filters: ok');
