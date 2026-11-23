#!/usr/bin/env node
/**
 * A rolling restart of an S3 option B cluster under load, with no failed call (ADB#3
 * follow-up: a roll took A3T down for over an hour while the system partition rebuilt).
 *
 * Three nodes (object storage: a local directory). Writers STORE and readers RECALL
 * through any node, as a load balancer would: a node being stopped leaves the pool at
 * once (Kubernetes drops a terminating pod from the Service), a refused connection
 * goes to the next node. Then each node in turn gets SIGTERM — it hands its partitions
 * (the system partition too) to their replicas while still serving, then exits — and
 * starts again; the control plane gives it its share back, one warm copy at a time.
 *
 * Passes when: no call failed, each drain handed everything over (none timed out), the
 * longest stretch without an acknowledged write stayed under --max-gap-ms, every
 * acknowledged key reads back, and the system partition moved at least once.
 *
 *   node tests/cluster-rolling.mjs --adb <adb bin> [--partitions 8] [--writers 8] [--readers 4] [--max-gap-ms 5000]
 */
import { spawn } from 'node:child_process';
import { mkdtempSync, rmSync, readFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { createServer as netServer } from 'node:net';

const args = Object.fromEntries(process.argv.slice(2).reduce((a, v, i, all) => (v.startsWith('--') ? [...a, [v.slice(2), all[i + 1]]] : a), []));
if (!args.adb) {
  console.error('usage: cluster-rolling.mjs --adb <adb bin> [--partitions 8] [--writers 8] [--readers 4] [--max-gap-ms 5000]');
  process.exit(2);
}
const PARTS = Number(args.partitions ?? 8);
const W = Number(args.writers ?? 8);
const R = Number(args.readers ?? 4);
const MAX_GAP = Number(args['max-gap-ms'] ?? 5000);
const SYS = String(PARTS);
const sleep = ms => new Promise(r => setTimeout(r, ms));
const freePort = () => new Promise(res => { const s = netServer(); s.listen(0, '127.0.0.1', () => { const p = s.address().port; s.close(() => res(p)); }); });

const tmp = mkdtempSync(join(tmpdir(), 'cluster-rolling-'));
const cold = join(tmp, 'cold');
const nodes = [];
for (let id = 1; id <= 3; id++) nodes.push({ id, dir: join(tmp, `n${id}`), http: await freePort(), flight: await freePort(), control: await freePort(), log: join(tmp, `n${id}.log`) });
const peers = nodes.map(n => `${n.id}=http://127.0.0.1:${n.control}`).join(',');
const url = n => `http://127.0.0.1:${n.http}`;

function start(n) {
  const out = require_fs_append(n.log);
  n.proc = spawn(args.adb, ['--data-dir', n.dir, 'serve-http', '--host', '127.0.0.1', '--port', String(n.http), '--flight-port', String(n.flight)], {
    env: {
      ...process.env,
      RUST_LOG: process.env.RUST_LOG ?? 'warn,adb=info,adb_cli=info,adb_cluster=info,adb_executor::partitioned=info',
      ADB_NODE_ID: String(n.id), ADB_CONTROL_PEERS: peers, ADB_CONTROL_PORT: String(n.control),
      ADB_ADVERTISE: url(n), ADB_ADVERTISE_FLIGHT: `http://127.0.0.1:${n.flight}`,
      ADB_PARTITIONS: String(PARTS), ADB_COLD_URI: `file://${cold}`,
      ADB_START_GRACE_SECS: '10', ADB_REBALANCE_SETTLE_SECS: '5', ADB_REBALANCE_SECS: '2',
      ADB_DRAIN_SECS: '60',
    },
    stdio: ['ignore', out, out],
  });
  n.up = true;
  n.exited = new Promise(res => n.proc.on('exit', (code, sig) => res({ code, sig })));
}
import { openSync } from 'node:fs';
function require_fs_append(p) { return openSync(p, 'a'); }

async function controlMap() {
  for (const n of nodes) {
    if (!n.up) continue;
    try {
      const r = await fetch(`http://127.0.0.1:${n.control}/control/map`, { signal: AbortSignal.timeout(2000) });
      if (r.ok) return await r.json();
    } catch {}
  }
  return null;
}
const owned = (m, id) => Object.entries(m?.assignments ?? {}).filter(([, a]) => a.owner === id).map(([p]) => p);

async function ready(n, ms = 180000) {
  const t = Date.now();
  while (Date.now() - t < ms) {
    try { if ((await fetch(`${url(n)}/ready`, { signal: AbortSignal.timeout(1000) })).ok) return; } catch {}
    await sleep(250);
  }
  throw new Error(`node ${n.id} not ready`);
}

// Balanced: every node owns its share (±1) and no partition is without a replica.
async function balanced(ms = 240000) {
  const t = Date.now();
  const share = Math.floor((PARTS + 1) / 3);
  while (Date.now() - t < ms) {
    const m = await controlMap();
    const a = Object.values(m?.assignments ?? {});
    if (a.length === PARTS + 1 && a.every(x => x.replica) && nodes.every(n => owned(m, n.id).length >= share - 1 && owned(m, n.id).length <= share + 1)) return m;
    await sleep(1000);
  }
  throw new Error('the cluster did not rebalance');
}

const H = { 'content-type': 'application/json' };
let turn = 0;
const pool = () => nodes.filter(n => n.up && n.inPool);
async function call(aql) {
  const tried = new Set();
  for (;;) {
    const live = pool().filter(n => !tried.has(n.id));
    if (!live.length) throw new Error('no node left to try');
    const n = live[turn++ % live.length];
    tried.add(n.id);
    let r;
    try {
      r = await fetch(`${url(n)}/query`, { method: 'POST', headers: H, body: JSON.stringify({ query: aql }), signal: AbortSignal.timeout(15000) });
    } catch (e) {
      if (/fetch failed|ECONNREFUSED|ECONNRESET|socket/.test(String(e.cause?.code ?? e.message))) continue; // the balancer's next node
      throw e;
    }
    const j = await r.json();
    if (!j.success) throw new Error(`node ${n.id}: ${j.error ?? r.status}`);
    return j.data;
  }
}

const run = Date.now().toString(36);
const NSN = 32;
const ns = i => `roll-${run}-${i % NSN}`;
const acked = [];
const failures = [];
let next = 0, lastAck = Date.now(), maxGap = 0, gapNote = '', writes = 0, reads = 0, stop = false, phase = 'warm-up';

async function writer() {
  while (!stop) {
    const i = next++;
    try {
      await call(`STORE INTO SEMANTIC (key = "k${i}", n = ${i}) NAMESPACE "${ns(i)}"`);
      const now = Date.now();
      if (now - lastAck > maxGap) { maxGap = now - lastAck; gapNote = phase; }
      lastAck = now;
      acked.push(i);
      writes++;
    } catch (e) {
      failures.push(`[${phase}] write k${i}: ${String(e.message ?? e).slice(0, 200)}`);
    }
  }
}
async function reader() {
  while (!stop) {
    const i = Math.floor(Math.random() * NSN);
    try {
      await call(`RECALL FROM SEMANTIC WHERE n >= 0 NAMESPACE "${ns(i)}" LIMIT 5`);
      reads++;
    } catch (e) {
      failures.push(`[${phase}] read: ${String(e.message ?? e).slice(0, 200)}`);
    }
    await sleep(20);
  }
}

let ok = true;
const check = (cond, what) => { console.log(`${cond ? '✓' : '✗'} ${what}`); if (!cond) ok = false; };
try {
  for (const n of nodes) start(n);
  for (const n of nodes) { await ready(n); n.inPool = true; }
  let m = await balanced();
  console.log(`cluster up: p${SYS} on node ${m.assignments[SYS].owner}, replica ${m.assignments[SYS].replica}`);
  const load = [...Array(W)].map(writer).concat([...Array(R)].map(reader));
  await sleep(5000);
  let sysMoves = 0;
  for (const n of nodes) {
    m = await controlMap();
    const before = owned(m, n.id);
    const hadSys = before.includes(SYS);
    phase = `drain node ${n.id}`;
    n.inPool = false; // as Kubernetes drops a terminating pod from the Service
    const t0 = Date.now();
    n.proc.kill('SIGTERM');
    const { code, sig } = await n.exited;
    n.up = false;
    const drained = readFileSync(n.log, 'utf8').split('\n').filter(l => /drain:/.test(l)).pop() ?? '';
    console.log(`node ${n.id} (owned ${before.length}${hadSys ? `, p${SYS}` : ''}) stopped in ${Date.now() - t0} ms (exit ${code ?? sig}): ${drained.replace(/^.*drain: /, '')}`);
    check(/handed over/.test(drained), `node ${n.id}: every partition handed over before it stopped`);
    m = await controlMap();
    if (hadSys) { sysMoves++; console.log(`  p${SYS} now on node ${m.assignments[SYS].owner}`); }
    phase = `restart node ${n.id}`;
    start(n);
    await ready(n);
    n.inPool = true;
    phase = `rebalance after node ${n.id}`;
    m = await balanced();
    console.log(`  rebalanced: owners ${nodes.map(x => `${x.id}:${owned(m, x.id).length}`).join(' ')}, p${SYS} on node ${m.assignments[SYS].owner}`);
    await sleep(3000);
  }
  phase = 'after';
  await sleep(3000);
  stop = true;
  await Promise.all(load);
  console.log(`load: ${writes} writes, ${reads} reads; longest stretch without a write: ${maxGap} ms (${gapNote})`);
  check(failures.length === 0, `no failed call (${failures.length})`);
  for (const f of failures.slice(0, 15)) console.log(`    ${f}`);
  check(maxGap <= MAX_GAP, `longest stretch without an acknowledged write ≤ ${MAX_GAP} ms`);
  check(sysMoves >= 1, `the system partition moved during the roll (${sysMoves})`);
  // Every acknowledged write reads back.
  const want = new Set(acked);
  for (let k = 0; k < NSN; k++) {
    const d = await call(`RECALL FROM SEMANTIC WHERE n >= 0 NAMESPACE "${ns(k)}" LIMIT 100000`);
    for (const r of d?.data?.records ?? d?.records ?? []) want.delete(r.data?.n ?? r.n);
  }
  check(want.size === 0, `every acknowledged write reads back (${acked.length} acked, ${want.size} missing)`);
} catch (e) {
  console.log(`✗ ${e.stack ?? e}`);
  ok = false;
} finally {
  stop = true;
  for (const n of nodes) if (n.up) n.proc.kill('SIGKILL');
  await sleep(500);
  if (ok) rmSync(tmp, { recursive: true, force: true });
  else console.log(`logs kept in ${tmp}`);
}
process.exit(ok ? 0 : 1);
