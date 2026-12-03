'use strict';

const test = require('node:test');
const assert = require('node:assert');
const { decode } = require('@msgpack/msgpack');
const { Writer, GROW_AFTER_MIN, GROW_AFTER_MAX } = require('../lib/writer');
const { RowTyper } = require('../lib/rows');

// Every writer a test makes is closed after it, pass or fail: a test that
// throws before its own close() must fail, not keep the file alive on the
// flush interval.
const writers = new Set();
test.afterEach(async () => {
  for (const w of writers) if (!w.closed) await w.close(50);
  writers.clear();
});

function setup(opts, responder) {
  const posts = [];
  const typer = new RowTyper({});
  const writer = new Writer(Object.assign({
    flushIntervalMs: 20,
    batchSize: 1000,
    post: async (db, body) => {
      const decoded = decode(body, { useBigInt64: true });
      posts.push({ db, decoded });
      return responder(posts.length, decoded);
    },
  }, opts));
  writers.add(writer);
  const send = (payload, extra) => new Promise((resolve) => {
    const msg = Object.assign({ payload }, extra);
    const t = typer.type(msg, { measurement: 'm', database: 'db' });
    const h = writer.handle((err) => resolve(err ? Object.assign(err, { written: h.written }) : null));
    if (writer.enqueue(t.group, h)) t.commit();
  });
  return { writer, posts, send };
}

const ok = () => ({ status: 204, headers: {}, body: Buffer.alloc(0) });

test('done only after 204; batches across messages', async () => {
  const { writer, posts, send } = setup({}, ok);
  const results = await Promise.all([send({ a: 1 }), send({ a: 2 }), send([{ a: 3 }, { a: 4 }])]);
  assert.deepStrictEqual(results, [null, null, null]);
  assert.strictEqual(posts.length, 1);
  assert.deepStrictEqual(posts[0].decoded.columns.a, [1, 2, 3, 4]);
  await writer.close(100);
});

test('messages to two measurements each complete after their own batch', async () => {
  const { writer, posts, send } = setup({}, ok);
  const err = await send({ a: 1 }, { measurement: 'x' }).then(() => send({ rows: [{ b: 1 }], measurement: 'y' }));
  assert.strictEqual(err, null);
  assert.strictEqual(posts.length, 2);
  await writer.close(100);
});

test('fenced 503 is resent and then succeeds', async () => {
  const { writer, posts, send } = setup({}, (n) => (n === 1
    ? { status: 503, headers: { 'x-arc-ingest-fenced': '1', 'retry-after': '0' }, body: Buffer.alloc(0) }
    : ok()));
  assert.strictEqual(await send({ a: 1 }), null);
  assert.strictEqual(posts.length, 2);
  await writer.close(100);
});

test('unmarked 503 (Arc 26.x) is reported, not resent', async () => {
  const { writer, posts, send } = setup({}, () => ({ status: 503, headers: {}, body: Buffer.from('{"error":"Write rejected (server shutting down)"}') }));
  const err = await send({ a: 1 });
  assert.ok(err);
  assert.match(err.message, /not resent/);
  assert.strictEqual(err.arc.status, 503);
  assert.strictEqual(posts.length, 1);
  await writer.close(100);
});

test('ambiguous transport error is reported; connect refused is resent', async () => {
  let n = 0;
  const { writer, posts, send } = setup({}, () => {
    n++;
    if (n === 1) throw Object.assign(new Error('refused'), { code: 'ECONNREFUSED', bodySent: false });
    if (n === 2) return ok();
    throw Object.assign(new Error('reset'), { code: 'ECONNRESET', bodySent: true });
  });
  writer.maxBackoffMs = 10;
  writer.keys.clear();
  const first = await send({ a: 1 });
  assert.strictEqual(first, null);
  const second = await send({ a: 2 });
  assert.ok(second);
  assert.strictEqual(posts.length, 3);
  await writer.close(100);
});

test('413 splits the batch until it fits', async () => {
  const { writer, posts, send } = setup({ flushIntervalMs: 50 }, (_, d) => (d.columns.a.length > 2 ? { status: 413, headers: {}, body: Buffer.alloc(0) } : ok()));
  try {
    const err = await send([{ a: 1 }, { a: 2 }, { a: 3 }, { a: 4 }, { a: 5 }]);
    assert.strictEqual(err, null);
    const written = posts.filter((p) => p.decoded.columns.a.length <= 2).flatMap((p) => p.decoded.columns.a);
    assert.deepStrictEqual(written, [1, 2, 3, 4, 5]);
  } finally {
    await writer.close(100);
  }
});

// The 400s Arc 26.09.4 answers when a compressed batch expands past
// server.max_payload_size: gzip (any limit; the size in the text is the
// limit's), then zstd under a 2 MB limit (the node's default on Node.js with
// zstd); from 2 MB up zstd answers like gzip.
for (const error of [
  'Invalid gzip compression: decompressed payload exceeds 2MB limit',
  'Invalid zstd compression: failed to decompress zstd: decompressed size exceeds configured limit',
  'Invalid zstd compression: failed to decompress zstd: window size exceeded',
]) {
  test(`Arc decompressed-size 400 splits the batch until it fits (${error})`, async () => {
    const { writer, posts, send } = setup({ flushIntervalMs: 50 }, (_, d) => (d.columns.a.length > 2
      ? { status: 400, headers: {}, body: Buffer.from(JSON.stringify({ error })) }
      : ok()));
    try {
      const err = await send([{ a: 1 }, { a: 2 }, { a: 3 }, { a: 4 }, { a: 5 }]);
      assert.strictEqual(err, null);
      const written = posts.filter((p) => p.decoded.columns.a.length <= 2).flatMap((p) => p.decoded.columns.a);
      assert.deepStrictEqual(written, [1, 2, 3, 4, 5]);
    } finally {
      await writer.close(100);
    }
  });
}

test('a single row over the decompressed-size limit fails instead of splitting forever', async () => {
  const { writer, posts, send } = setup({ flushIntervalMs: 50 }, () => (
    { status: 400, headers: {}, body: Buffer.from('{"error":"Invalid zstd compression: failed to decompress zstd: decompressed size exceeds configured limit"}') }));
  try {
    const err = await send([{ a: 1 }]);
    assert.ok(err);
    assert.match(err.message, /decompressed size exceeds configured limit/);
    assert.strictEqual(posts.length, 1);
  } finally {
    await writer.close(100);
  }
});

// The pause (#13). While paused the writer sends an empty write to Arc (the
// injected authProbe) every authProbeMs; Arc's permission check answers it
// before the handler, which refuses an empty body with 400.
const answer = (status, error, headers) => ({ status, headers: headers || {}, body: Buffer.from(error === undefined ? '' : JSON.stringify({ success: false, error })) });
const doorRefused = () => answer(403, 'Permission denied: write required');
const unauthorized = () => answer(401, 'Authentication required');
const emptyPayload = () => answer(400, 'Empty payload');
const until = async (pred, ms = 3000) => {
  const t0 = Date.now();
  while (!pred()) {
    if (Date.now() - t0 > ms) throw new Error(`condition not met within ${ms} ms`);
    await new Promise((r) => setTimeout(r, 2));
  }
};
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
// A probe recorder. `answer` is a function returning the response, or throwing.
// The holdAt-th probe waits for release() before it answers, so a test can
// count probes without racing the next tick.
function prober(first) {
  const p = { calls: [], answer: first, active: 0, maxActive: 0, gate: null, holdAt: 0, release: () => {} };
  p.fn = async (db) => {
    p.calls.push(db);
    const n = p.calls.length;
    p.active++;
    p.maxActive = Math.max(p.maxActive, p.active);
    try {
      if (p.holdAt === n) await new Promise((r) => { p.release = r; });
      if (p.gate) await p.gate;
      return p.answer();
    } finally {
      p.active--;
    }
  };
  return p;
}
const written = (posts) => posts.flatMap((p) => p.decoded.columns.a);

test('a door 403 pauses; each probe is one empty write, and no batch is resent while paused', async () => {
  const probe = prober(doorRefused);
  const batches = [];
  probe.holdAt = 4;
  const { writer, posts, send } = setup({ authProbeMs: 15, authProbe: probe.fn, onBatch: (i) => batches.push(i.action) }, doorRefused);
  let settled = false;
  const p = send({ a: 1 }).then((r) => { settled = true; return r; });
  await until(() => probe.calls.length === 4);
  assert.strictEqual(writer.paused, true);
  assert.strictEqual(posts.length, 1, 'only the refused batch was posted');
  assert.deepStrictEqual(batches, ['auth']);
  assert.deepStrictEqual(probe.calls, ['db', 'db', 'db', 'db'], 'the probe names the refused batch\'s database');
  assert.strictEqual(settled, false);
  assert.strictEqual(writer.rows, 1);
  await writer.close(100);
  probe.release();
  assert.match((await p).message, /still buffered/);
});

for (const [name, resumeWith] of [['400 (Arc refused the empty body)', emptyPayload], ['400 in other words', () => answer(400, 'something else')], ['204', ok], ['200', () => answer(200)]]) {
  test(`a probe answered ${name} resumes; the held rows go once, in order`, async () => {
    let canWrite = false;
    const probe = prober(doorRefused);
    probe.holdAt = 2;
    const { writer, posts, send } = setup({ authProbeMs: 15, authProbe: probe.fn }, () => (canWrite ? ok() : doorRefused()));
    try {
      const first = send(rowsOf(1, 3));
      await until(() => writer.paused);
      const second = send(rowsOf(4, 2));
      await until(() => probe.calls.length === 2);
      assert.strictEqual(posts.length, 1);
      probe.answer = () => { canWrite = true; return resumeWith(); };
      probe.release();
      assert.strictEqual(await within(first), null);
      assert.strictEqual(await within(second), null);
      assert.strictEqual(writer.paused, false);
      assert.strictEqual(probe.calls.length, 2);
      assert.strictEqual(posts.length, 2);
      assert.deepStrictEqual(written(posts.slice(1)), [1, 2, 3, 4, 5]);
      assert.strictEqual(writer.lastProblem, null);
    } finally {
      await writer.close(100);
    }
  });
}

const connRefused = () => { throw Object.assign(new Error('connect ECONNREFUSED'), { code: 'ECONNREFUSED', bodySent: false }); };
const timedOut = () => { throw Object.assign(new Error('request timed out'), { code: 'ETIMEDOUT', bodySent: true }); };
for (const [name, stayWith] of [
  ['401', unauthorized],
  ['403 at the door', doorRefused],
  ['403 for one measurement', () => answer(403, 'access denied: no write permission for db.m')],
  ['403 without a body', () => answer(403)],
  ['404', () => answer(404)],
  ['405', () => answer(405)],
  ['413', () => answer(413)],
  ['500', () => answer(500, 'x')],
  ['502', () => answer(502)],
  ['503 unmarked', () => answer(503, 'Write rejected (server shutting down)')],
  ['503 hub_unavailable', () => ({ status: 503, headers: {}, body: Buffer.from('{"error":"Permission store unavailable; retry later","reason":"hub_unavailable"}') })],
  ['503 fenced', () => answer(503, 'x', { 'x-arc-ingest-fenced': '1', 'retry-after': '0' })],
  ['503 refused', () => answer(503, 'x', { 'x-arc-ingest-refused': 'wal_disk', 'retry-after': '0' })],
  ['connection refused', connRefused],
  ['timeout', timedOut],
]) {
  test(`a probe answered ${name} keeps the writer paused and sends nothing`, async () => {
    const probe = prober(stayWith);
    probe.holdAt = 3;
    const { writer, posts, send } = setup({ authProbeMs: 10, authProbe: probe.fn }, doorRefused);
    const p = send({ a: 1 });
    await until(() => probe.calls.length === 3);
    assert.strictEqual(writer.paused, true);
    assert.strictEqual(posts.length, 1);
    assert.strictEqual(writer.rows, 1);
    await writer.close(100);
    probe.release();
    assert.match((await p).message, /still buffered/);
  });
}

test('a 401 pause resumes on the same empty-write answer', async () => {
  let valid = false;
  const probe = prober(unauthorized);
  probe.holdAt = 2;
  const { writer, posts, send } = setup({ authProbeMs: 15, authProbe: probe.fn }, () => (valid ? ok() : unauthorized()));
  try {
    const p = send({ a: 1 });
    await until(() => probe.calls.length === 2);
    assert.match(writer.lastProblem, /^auth: 401/);
    probe.answer = () => { valid = true; return emptyPayload(); };
    probe.release();
    assert.strictEqual(await within(p), null);
    assert.strictEqual(posts.length, 2);
  } finally {
    await writer.close(100);
  }
});

test('a new refusal reason while paused is reported once, not on every probe', async () => {
  const probe = prober(doorRefused);
  const reports = [];
  probe.holdAt = 2;
  const { writer, send } = setup({ authProbeMs: 10, authProbe: probe.fn, onProbe: (i) => reports.push(i) }, doorRefused);
  const p = send({ a: 1 });
  await until(() => probe.calls.length === 2);
  assert.deepStrictEqual(reports, [], 'the same answer as the refused batch is not news');
  probe.answer = unauthorized;
  probe.holdAt = 5;
  probe.release();
  await until(() => probe.calls.length === 5);
  assert.deepStrictEqual(reports, [{ database: 'db', status: 401, reason: '401 Authentication required' }]);
  assert.strictEqual(writer.lastProblem, 'auth: 401 Authentication required');
  probe.answer = connRefused;
  probe.holdAt = 8;
  probe.release();
  await until(() => probe.calls.length === 8);
  assert.deepStrictEqual(reports.map((r) => r.reason), ['401 Authentication required', 'ECONNREFUSED']);
  assert.strictEqual(reports[1].status, 'ECONNREFUSED');
  await writer.close(100);
  probe.release();
  await p;
});

// Another measurement's batch is in flight when one is refused at the door.
function twoKeys(otherAnswer) {
  let release;
  const gate = new Promise((r) => { release = r; });
  let canWrite = false;
  const probe = prober(doorRefused);
  probe.holdAt = 2;
  const batches = [];
  const s = setup({ authProbeMs: 15, authProbe: probe.fn, onBatch: (i) => batches.push(`${i.measurement}:${i.action}`) }, async (_, d) => {
    if (canWrite) return ok();
    if (d.m === 'x') return doorRefused();
    await gate;
    return otherAnswer();
  });
  return Object.assign(s, { probe, batches, release, allow: () => { canWrite = true; } });
}

test('a batch in flight when the pause starts is acknowledged if Arc took it; the writer stays paused', async () => {
  const t = twoKeys(ok);
  try {
    const x = t.send({ rows: [{ a: 1 }], measurement: 'x' });
    const y = t.send({ rows: [{ a: 2 }], measurement: 'y' });
    await until(() => t.writer.paused && t.posts.length === 2);
    t.release();
    assert.strictEqual(await within(y), null);
    assert.strictEqual(t.writer.paused, true);
    t.probe.answer = () => { t.allow(); return emptyPayload(); };
    t.probe.release();
    assert.strictEqual(await within(x), null);
    assert.deepStrictEqual(t.batches, ['x:auth', 'y:ok', 'x:ok']);
    assert.deepStrictEqual(written(t.posts), [1, 2, 1]);
  } finally {
    await t.writer.close(100);
  }
});

test('a batch in flight refused at the door during a pause is held, without a second pause', async () => {
  const t = twoKeys(doorRefused);
  try {
    const x = t.send({ rows: [{ a: 1 }], measurement: 'x' });
    const y = t.send({ rows: [{ a: 2 }], measurement: 'y' });
    await until(() => t.writer.paused && t.posts.length === 2);
    const timer = t.writer.probeTimer;
    t.release();
    await until(() => t.batches.length === 2);
    assert.strictEqual(t.writer.probeTimer, timer, 'the pause keeps its probe timer');
    await until(() => t.probe.calls.length === 2);
    assert.strictEqual(t.probe.maxActive, 1);
    t.probe.answer = () => { t.allow(); return emptyPayload(); };
    t.probe.release();
    assert.deepStrictEqual(await within(Promise.all([x, y])), [null, null]);
    assert.deepStrictEqual(t.batches.sort(), ['x:auth', 'x:ok', 'y:auth', 'y:ok']);
    assert.deepStrictEqual(written(t.posts).sort(), [1, 1, 2, 2], 'each row resent exactly once');
  } finally {
    await t.writer.close(100);
  }
});

test('a door refusal arriving after the writer resumed pauses it again', async () => {
  let release;
  const gate = new Promise((r) => { release = r; });
  const probe = prober(doorRefused);
  let xRefused = false;
  const { writer, posts, send } = setup({ authProbeMs: 15, authProbe: probe.fn }, async (_, d) => {
    if (d.m === 'x' && !xRefused) { xRefused = true; return doorRefused(); }
    if (d.m === 'y' && posts.filter((p) => p.decoded.m === 'y').length === 1) { await gate; return doorRefused(); }
    return ok();
  });
  try {
    const x = send({ rows: [{ a: 1 }], measurement: 'x' });
    const y = send({ rows: [{ a: 2 }], measurement: 'y' });
    await until(() => writer.paused && posts.length === 2);
    probe.answer = emptyPayload;
    assert.strictEqual(await within(x), null);
    assert.strictEqual(writer.paused, false);
    const callsAtResume = probe.calls.length;
    probe.holdAt = callsAtResume + 1;
    release(); // y's late refusal
    await until(() => writer.paused);
    await until(() => probe.calls.length === callsAtResume + 1);
    probe.release();
    assert.strictEqual(await within(y), null);
    assert.deepStrictEqual(posts.map((p) => p.decoded.m), ['x', 'y', 'x', 'y']);
  } finally {
    await writer.close(100);
  }
});

test('drop-oldest while paused fails the dropped message; none of its rows is sent after the pause', async () => {
  let canWrite = false;
  const probe = prober(doorRefused);
  const { writer, posts, send } = setup({ maxBufferRows: 2, authProbeMs: 15, authProbe: probe.fn }, () => (canWrite ? ok() : doorRefused()));
  try {
    const a = send({ a: 1 });
    await until(() => writer.paused);
    const b = send({ a: 2 });
    const c = send({ a: 3 });
    const errA = await within(a);
    assert.match(errA.message, /buffer full/);
    assert.strictEqual(errA.written, 0);
    probe.answer = () => { canWrite = true; return emptyPayload(); };
    assert.deepStrictEqual(await within(Promise.all([b, c])), [null, null]);
    assert.deepStrictEqual(written(posts), [1, 2, 3]);
  } finally {
    await writer.close(100);
  }
});

test('close while paused fails the held rows and stops probing', async () => {
  const probe = prober(doorRefused);
  const { writer, send } = setup({ authProbeMs: 30, authProbe: probe.fn }, doorRefused);
  const p = send({ a: 1 });
  // Close between probes: at least one has answered, none is in flight.
  await until(() => probe.calls.length >= 1 && probe.active === 0);
  const r = await writer.close(1000);
  assert.strictEqual(r.unsent, 1);
  assert.match((await p).message, /still buffered/);
  const calls = probe.calls.length;
  await sleep(60);
  assert.strictEqual(probe.calls.length, calls, 'no probe after close');
  assert.strictEqual(writer.paused, true);
});

test('a probe answer arriving after close does nothing', async () => {
  let release;
  const probe = prober(doorRefused);
  const statuses = [];
  const reports = [];
  const { writer, posts, send } = setup({ authProbeMs: 10, authProbe: probe.fn, onStatus: (s) => statuses.push(s.state), onProbe: (i) => reports.push(i) }, doorRefused);
  const p = send({ a: 1 });
  await until(() => writer.paused);
  probe.gate = new Promise((r) => { release = r; });
  await until(() => probe.active === 1);
  await writer.close(100);
  assert.match((await p).message, /still buffered/);
  const statusCount = statuses.length;
  probe.answer = emptyPayload;
  release();
  await until(() => probe.active === 0);
  await sleep(40);
  assert.strictEqual(posts.length, 1, 'nothing sent after close');
  assert.strictEqual(statuses.length, statusCount, 'no status after close');
  assert.deepStrictEqual(reports, []);
  assert.strictEqual(writer.probeTimer, null);
  assert.strictEqual(writer.paused, true, 'a 400 after close does not resume');
  assert.strictEqual(probe.calls.length, 1);
});

test('a reporting callback that throws does not stop the probes', async () => {
  const probe = prober(unauthorized);
  probe.holdAt = 3;
  let threw = 0;
  const { writer, send } = setup({ authProbeMs: 10, authProbe: probe.fn, onProbe: () => { threw++; throw new Error('boom'); } }, doorRefused);
  const p = send({ a: 1 });
  await until(() => probe.calls.length === 3);
  assert.strictEqual(threw, 1);
  assert.strictEqual(writer.paused, true);
  await writer.close(100);
  probe.release();
  await p;
});

test('while close waits for another batch, a refused probe is not repeated', async () => {
  let releaseY;
  const gateY = new Promise((r) => { releaseY = r; });
  const probe = prober(doorRefused);
  probe.holdAt = 1;
  const { writer, send } = setup({ authProbeMs: 15, authProbe: probe.fn }, async (_, d) => {
    if (d.m === 'x') return doorRefused();
    await gateY;
    return ok();
  });
  const x = send({ rows: [{ a: 1 }], measurement: 'x' });
  const y = send({ rows: [{ a: 2 }], measurement: 'y' });
  await until(() => probe.calls.length === 1);
  const closing = writer.close(1000); // waits for y
  probe.release(); // 403: still refused
  await sleep(80);
  assert.strictEqual(probe.calls.length, 1, 'probed again while closing');
  releaseY();
  await closing;
  assert.strictEqual(await y, null);
  assert.match((await x).message, /still buffered/);
});

test('several refused keys share one pause: one probe at a time', async () => {
  let canWrite = false;
  const probe = prober(doorRefused);
  const { writer, posts, send } = setup({ authProbeMs: 10, maxInFlight: 4, authProbe: probe.fn }, () => (canWrite ? ok() : doorRefused()));
  try {
    const ps = ['x', 'y', 'z'].map((m, i) => send({ rows: [{ a: i }], measurement: m }));
    await until(() => writer.paused && posts.length === 3 && writer.inFlight === 0);
    probe.gate = sleep(30); // a slow answer must not overlap the next tick
    probe.holdAt = 4;
    await until(() => probe.calls.length === 4);
    assert.strictEqual(probe.maxActive, 1);
    assert.strictEqual(posts.length, 3);
    probe.answer = () => { canWrite = true; return emptyPayload(); };
    probe.release();
    assert.deepStrictEqual(await within(Promise.all(ps)), [null, null, null]);
    assert.strictEqual(posts.length, 6);
  } finally {
    await writer.close(100);
  }
});

test('a RBAC 403 for one measurement fails that batch and does not pause the writer', async () => {
  const probe = prober(emptyPayload);
  const { writer, posts, send } = setup({ authProbeMs: 10, authProbe: probe.fn }, () => (
    { status: 403, headers: {}, body: Buffer.from('{"error":"access denied: no write permission for plant.boiler"}') }
  ));
  const err = await Promise.race([send({ a: 1 }), new Promise((r) => setTimeout(() => r(new Error('still pending: the writer paused')), 1000))]);
  assert.match(err.message, /access denied/);
  assert.strictEqual(writer.paused, false);
  assert.strictEqual(posts.length, 1, 'the refused batch is not resent');
  await sleep(40);
  assert.strictEqual(probe.calls.length, 0);
  await writer.close(100);
});

test('buffer overflow drops the oldest and fails its message', async () => {
  let release;
  const gate = new Promise((r) => { release = r; });
  const { writer, send } = setup({ maxBufferRows: 2, maxInFlight: 1, flushIntervalMs: 10000 }, async () => { await gate; return ok(); });
  const a = send({ a: 1 });
  const b = send({ a: 2 });
  const c = send({ a: 3 });
  const errA = await a;
  assert.ok(errA);
  assert.match(errA.message, /buffer full/);
  release();
  const closeP = writer.close(500);
  assert.strictEqual(await b, null);
  assert.strictEqual(await c, null);
  await closeP;
});

test('close flushes buffered rows; rows that cannot be sent fail their message', async () => {
  const { writer, posts, send } = setup({ flushIntervalMs: 60000 }, ok);
  const p = send({ a: 1 });
  await writer.close(500);
  assert.strictEqual(await p, null);
  assert.strictEqual(posts.length, 1);

  const s2 = setup({ flushIntervalMs: 60000 }, () => ({ status: 503, headers: { 'x-arc-ingest-fenced': '1', 'retry-after': '60' }, body: Buffer.alloc(0) }));
  const p2 = s2.send({ a: 1 });
  const r = await s2.writer.close(300);
  const err = await p2;
  assert.ok(err);
  assert.match(err.message, /still buffered/);
  assert.strictEqual(r.unsent, 1);
});

test('one request in flight per measurement keeps order', async () => {
  let inFlightM = 0;
  let maxSeen = 0;
  const { writer, send } = setup({ batchSize: 1, maxInFlight: 4 }, async (_, d) => {
    if (d.m === 'm') {
      inFlightM++;
      maxSeen = Math.max(maxSeen, inFlightM);
      await new Promise((r) => setTimeout(r, 5));
      inFlightM--;
    }
    return ok();
  });
  await Promise.all([1, 2, 3, 4, 5].map((i) => send({ a: i })));
  assert.strictEqual(maxSeen, 1);
  await writer.close(100);
});

test('after close returns, a late refusal fails the batch instead of re-buffering it', async () => {
  let release;
  const gate = new Promise((r) => { release = r; });
  const { writer, send } = setup({ flushIntervalMs: 10 }, async () => {
    await gate;
    return { status: 503, headers: { 'x-arc-ingest-fenced': '1', 'retry-after': '0' }, body: Buffer.alloc(0) };
  });
  const p = send({ a: 1 });
  await new Promise((r) => setTimeout(r, 30));
  const r = await writer.close(50);
  assert.strictEqual(r.inFlight, 1);
  release();
  const err = await p;
  assert.ok(err);
  assert.match(err.message, /node closed/);
  assert.strictEqual(writer.rows, 0);
  assert.strictEqual(writer.retryTimer, null);
  const late = await send({ a: 2 });
  assert.match(late.message, /closed/);
});

test('drop-oldest drops a whole message, never part of it', async () => {
  let release;
  const gate = new Promise((r) => { release = r; });
  const posts = [];
  const { writer, send } = setup({ maxBufferRows: 3, maxInFlight: 1, flushIntervalMs: 10000, batchSize: 100 }, async (_, d) => { posts.push(d); await gate; return ok(); });
  const a = send([{ a: 1 }, { a: 2 }]);
  const b = send({ a: 3 });
  const c = send([{ a: 4 }, { a: 5 }]);
  const errA = await a;
  assert.match(errA.message, /buffer full/);
  release();
  await writer.close(500);
  assert.strictEqual(await b, null);
  assert.strictEqual(await c, null);
  const written = posts.flatMap((p) => p.columns.a);
  assert.ok(!written.includes(1) && !written.includes(2), 'rows of the dropped message were written: ' + written);
});

test('a hot key cannot starve the others with maxInFlight 1', async () => {
  const order = [];
  const { writer, send } = setup({ batchSize: 2, maxInFlight: 1, flushIntervalMs: 10000 }, async (_, d) => { order.push(d.m); await new Promise((r) => setTimeout(r, 2)); return ok(); });
  const ps = [];
  for (let i = 0; i < 10; i++) ps.push(send({ rows: [{ a: i }, { a: i }], measurement: 'hot' }));
  ps.push(send({ rows: [{ b: 1 }, { b: 2 }], measurement: 'cold' }));
  await Promise.all(ps);
  assert.ok(order.indexOf('cold') < order.length - 1, 'cold waited for every hot batch: ' + order.join(','));
  await writer.close(100);
});

test('a message failing after some of its batches were stored reports how many', async () => {
  let n = 0;
  const { writer, send } = setup({ batchSize: 2, maxInFlight: 1 }, () => (++n === 1 ? ok() : { status: 500, headers: {}, body: Buffer.from('{"error":"x"}') }));
  const err = await send([{ a: 1 }, { a: 2 }, { a: 3 }, { a: 4 }]);
  assert.ok(err);
  assert.strictEqual(err.written, 2);
  await writer.close(100);
});

// #14: after a split the key keeps the size Arc accepted. These tests use a
// flush interval no test reaches, so every request comes from the writer
// itself, never from a tick.
const tooLarge = () => ({ status: 413, headers: {}, body: Buffer.alloc(0) });
const sizes = (posts) => posts.map((p) => p.decoded.columns.a.length);
const rowsOf = (from, n) => Array.from({ length: n }, (_, i) => ({ a: from + i }));
const within = (p, ms = 2000) => Promise.race([p, new Promise((_, rej) => setTimeout(() => rej(new Error(`not settled within ${ms} ms`)), ms))]);
const times = (n, v) => Array(n).fill(v);

test('after a split the rest of the queue goes at the size that fit (limit fits a quarter of the batch)', async () => {
  const { writer, posts, send } = setup({ batchSize: 8, flushIntervalMs: 60000 }, (_, d) => (d.columns.a.length > 2 ? tooLarge() : ok()));
  try {
    assert.strictEqual(await within(send(rowsOf(1, 32))), null);
    // 8 and 4 refused, then 2 at a time; after GROW_AFTER_MIN good batches one
    // probe at 4 is refused and the size stays at 2.
    assert.deepStrictEqual(sizes(posts), [8, 4, ...times(GROW_AFTER_MIN, 2), 4, ...times(16 - GROW_AFTER_MIN, 2)]);
    assert.deepStrictEqual(posts.filter((p) => p.decoded.columns.a.length <= 2).flatMap((p) => p.decoded.columns.a), rowsOf(1, 32).map((r) => r.a));
  } finally {
    await writer.close(100);
  }
});

test('the kept size grows back by doubling, up to batchSize, once Arc takes more', async () => {
  let limit = 2;
  const { writer, posts, send } = setup({ batchSize: 8, flushIntervalMs: 60000 }, (_, d) => (d.columns.a.length > limit ? tooLarge() : ok()));
  try {
    assert.strictEqual(await within(send(rowsOf(1, 2 * (GROW_AFTER_MIN - 1)))), null);
    assert.deepStrictEqual(sizes(posts), [8, 4, ...times(GROW_AFTER_MIN - 1, 2)]);
    limit = Infinity;
    posts.length = 0;
    // The size survives between messages while the key is in use.
    assert.strictEqual(await within(send(rowsOf(100, 2 + 4 * GROW_AFTER_MIN))), null);
    assert.strictEqual(await within(send(rowsOf(200, 16))), null);
    assert.deepStrictEqual(sizes(posts), [2, ...times(GROW_AFTER_MIN, 4), 8, 8]);
  } finally {
    await writer.close(100);
  }
});

test('one oversized row fails alone and the rows after it go at full size again', async () => {
  const { writer, posts, send } = setup({ batchSize: 8, flushIntervalMs: 60000 }, (_, d) => (d.columns.a.includes(5) ? tooLarge() : ok()));
  try {
    const results = await within(Promise.all([send(rowsOf(1, 4)), send({ a: 5 }), send(rowsOf(6, 16))]));
    assert.strictEqual(results[0], null);
    assert.match(results[1].message, /413/);
    assert.strictEqual(results[2], null);
    assert.deepStrictEqual(sizes(posts), [8, 4, 4, 2, 1, 8, 8]);
  } finally {
    await writer.close(100);
  }
});

test('an oversized row at the end of a batch does not leave the key at the sizes learned around it', async () => {
  const { writer, posts, send } = setup({ batchSize: 8, flushIntervalMs: 60000 }, (_, d) => (d.columns.a.includes(8) ? tooLarge() : ok()));
  try {
    const results = await within(Promise.all([send(rowsOf(1, 7)), send({ a: 8 }), send(rowsOf(9, 16))]));
    assert.strictEqual(results[0], null);
    assert.match(results[1].message, /413/);
    assert.strictEqual(results[2], null);
    // 1 row fit on the way down, but the rows after the bad one go at 8.
    assert.deepStrictEqual(sizes(posts), [8, 4, 4, 2, 2, 1, 1, 8, 8]);
  } finally {
    await writer.close(100);
  }
});

test('partial batches and resends do not move the kept size', async () => {
  let fence = false;
  const { writer, posts, send } = setup({ batchSize: 8, flushIntervalMs: 60000 }, (_, d) => {
    if (fence) {
      fence = false;
      return { status: 503, headers: { 'x-arc-ingest-fenced': '1', 'retry-after': '0' }, body: Buffer.alloc(0) };
    }
    return d.columns.a.length > 2 ? tooLarge() : ok();
  });
  try {
    // One good batch short of a probe.
    assert.strictEqual(await within(send(rowsOf(1, 2 * (GROW_AFTER_MIN - 1)))), null);
    // A partial batch (1 row, flushed) is not evidence that 2 fits.
    const one = send({ a: 100 });
    writer.flush();
    assert.strictEqual(await within(one), null);
    // A fenced 503 is resent at the same size and does not reset the streak.
    fence = true;
    assert.strictEqual(await within(send(rowsOf(200, 2))), null);
    posts.length = 0;
    // That was the last good batch before the probe: 4 is tried, refused, split.
    assert.strictEqual(await within(send(rowsOf(300, 4))), null);
    assert.deepStrictEqual(sizes(posts), [4, 2, 2]);
  } finally {
    await writer.close(100);
  }
});

test('a key that drains starts over at batchSize', async () => {
  const { writer, posts, send } = setup({ batchSize: 8, flushIntervalMs: 20 }, (_, d) => (d.columns.a.length > 2 ? tooLarge() : ok()));
  try {
    assert.strictEqual(await within(send(rowsOf(1, 8))), null);
    for (let i = 0; i < 50 && writer.keys.size; i++) await new Promise((r) => setTimeout(r, 20));
    assert.strictEqual(writer.keys.size, 0);
    posts.length = 0;
    assert.strictEqual(await within(send(rowsOf(10, 8))), null);
    assert.deepStrictEqual(sizes(posts), [8, 4, 2, 2, 2, 2]);
  } finally {
    await writer.close(100);
  }
});

test('a refused probe waits twice as long for the next one; a good probe shortens the wait again', async () => {
  let limit = 2;
  const { writer, posts, send } = setup({ batchSize: 8, flushIntervalMs: 60000 }, (_, d) => (d.columns.a.length > limit ? tooLarge() : ok()));
  try {
    assert.strictEqual(await within(send(rowsOf(1, 2 * 3 * GROW_AFTER_MIN))), null);
    assert.deepStrictEqual(sizes(posts), [8, 4, ...times(GROW_AFTER_MIN, 2), 4, ...times(2 * GROW_AFTER_MIN, 2)]);
    limit = Infinity;
    posts.length = 0;
    assert.strictEqual(await within(send(rowsOf(100, 4 * GROW_AFTER_MIN))), null);
    assert.strictEqual(await within(send(rowsOf(200, 16))), null);
    assert.deepStrictEqual(sizes(posts), [...times(GROW_AFTER_MIN, 4), 8, 8]);
  } finally {
    await writer.close(100);
  }
});

test('a refusal at the kept size starts the count of good batches over', async () => {
  let limit = 2;
  const { writer, posts, send } = setup({ batchSize: 8, flushIntervalMs: 60000 }, (_, d) => (d.columns.a.length > limit ? tooLarge() : ok()));
  try {
    assert.strictEqual(await within(send(rowsOf(1, 2 * (GROW_AFTER_MIN - 1)))), null);
    limit = 1;
    posts.length = 0;
    assert.strictEqual(await within(send(rowsOf(100, 2))), null);
    assert.strictEqual(await within(send(rowsOf(200, 2))), null);
    assert.deepStrictEqual(sizes(posts), [2, 1, 1, 1, 1]);
  } finally {
    await writer.close(100);
  }
});

test('with an odd batchSize a refused probe at the cap goes back to the size that fit', async () => {
  const { writer, posts, send } = setup({ batchSize: 5, flushIntervalMs: 60000 }, (_, d) => (d.columns.a.length > 4 ? tooLarge() : ok()));
  try {
    assert.strictEqual(await within(send(rowsOf(1, 2 * GROW_AFTER_MIN + 4 * GROW_AFTER_MIN + 4 * 2 * GROW_AFTER_MIN))), null);
    // 5 refused, 2 fits; probe 4 fits; the probe is capped at batchSize 5,
    // refused, and the key goes back to 4, not to floor(5 / 2).
    assert.deepStrictEqual(sizes(posts), [5, ...times(GROW_AFTER_MIN, 2), ...times(GROW_AFTER_MIN, 4), 5, ...times(2 * GROW_AFTER_MIN, 4)]);
  } finally {
    await writer.close(100);
  }
});

test('refused probes back off up to GROW_AFTER_MAX good batches apart', async () => {
  const { writer, posts, send } = setup({ batchSize: 8, flushIntervalMs: 60000 }, (_, d) => (d.columns.a.length > 2 ? tooLarge() : ok()));
  try {
    const gaps = [];
    for (let g = GROW_AFTER_MIN; g < GROW_AFTER_MAX; g *= 2) gaps.push(g);
    gaps.push(GROW_AFTER_MAX, GROW_AFTER_MAX);
    const total = gaps.reduce((a, b) => a + b, 0);
    assert.strictEqual(await within(send(rowsOf(1, 2 * total + 4))), null);
    const expected = [8, 4];
    gaps.forEach((g, i) => { if (i) expected.push(4); expected.push(...times(g, 2)); });
    expected.push(4, 2, 2); // still GROW_AFTER_MAX apart, not twice that
    assert.deepStrictEqual(sizes(posts), expected);
  } finally {
    await writer.close(100);
  }
});

test('a probe that gets a fenced 503 is resent at the size that fit', async () => {
  let fence = false;
  const { writer, posts, send } = setup({ batchSize: 8, flushIntervalMs: 60000 }, (_, d) => {
    if (fence) {
      fence = false;
      return { status: 503, headers: { 'x-arc-ingest-fenced': '1', 'retry-after': '0' }, body: Buffer.alloc(0) };
    }
    return d.columns.a.length > 2 ? tooLarge() : ok();
  });
  try {
    assert.strictEqual(await within(send(rowsOf(1, 2 * GROW_AFTER_MIN))), null);
    fence = true;
    posts.length = 0;
    assert.strictEqual(await within(send(rowsOf(100, 4))), null);
    assert.deepStrictEqual(sizes(posts), [4, 2, 2]);
  } finally {
    await writer.close(100);
  }
});

// #13 with #15: a pause keeps the size Arc accepted.
test('after a pause the held rows go at the kept size', async () => {
  let door = false;
  const probe = prober(() => { door = false; return emptyPayload(); });
  const { writer, posts, send } = setup({ batchSize: 8, flushIntervalMs: 60000, authProbeMs: 15, authProbe: probe.fn }, (_, d) => {
    if (door) return doorRefused();
    return d.columns.a.length > 2 ? tooLarge() : ok();
  });
  try {
    // Short of a size probe even after the two batches below.
    assert.strictEqual(await within(send(rowsOf(1, 2 * (GROW_AFTER_MIN - 3)))), null);
    posts.length = 0;
    door = true;
    assert.strictEqual(await within(send(rowsOf(100, 4))), null);
    assert.deepStrictEqual(sizes(posts), [2, 2, 2]);
    assert.strictEqual(probe.calls.length, 1);
    assert.strictEqual(writer.keys.values().next().value.takeLimit, 2);
  } finally {
    await writer.close(100);
  }
});

test('a size probe refused at the door resumes at the size that fit', async () => {
  let door = false;
  const probe = prober(() => { door = false; return emptyPayload(); });
  const { writer, posts, send } = setup({ batchSize: 8, flushIntervalMs: 60000, authProbeMs: 15, authProbe: probe.fn }, (_, d) => {
    if (door && d.columns.a.length === 4) return doorRefused();
    return d.columns.a.length > 2 && !door ? tooLarge() : ok();
  });
  try {
    // One good batch short of a size probe at 4.
    assert.strictEqual(await within(send(rowsOf(1, 2 * (GROW_AFTER_MIN - 1)))), null);
    posts.length = 0;
    door = true;
    // 2 fits and starts the size probe at 4, which the door refuses.
    assert.strictEqual(await within(send(rowsOf(100, 6))), null);
    assert.deepStrictEqual(sizes(posts), [2, 4, 2, 2]);
    const key = writer.keys.values().next().value;
    assert.strictEqual(key.probing, false);
    assert.strictEqual(key.takeLimit, 2);
    assert.strictEqual(key.growAfter, GROW_AFTER_MIN, 'a door refusal is not a size refusal');
  } finally {
    await writer.close(100);
  }
});

// #6: a message that fails never has rows written after it failed.
const refused400 = () => answer(400, 'bad row');
const fenced = () => ({ status: 503, headers: { 'x-arc-ingest-fenced': '1', 'retry-after': '0' }, body: Buffer.alloc(0) });

test('a message refused in its first batch has none of its later rows sent', async () => {
  const { writer, posts, send } = setup({ batchSize: 2, maxInFlight: 1 }, (n) => (n === 1 ? refused400() : ok()));
  const err = await within(send(rowsOf(1, 6)));
  assert.match(err.message, /400 bad row/);
  assert.strictEqual(err.written, 0);
  assert.deepStrictEqual(await writer.close(100), { unsent: 0, inFlight: 0 });
  assert.deepStrictEqual(written(posts), [1, 2], 'only the refused batch was posted');
});

test('one row over the size limit fails its message; the rows after it are not sent', async () => {
  const accepted = [];
  const { writer, send } = setup({ batchSize: 4, maxInFlight: 1 }, (n, d) => {
    if (d.columns.a.includes(2)) return tooLarge();
    accepted.push(...d.columns.a);
    return ok();
  });
  const err = await within(send(rowsOf(1, 4)));
  assert.match(err.message, /413/);
  assert.strictEqual(err.written, 1);
  await writer.close(100);
  assert.deepStrictEqual(accepted, [1]);
});

test('messages sharing a refused batch all fail; another message behind it is written whole', async () => {
  // A=[1] and B=[2,3] share the refused batch [1,2]; B's row 3 is buffered
  // behind it, next to C=[4].
  const { writer, posts, send } = setup({ batchSize: 2, maxInFlight: 1, flushIntervalMs: 100000 }, (n) => (n === 1 ? refused400() : ok()));
  const a = send([{ a: 1 }]);
  const b = send(rowsOf(2, 2));
  const c = send([{ a: 4 }]);
  const [errA, errB] = await within(Promise.all([a, b]));
  assert.ok(errA && errB);
  writer.flush();
  assert.strictEqual(await within(c), null);
  assert.deepStrictEqual(written(posts), [1, 2, 4]);
  assert.strictEqual(writer.rows, 0);
  assert.strictEqual(writer.bytes, 0);
  assert.deepStrictEqual(await writer.close(100), { unsent: 0, inFlight: 0 });
});

for (const [name, first, extra] of [
  ['a fenced 503', fenced, {}],
  ['a 413', tooLarge, {}],
  ['a door 403', doorRefused, { authProbeMs: 15 }],
]) {
  test(`a message dropped as the oldest while its batch is in flight is not resent after ${name}`, async () => {
    let probe;
    if (extra.authProbeMs) probe = prober(emptyPayload);
    const opts = Object.assign({ batchSize: 2, maxInFlight: 1, maxBufferRows: 3 }, extra, probe ? { authProbe: probe.fn } : {});
    const { writer, posts, send } = setup(opts, (n) => (n === 1 ? first() : ok()));
    try {
      // A=[1,2,3]: [1,2] goes out at once and 3 waits. B=[4,5,6] needs room,
      // so A is dropped while [1,2] is still in flight.
      const a = send(rowsOf(1, 3));
      const b = send(rowsOf(4, 3));
      assert.match((await within(a)).message, /buffer full/);
      assert.strictEqual(await within(b), null);
      assert.deepStrictEqual(written(posts.slice(1)), [4, 5, 6], 'no row of A after its failure');
    } finally {
      await writer.close(100);
    }
  });
}

test('a settle callback that flushes at once sends none of the failed message\'s rows', async () => {
  // Node-RED can deliver Catch synchronously, and a resend flow re-enters the
  // writer from there: the failed message's rows must be gone by then.
  const posts = [];
  const typer = new RowTyper({});
  const writer = new Writer({ batchSize: 2, maxInFlight: 1, flushIntervalMs: 100000,
    post: async (db, body) => { posts.push(decode(body, { useBigInt64: true }).columns.a); return posts.length === 1 ? refused400() : ok(); } });
  writers.add(writer);
  const t = typer.type({ payload: rowsOf(1, 6) }, { measurement: 'm', database: 'db' });
  const err = await within(new Promise((resolve) => {
    const h = writer.handle((e) => { writer.flush(); resolve(e); });
    writer.enqueue(t.group, h);
  }));
  assert.ok(err);
  await writer.close(100);
  assert.deepStrictEqual(posts.flat(), [1, 2]);
});
