'use strict';

const test = require('node:test');
const assert = require('node:assert');
const { decode } = require('@msgpack/msgpack');
const { Writer, GROW_AFTER_MIN, GROW_AFTER_MAX } = require('../lib/writer');
const { RowTyper } = require('../lib/rows');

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
  const send = (payload, extra) => new Promise((resolve) => {
    const msg = Object.assign({ payload }, extra);
    const t = typer.type(msg, { measurement: 'm', database: 'db' });
    const h = writer.handle((err) => resolve(err ? Object.assign(err, { written: h.written }) : null));
    if (writer.enqueue(t.groups, h)) t.commit();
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

test('a message spanning two measurements completes after both batches', async () => {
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

test('401 pauses and resumes after the auth probe succeeds', async () => {
  let authOk = false;
  const { writer, posts, send } = setup({ authProbeMs: 30, authProbe: async () => authOk }, () => (authOk ? ok() : { status: 401, headers: {}, body: Buffer.alloc(0) }));
  const p = send({ a: 1 });
  await new Promise((r) => setTimeout(r, 60));
  assert.strictEqual(writer.paused, true);
  authOk = true;
  assert.strictEqual(await p, null);
  assert.ok(posts.length >= 2);
  await writer.close(100);
});

test('403 pauses the batch until the auth probe confirms write access', async () => {
  let canWrite = false;
  const { writer, posts, send } = setup({ authProbeMs: 25, authProbe: async () => canWrite }, () => (
    canWrite ? ok() : { status: 403, headers: {}, body: Buffer.from('{"success":false,"error":"Permission denied: write required"}') }
  ));
  const p = send({ a: 1 });
  await new Promise((r) => setTimeout(r, 80));
  assert.strictEqual(writer.paused, true);
  assert.strictEqual(posts.length, 1, 'the batch is not retried while write access is missing');
  canWrite = true;
  assert.strictEqual(await p, null);
  assert.strictEqual(posts.length, 2);
  await writer.close(100);
});

test('an RBAC 403 for one measurement fails that batch and does not pause the writer', async () => {
  const { writer, posts, send } = setup({ authProbeMs: 25, authProbe: async () => true }, () => (
    { status: 403, headers: {}, body: Buffer.from('{"error":"access denied: no write permission for plant.boiler"}') }
  ));
  const err = await Promise.race([send({ a: 1 }), new Promise((r) => setTimeout(() => r(new Error('still pending: the writer paused')), 1000))]);
  assert.match(err.message, /access denied/);
  assert.strictEqual(writer.paused, false);
  assert.strictEqual(posts.length, 1, 'the refused batch is not resent');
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
