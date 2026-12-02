'use strict';

const test = require('node:test');
const assert = require('node:assert');
const http = require('http');
const helper = require('node-red-node-test-helper');
const { decode } = require('@msgpack/msgpack');
const zlib = require('zlib');
const serverNode = require('../nodes/arc-server.js');
const writeNode = require('../nodes/arc-write.js');
const queryNode = require('../nodes/arc-query.js');

helper.init(require.resolve('node-red'));

// A fake Arc: records writes, answers queries, and can be told what to return.
function fakeArc() {
  // door: an answer {status, body} Arc's permission check gives every write
  // before the handler (null: let it through). Past it, an empty body is
  // refused with 400, as Arc does.
  const state = { writes: [], emptyWrites: [], verifyHits: 0, door: null, holdEmptyAt: 0, releaseHeld: null, auth: [], queries: [], writeStatus: 204, authStatus: null, authBody: null, queryStatus: 200, queryRetryAfter: null, holdQuery: false, seenTokens: [] };
  let querySeenResolve;
  const querySeen = new Promise((resolve) => { querySeenResolve = resolve; });
  let queryClosedResolve;
  const queryClosed = new Promise((resolve) => { queryClosedResolve = resolve; });
  const srv = http.createServer((req, res) => {
    const chunks = [];
    req.on('data', (c) => chunks.push(c));
    req.on('end', () => {
      let body = Buffer.concat(chunks);
      state.seenTokens.push(req.headers.authorization || '');
      if (req.url === '/health') {
        res.end('{"status":"ok"}');
        return;
      }
      if (req.url === '/api/v1/auth/verify') {
        state.verifyHits++;
        const ok = req.headers.authorization === 'Bearer good';
        res.statusCode = state.authStatus === null ? (ok ? 200 : 401) : state.authStatus;
        res.end(JSON.stringify(state.authBody === null ? (ok ? { valid: true, permissions: ['read', 'write'] } : { valid: false }) : state.authBody));
        return;
      }
      if (req.url === '/api/v1/write/msgpack') {
        if (body.length === 0) {
          // An empty write: the door's answer, or Arc's 400 past it. The
          // holdEmptyAt-th one is recorded but answered only on releaseHeld(),
          // so a test counts probes without racing the next one.
          const answer = state.door || { status: 400, body: { error: 'Empty payload' } };
          state.emptyWrites.push({ db: req.headers['x-arc-database'], status: answer.status, headers: req.headers });
          const reply = () => {
            res.statusCode = answer.status;
            res.end(JSON.stringify(answer.body));
          };
          if (state.holdEmptyAt === state.emptyWrites.length) state.releaseHeld = reply;
          else reply();
          return;
        }
        if (state.door) {
          state.writes.push({ db: req.headers['x-arc-database'], refused: state.door.status });
          res.statusCode = state.door.status;
          res.end(JSON.stringify(state.door.body));
          return;
        }
        if (body[0] === 0x1f && body[1] === 0x8b) body = zlib.gunzipSync(body);
        state.writes.push({ db: req.headers['x-arc-database'], payload: decode(body, { useBigInt64: true }) });
        res.statusCode = state.writeStatus;
        res.end();
        return;
      }
      if (req.url === '/api/v1/query') {
        res.on('close', () => queryClosedResolve());
        const q = JSON.parse(body.toString());
        state.queries.push({ sql: q.sql, db: req.headers['x-arc-database'] });
        querySeenResolve();
        if (state.holdQuery) return;
        if (state.queryStatus !== 200) {
          res.statusCode = state.queryStatus;
          if (state.queryRetryAfter) res.setHeader('Retry-After', state.queryRetryAfter);
          res.end('{"error":"temporary failure"}');
          return;
        }
        res.setHeader('Content-Type', 'application/json');
        res.end('{"success":true,"columns":["time","v","big"],"data":[["2026-11-09T10:00:00.123456Z",1.5,9007199254740993]],"row_count":1,"execution_time_ms":1}');
        return;
      }
      res.statusCode = 404;
      res.end();
    });
  });
  servers.add(srv);
  return new Promise((resolve) => srv.listen(0, '127.0.0.1', () => resolve({ srv, state, querySeen, queryClosed, url: `http://127.0.0.1:${srv.address().port}` })));
}

function flow(url, writeCfg) {
  return [
    { id: 's1', type: 'arc-server', url, database: 'plant' },
    Object.assign({ id: 'w1', type: 'arc-write', server: 's1', measurement: 'boiler', flushInterval: 50, wires: [] }, writeCfg),
    { id: 'c1', type: 'complete', scope: ['w1'], wires: [['h1']] },
    { id: 'k1', type: 'catch', scope: ['w1'], uncaught: false, wires: [['h2']] },
    { id: 'h1', type: 'helper' },
    { id: 'h2', type: 'helper' },
  ];
}

const nodes = [serverNode, writeNode, queryNode, require('@node-red/nodes/core/common/24-complete.js'), require('@node-red/nodes/core/common/25-catch.js')];

// Fake servers are closed after every test, pass or fail, so a failing test
// does not keep the file alive.
const servers = new Set();
test.afterEach(async () => {
  await helper.unload();
  for (const srv of servers) {
    srv.close();
    if (srv.closeAllConnections) srv.closeAllConnections();
  }
  servers.clear();
});

test('arc-write: Complete fires after the 204, and the body is typed msgpack', async () => {
  const arc = await fakeArc();
  await helper.load(nodes, flow(arc.url), { s1: { token: 'good' } });
  const done = new Promise((resolve) => helper.getNode('h1').on('input', resolve));
  helper.getNode('w1').receive({ payload: { temperature: 21, sensor: 'a1' } });
  const msg = await done;
  assert.deepStrictEqual(msg.payload, { temperature: 21, sensor: 'a1' });
  assert.strictEqual(arc.state.writes.length, 1);
  assert.strictEqual(arc.state.writes[0].db, 'plant');
  assert.strictEqual(arc.state.writes[0].payload.m, 'boiler');
  assert.ok(arc.seenTokenOk !== false && arc.state.seenTokens.includes('Bearer good'));
  arc.srv.close();
});

test('arc-write: an unmarked 503 reaches Catch with msg.arc and is not resent', async () => {
  const arc = await fakeArc();
  arc.state.writeStatus = 503;
  await helper.load(nodes, flow(arc.url), { s1: { token: 'good' } });
  const caught = new Promise((resolve) => helper.getNode('h2').on('input', resolve));
  helper.getNode('w1').receive({ payload: { v: 1 } });
  const msg = await caught;
  assert.strictEqual(msg.arc.status, 503);
  assert.match(msg.error.message, /not resent/);
  await new Promise((r) => setTimeout(r, 200));
  assert.strictEqual(arc.state.writes.length, 1);
  arc.srv.close();
});

test('arc-write: invalid measurement is rejected immediately and never sent', async () => {
  const arc = await fakeArc();
  await helper.load(nodes, flow(arc.url), { s1: { token: 'good' } });
  const caught = new Promise((resolve) => helper.getNode('h2').on('input', resolve));
  helper.getNode('w1').receive({ payload: { v: 1 }, measurement: 'plant/line 3' });
  const msg = await caught;
  assert.match(msg.error.message, /invalid measurement/);
  assert.strictEqual(arc.state.writes.length, 0);
  arc.srv.close();
});

test('arc-write: stopping the flow flushes buffered rows through the shared agent', async () => {
  const arc = await fakeArc();
  await helper.load(nodes, flow(arc.url, { flushInterval: 60000 }), { s1: { token: 'good' } });
  for (let i = 0; i < 10; i++) helper.getNode('w1').receive({ payload: { v: i } });
  await new Promise((r) => setTimeout(r, 50));
  assert.strictEqual(arc.state.writes.length, 0);
  await helper.unload();
  assert.strictEqual(arc.state.writes.length, 1);
  assert.strictEqual(arc.state.writes[0].payload.columns.v.length, 10);
  arc.srv.close();
});

test('arc-query: rows as objects, params quoted, big ints kept where supported', async () => {
  const arc = await fakeArc();
  await helper.load(nodes, [
    { id: 's1', type: 'arc-server', url: arc.url },
    { id: 'q1', type: 'arc-query', server: 's1', database: 'plant', sql: "SELECT * FROM boiler WHERE sensor = {{s}}", wires: [['h1']] },
    { id: 'h1', type: 'helper' },
  ], { s1: { token: 'good' } });
  const got = new Promise((resolve) => helper.getNode('h1').on('input', resolve));
  helper.getNode('q1').receive({ params: { s: "a1' OR '1'='1" } });
  const msg = await got;
  assert.strictEqual(arc.state.queries[0].sql, "SELECT * FROM boiler WHERE sensor = 'a1'' OR ''1''=''1'");
  assert.strictEqual(arc.state.queries[0].db, 'plant');
  assert.strictEqual(msg.payload[0].time, '2026-11-09T10:00:00.123456Z');
  assert.strictEqual(msg.payload[0].v, 1.5);
  const major = Number(process.versions.node.split('.')[0]);
  if (major >= 21) assert.strictEqual(msg.payload[0].big, '9007199254740993');
  assert.strictEqual(msg.arc.rowCount, 1);
  arc.srv.close();
});

test('arc-query: closing during a 503 retry wait cancels the retry', async () => {
  const arc = await fakeArc();
  arc.state.queryStatus = 503;
  arc.state.queryRetryAfter = '1';
  await helper.load(nodes, [
    { id: 's1', type: 'arc-server', url: arc.url },
    { id: 'q1', type: 'arc-query', server: 's1', sql: 'SELECT 1', wires: [] },
  ]);
  helper.getNode('q1').receive({});
  await arc.querySeen;
  await new Promise((resolve) => setTimeout(resolve, 25));
  await helper.unload();
  await new Promise((resolve) => setTimeout(resolve, 1300));
  assert.strictEqual(arc.state.queries.length, 1);
  arc.srv.close();
});

test('arc-query: closing aborts an in-flight request', async () => {
  const arc = await fakeArc();
  arc.state.holdQuery = true;
  await helper.load(nodes, [
    { id: 's1', type: 'arc-server', url: arc.url },
    { id: 'q1', type: 'arc-query', server: 's1', sql: 'SELECT 1', wires: [] },
  ]);
  helper.getNode('q1').receive({});
  await arc.querySeen;
  await helper.unload();
  await arc.queryClosed;
  assert.strictEqual(arc.state.queries.length, 1);
  arc.srv.close();
});

test('test connection: a stored token is never sent to a different URL', async () => {
  const arc = await fakeArc();
  const other = await fakeArc();
  await helper.load(nodes, [{ id: 's1', type: 'arc-server', url: arc.url }], { s1: { token: 'good' } });
  const post = async (body) => (await helper.request().post('/arc-server/test').send(body)).body;
  const same = await post({ id: 's1', url: arc.url, token: '__PWRD__' });
  assert.strictEqual(same.ok, true, same.message);
  const moved = await post({ id: 's1', url: other.url, token: '__PWRD__' });
  assert.strictEqual(moved.ok, false);
  assert.ok(!other.state.seenTokens.includes('Bearer good'), 'stored token leaked to another URL');
  const bad = await post({ id: 's1', url: 'file:///etc/passwd', token: 'x' });
  assert.strictEqual(bad.ok, false);
  arc.srv.close();
  other.srv.close();
});

const until = async (pred, ms = 5000) => {
  const t0 = Date.now();
  while (!pred()) {
    if (Date.now() - t0 > ms) throw new Error(`condition not met within ${ms} ms`);
    await new Promise((r) => setTimeout(r, 5));
  }
};
const DOOR_403 = { status: 403, body: { success: false, error: 'Permission denied: write required' } };

// #13, Arc 27.01.1 with RBAC: /auth/verify lists the token's own write, but its
// team grants write nowhere, so the ingest route refuses it.
test('arc-write: paused by the ingest route, it asks that route again, not /auth/verify, and resends nothing', async () => {
  const arc = await fakeArc();
  arc.state.door = DOOR_403;
  arc.state.holdEmptyAt = 3;
  await helper.load(nodes, flow(arc.url, { _authProbeMs: 40, outputs: 1 }), { s1: { token: 'good' } });
  const w1 = helper.getNode('w1');
  const sent = [];
  const origSend = w1.send.bind(w1);
  w1.send = (m) => { sent.push(m.payload.action); return origSend(m); };
  let caught = 0;
  helper.getNode('h2').on('input', () => caught++);
  w1.receive({ payload: { v: 1 } });
  await until(() => arc.state.emptyWrites.length === 3 || arc.state.writes.length > 1);
  assert.strictEqual(arc.state.writes.length, 1, 'the refused batch was sent again while Arc still refuses the token');
  assert.strictEqual(arc.state.emptyWrites.length, 3);
  assert.deepStrictEqual(arc.state.emptyWrites.map((w) => w.db), ['plant', 'plant', 'plant']);
  const h = arc.state.emptyWrites[0].headers;
  assert.strictEqual(h['content-length'], '0');
  assert.strictEqual(h['content-type'], 'application/msgpack');
  assert.strictEqual(h['content-encoding'], undefined);
  assert.strictEqual(h.authorization, 'Bearer good');
  assert.strictEqual(arc.state.verifyHits, 0);
  assert.deepStrictEqual(sent, ['auth'], 'one results message, for the refused batch');
  assert.strictEqual(caught, 0);
  if (arc.state.releaseHeld) arc.state.releaseHeld();
  arc.srv.close();
});

// #13, Arc 27.01.1 with RBAC: the token has no write of its own and gets it
// from a team; /auth/verify never lists it.
test('arc-write: resumes when the ingest route lets the empty write through, though /auth/verify lists no write', async () => {
  const arc = await fakeArc();
  arc.state.door = DOOR_403;
  arc.state.authBody = { valid: true, permissions: [] };
  arc.state.holdEmptyAt = 2;
  await helper.load(nodes, flow(arc.url, { _authProbeMs: 40 }), { s1: { token: 'good' } });
  const done = new Promise((resolve) => helper.getNode('h1').on('input', resolve));
  helper.getNode('w1').receive({ payload: { v: 7 } });
  await until(() => arc.state.emptyWrites.length === 2 || arc.state.verifyHits === 2);
  arc.state.door = null; // the team's role now grants write
  if (arc.state.releaseHeld) arc.state.releaseHeld(); // answered 403: asked before the grant
  await Promise.race([done, new Promise((_, rej) => setTimeout(() => rej(new Error('never resumed: Complete did not fire')), 3000))]);
  assert.strictEqual(arc.state.writes.length, 2);
  assert.strictEqual(arc.state.writes[0].refused, 403);
  assert.deepStrictEqual(arc.state.writes[1].payload.columns.v, [7]);
  assert.strictEqual(arc.state.emptyWrites.length, 3);
  assert.strictEqual(arc.state.emptyWrites[2].status, 400);
  assert.strictEqual(arc.state.verifyHits, 0);
  arc.srv.close();
});

test('arc-write: a probe refused for a new reason warns once', async () => {
  const arc = await fakeArc();
  arc.state.door = DOOR_403;
  await helper.load(nodes, flow(arc.url, { _authProbeMs: 30 }), { s1: { token: 'good' } });
  const w1 = helper.getNode('w1');
  const warnings = [];
  const origWarn = w1.warn.bind(w1);
  w1.warn = (m) => { warnings.push(m); return origWarn(m); };
  arc.state.holdEmptyAt = 1;
  w1.receive({ payload: { v: 1 } });
  await until(() => arc.state.emptyWrites.length === 1);
  arc.state.door = { status: 401, body: { success: false, error: 'Invalid or expired token' } };
  arc.state.holdEmptyAt = 4;
  arc.state.releaseHeld(); // answered 403, like the refused batch: not news
  await until(() => arc.state.emptyWrites.length === 4);
  assert.deepStrictEqual(warnings.filter((m) => /still paused/.test(m)), ['Arc write still paused: 401 Invalid or expired token']);
  arc.state.releaseHeld();
  arc.srv.close();
});

test('test connection: says that RBAC team roles decide on Arc 27.01.1 and later', async () => {
  const arc = await fakeArc();
  arc.state.authBody = { valid: true, permissions: ['read'] };
  await helper.load(nodes, [{ id: 's1', type: 'arc-server', url: arc.url }], { s1: { token: 'good' } });
  const res = (await helper.request().post('/arc-server/test').send({ id: 's1', url: arc.url, token: 'good' })).body;
  assert.strictEqual(res.ok, true);
  assert.strictEqual(res.message, 'Connected. Token permissions: read (missing write). On Arc 27.01.1 and later, if the token is in an RBAC team and lacks admin, its team roles decide instead.');
  arc.state.authBody = { valid: true, permissions: ['read', 'write'] };
  const both = (await helper.request().post('/arc-server/test').send({ id: 's1', url: arc.url, token: 'good' })).body;
  assert.strictEqual(both.message, 'Connected. Token permissions: read, write. On Arc 27.01.1 and later, if the token is in an RBAC team and lacks admin, its team roles decide instead.');
  arc.srv.close();
});

test('arc-write: the probe names the database of the refused batch, not the node default', async () => {
  const arc = await fakeArc();
  arc.state.door = DOOR_403;
  arc.state.holdEmptyAt = 1;
  await helper.load(nodes, flow(arc.url, { _authProbeMs: 30 }), { s1: { token: 'good' } });
  helper.getNode('w1').receive({ payload: { v: 1 }, database: 'other' });
  await until(() => arc.state.emptyWrites.length === 1);
  assert.strictEqual(arc.state.writes[0].db, 'other');
  assert.strictEqual(arc.state.emptyWrites[0].db, 'other');
  arc.state.releaseHeld();
});

test('arc-server: the probe waits at most 10 s, or the server timeout if shorter', async () => {
  await helper.load(nodes, [
    { id: 's1', type: 'arc-server', url: 'http://127.0.0.1:1', timeoutMs: 120000 },
    { id: 's2', type: 'arc-server', url: 'http://127.0.0.1:1', timeoutMs: 3000 },
  ]);
  for (const [id, expected] of [['s1', 10000], ['s2', 3000]]) {
    const server = helper.getNode(id);
    let seen;
    server.request = (opts) => { seen = opts; return Promise.resolve({ status: 400, headers: {}, body: Buffer.alloc(0) }); };
    await server.probeWrite('plant');
    assert.strictEqual(seen.timeoutMs, expected, id);
    assert.strictEqual(seen.method, 'POST');
    assert.strictEqual(seen.path, '/api/v1/write/msgpack');
    assert.strictEqual(seen.body.length, 0);
    assert.strictEqual(seen.headers['x-arc-database'], 'plant');
  }
});
