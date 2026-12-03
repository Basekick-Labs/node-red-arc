'use strict';

// Buffer and batch engine behind arc-write. Independent of Node-RED so it can
// be tested with a fake transport.
//
// Rows are buffered per (database, measurement). A key is flushed when it holds
// batchSize rows (or the smaller batch Arc last accepted after a 413), on every
// flushInterval tick, on flush() and on close(). Each
// key has at most one request in flight (keeps a measurement's rows in order);
// maxInFlight caps requests across keys.
//
// Every message is tracked by a Handle. It completes (done()) only when Arc has
// answered 204 for every one of its rows, and fails (done(err)) exactly once as
// soon as any of its rows fails, is dropped, or is still buffered at close.
//
// When Arc refuses the token (401, or 403 "Permission denied: write required")
// the writer pauses: rows keep buffering and nothing is sent. Every
// authProbeMs it sends Arc an empty write and resumes when Arc's permission
// check lets that through (see classifyProbe in retry.js). The probe carries
// no rows and is not a batch: it does not count against maxInFlight.

const { buildColumns, estimateBytes } = require('./rows');
const { encodeColumns } = require('./msgpack');
const { classify, classifyProbe } = require('./retry');

// After Arc refuses a batch as too large the key keeps the size that fit
// (takeLimit) and probes upward by doubling once growAfter full batches in a
// row have succeeded. A refused probe goes back to the last size that fit
// (goodLimit) and doubles growAfter; a successful one halves it. A stable limit
// costs one refused probe every GROW_AFTER_MAX batches, while smaller rows or a
// raised limit are still noticed. The state lives on the key, so it is
// forgotten when a flush tick finds the key with nothing buffered and nothing
// in flight, and when a single row is refused on its own.
const GROW_AFTER_MIN = 8;
const GROW_AFTER_MAX = 64;

class Handle {
  constructor(onSettle) {
    this.onSettle = onSettle;
    this.remaining = 0;
    this.written = 0; // rows Arc has acknowledged, even if the message later fails
    this.settled = false;
  }

  ack(n) {
    this.written += n;
    this.remaining -= n;
    if (this.remaining <= 0 && !this.settled) {
      this.settled = true;
      this.onSettle(null);
    }
  }

  fail(err) {
    if (this.settled) return;
    this.settled = true;
    this.onSettle(err);
  }
}

class WriteError extends Error {
  constructor(message, info) {
    super(message);
    this.arc = info;
  }
}

class Writer {
  constructor(opts) {
    this.post = opts.post; // async (db, body: Buffer) -> {status, headers, body} | throws transport error
    this.authProbe = opts.authProbe; // async (db) -> {status, headers, body} | throws transport error
    this.batchSize = opts.batchSize || 5000;
    this.flushIntervalMs = opts.flushIntervalMs || 1000;
    this.maxRows = opts.maxBufferRows || 200000;
    this.maxBytes = opts.maxBufferBytes || 64 * 1024 * 1024;
    this.maxPending = opts.maxPendingMessages || 100000;
    this.maxInFlight = opts.maxInFlight || 4;
    this.overflow = opts.overflow || 'drop-oldest';
    this.authProbeMs = opts.authProbeMs || 60000;
    this.maxBackoffMs = opts.maxBackoffMs || 30000;
    this.compress = opts.compress || ((b) => b);
    this.onStatus = opts.onStatus || (() => {});
    this.onBatch = opts.onBatch || (() => {});
    this.onProbe = opts.onProbe || (() => {});
    this.now = opts.now || Date.now;

    this.keys = new Map();
    this.rows = 0;
    this.bytes = 0;
    this.pending = 0;
    this.inFlight = 0;
    this.seq = 0;
    this.paused = false;
    this.authDb = null; // database of the batch refused at the door, sent with the probe
    this.authReason = null; // last reason the token was refused, by a batch or a probe
    this.closing = false;
    this.lastProblem = null;
    this.waiters = [];
    this.timer = setInterval(() => this.tick(), this.flushIntervalMs);
    this.retryTimer = null;
    this.retryTimerAt = 0;
    this.probeTimer = null;
    this.rotate = 0;
    this.closed = false;
  }

  // Track a message. onSettle(err|null) is called exactly once.
  handle(onSettle) {
    this.pending++;
    return new Handle((err) => {
      this.pending--;
      onSettle(err);
    });
  }

  // groups: [{db, measurement, rows: [typedRow]}] for one message. Returns true
  // when the buffer took the message; otherwise the handle has already failed.
  enqueue(groups, handle) {
    if (this.closed) {
      handle.fail(new WriteError('node is closed', { reason: 'closed' }));
      return false;
    }
    let n = 0;
    let bytes = 0;
    const entries = [];
    for (const g of groups) {
      for (const row of g.rows) {
        const b = estimateBytes(row);
        n++;
        bytes += b;
        entries.push({ g, row, bytes: b });
      }
    }
    handle.remaining = n;
    if (n === 0) {
      handle.fail(new WriteError('message has no rows', { reason: 'empty' }));
      return false;
    }
    if (n > this.maxRows || bytes > this.maxBytes) {
      handle.fail(new WriteError(`message has ${n} rows / ${bytes} bytes, more than the buffer can hold`, { reason: 'too large' }));
      return false;
    }
    const room = this.makeRoom(n, bytes);
    if (room !== true) {
      handle.fail(new WriteError(room, { reason: 'buffer full' }));
      return false;
    }
    for (const e of entries) {
      const key = this.key(e.g.db, e.g.measurement);
      key.rows.push({ row: e.row, handle, bytes: e.bytes, seq: this.seq++ });
      this.rows++;
      this.bytes += e.bytes;
      if (key.rows.length >= key.takeLimit) key.due = true;
    }
    this.pump();
    this.status();
    return true;
  }

  // Returns true, or the reason the new message cannot be taken. drop-oldest
  // drops the oldest buffered message whole (every row it has in the buffer),
  // so a failed message never leaves rows behind to be written later.
  makeRoom(n, bytes) {
    const over = () => this.rows + n > this.maxRows || this.bytes + bytes > this.maxBytes || this.pending > this.maxPending;
    if (!over()) return true;
    if (this.overflow === 'reject-new') return 'buffer full; message rejected';
    while (over()) {
      let oldestKey = null;
      for (const key of this.keys.values()) {
        if (key.rows.length && (!oldestKey || key.rows[0].seq < oldestKey.rows[0].seq)) oldestKey = key;
      }
      if (!oldestKey) {
        // Nothing left to drop: the excess is messages already being sent.
        return `${this.pending - 1} messages are waiting for Arc; message rejected`;
      }
      const victim = oldestKey.rows[0].handle;
      for (const key of this.keys.values()) {
        const kept = [];
        for (const e of key.rows) {
          if (e.handle === victim) {
            this.rows--;
            this.bytes -= e.bytes;
          } else {
            kept.push(e);
          }
        }
        key.rows = kept;
      }
      victim.fail(new WriteError('buffer full; oldest message dropped', {
        reason: 'buffer full', overflow: 'drop-oldest', database: oldestKey.db, measurement: oldestKey.measurement,
      }));
      this.lastProblem = 'buffer full, dropping oldest';
    }
    return true;
  }

  key(db, measurement) {
    const k = db + '\0' + measurement;
    let key = this.keys.get(k);
    if (!key) {
      key = { db, measurement, rows: [], inFlight: false, retryAt: 0, backoffMs: 1000, takeLimit: this.batchSize, okStreak: 0, growAfter: GROW_AFTER_MIN, probing: false, goodLimit: 0, due: false };
      this.keys.set(k, key);
    }
    return key;
  }

  tick() {
    for (const key of this.keys.values()) {
      if (key.rows.length) key.due = true;
      else if (!key.inFlight) this.keys.delete(key.db + '\0' + key.measurement);
    }
    this.pump();
    this.status();
  }

  flush() {
    for (const key of this.keys.values()) if (key.rows.length) key.due = true;
    this.pump();
  }

  pump() {
    if (this.paused) return;
    const now = this.now();
    let nextRetry = Infinity;
    // Start from a different key each time, so a key that always has a full
    // batch cannot starve the others when maxInFlight is low.
    const all = Array.from(this.keys.values());
    const start = all.length ? this.rotate++ % all.length : 0;
    for (let i = 0; i < all.length; i++) {
      const key = all[(start + i) % all.length];
      if (this.inFlight >= this.maxInFlight) break;
      if (key.inFlight || key.rows.length === 0 || !(key.due || this.closing)) continue;
      if (key.retryAt > now) {
        nextRetry = Math.min(nextRetry, key.retryAt);
        continue;
      }
      const take = Math.min(key.rows.length, key.takeLimit);
      const entries = key.rows.splice(0, take);
      for (const e of entries) {
        this.rows--;
        this.bytes -= e.bytes;
      }
      // A tick flushes what was there; what remains waits for the next tick
      // unless it is already a full batch (at the size Arc last accepted).
      key.due = key.rows.length >= key.takeLimit;
      this.send(key, entries);
    }
    if (nextRetry !== Infinity) this.scheduleRetry(nextRetry - now);
    this.notifyWaiters();
  }

  scheduleRetry(ms) {
    if (this.closed) return;
    const at = this.now() + ms;
    if (this.retryTimer) {
      if (this.retryTimerAt <= at) return;
      clearTimeout(this.retryTimer);
    }
    this.retryTimerAt = at;
    this.retryTimer = setTimeout(() => {
      this.retryTimer = null;
      this.pump();
    }, Math.max(ms, 10));
  }

  putBack(key, entries) {
    // A message dropped as the oldest while this batch was in flight has
    // already failed: its rows go no further, or they would be written after
    // the failure (#6).
    const live = entries.filter((e) => !e.handle.settled);
    key.rows.unshift(...live);
    for (const e of live) {
      this.rows++;
      this.bytes += e.bytes;
    }
    key.due = true;
  }

  async send(key, entries) {
    key.inFlight = true;
    this.inFlight++;
    const started = this.now();
    let result;
    try {
      const body = this.compress(encodeColumns(key.measurement, buildColumns(entries.map((e) => e.row))));
      try {
        result = await this.post(key.db, body);
      } catch (error) {
        result = { error };
      }
    } catch (encodeErr) {
      result = { status: 0, encodeError: encodeErr };
    }
    key.inFlight = false;
    this.inFlight--;
    const durationMs = this.now() - started;
    let verdict = result.encodeError
      ? { action: 'fail', reason: 'encoding failed: ' + result.encodeError.message }
      : classify(result);
    // After close() returned nothing may be put back: there is no one left to
    // send it, and the node may have been redeployed away.
    if (this.closed && verdict.action !== 'ok' && verdict.action !== 'fail') {
      verdict = { action: 'fail', reason: `${verdict.reason}; node closed before it could be resent` };
    }
    const info = {
      database: key.db,
      measurement: key.measurement,
      rows: entries.length,
      status: result.status || (result.error && result.error.code) || null,
      reason: verdict.reason,
      durationMs,
    };
    switch (verdict.action) {
      case 'ok':
        key.backoffMs = 1000;
        this.growBack(key, entries.length);
        this.lastProblem = null;
        for (const e of entries) e.handle.ack(1);
        break;
      case 'resend': {
        this.putBack(key, entries);
        // A probe that did not get an answer is not resent at the larger size.
        if (key.probing) this.endProbe(key, false);
        const wait = verdict.retryAfterMs !== undefined ? verdict.retryAfterMs : key.backoffMs;
        key.retryAt = this.now() + wait;
        key.backoffMs = Math.min(key.backoffMs * 2, this.maxBackoffMs);
        this.lastProblem = `retrying (${verdict.reason})`;
        break;
      }
      case 'split':
        if (entries.length > 1) {
          this.putBack(key, entries);
          key.okStreak = 0;
          if (key.probing) {
            this.endProbe(key, true);
          } else {
            key.takeLimit = Math.max(1, Math.floor(entries.length / 2));
          }
          break;
        }
        // One row over the limit says nothing about the others. The sizes
        // that fit on the way down to it were learned around that row, so
        // start over at batchSize.
        key.takeLimit = this.batchSize;
        key.goodLimit = 0;
        key.okStreak = 0;
        key.growAfter = GROW_AFTER_MIN;
        key.probing = false;
        this.failEntries(key, entries, verdict.reason, info);
        break;
      case 'auth':
        this.putBack(key, entries);
        // Refused before Arc looked at the batch: like an unanswered size
        // probe, it says nothing about the size, so resume at the size that fit.
        if (key.probing) this.endProbe(key, false);
        this.pauseForAuth(verdict.reason, key.db);
        break;
      default:
        this.failEntries(key, entries, verdict.reason, Object.assign({ dropped: verdict.dropped, partial: !!verdict.partial }, info));
        this.lastProblem = verdict.reason;
        break;
    }
    if (!this.closed) {
      this.onBatch(Object.assign({ action: verdict.action }, info));
      this.pump();
      this.status();
    }
  }

  // A batch of n rows was accepted. Only a full batch (n >= takeLimit) is
  // evidence that takeLimit fits; a smaller tick flush proves nothing.
  growBack(key, n) {
    if (n < key.takeLimit) return;
    if (key.probing) {
      key.probing = false;
      key.growAfter = Math.max(GROW_AFTER_MIN, Math.floor(key.growAfter / 2));
    }
    key.goodLimit = n;
    key.okStreak++;
    if (key.takeLimit < this.batchSize && key.okStreak >= key.growAfter) {
      key.takeLimit = Math.min(key.takeLimit * 2, this.batchSize);
      key.okStreak = 0;
      key.probing = true;
    }
  }

  // The probe at the doubled size was refused (or not answered): go back to
  // the size that fit, and wait longer before the next probe if refused.
  endProbe(key, refused) {
    key.probing = false;
    key.takeLimit = key.goodLimit;
    if (refused) key.growAfter = Math.min(key.growAfter * 2, GROW_AFTER_MAX);
  }

  // Fails every message with rows in a batch Arc refused for good. A message
  // can also have rows buffered behind the batch (it was larger than a batch,
  // or straddled one); those are removed first, before any message settles,
  // so a failed message never has rows written after it failed (#6).
  failEntries(key, entries, reason, info) {
    const inBatch = new Map();
    for (const e of entries) inBatch.set(e.handle, (inBatch.get(e.handle) || 0) + 1);
    const elsewhere = new Set();
    for (const [h, n] of inBatch) if (!h.settled && h.remaining > n) elsewhere.add(h);
    if (elsewhere.size) this.dropRows(key, elsewhere);
    const err = new WriteError(`Arc write failed: ${reason}`, info);
    for (const h of inBatch.keys()) h.fail(err);
  }

  // Removes the buffered rows of these messages from one key.
  dropRows(key, handles) {
    const kept = [];
    for (const e of key.rows) {
      if (handles.has(e.handle)) {
        this.rows--;
        this.bytes -= e.bytes;
      } else {
        kept.push(e);
      }
    }
    key.rows = kept;
  }

  // db: the database of the refused batch (a string: its key may be deleted
  // while paused). A refusal arriving while already paused changes nothing.
  pauseForAuth(reason, db) {
    if (this.paused || this.closed) return;
    this.paused = true;
    this.authDb = db;
    this.authReason = reason;
    this.lastProblem = `auth: ${reason}`;
    this.probeTimer = setTimeout(() => this.probeAuth(), this.authProbeMs);
    this.notifyWaiters();
  }

  async probeAuth() {
    this.probeTimer = null;
    let result;
    try {
      if (!this.authProbe) throw new Error('no auth probe');
      result = await this.authProbe(this.authDb);
    } catch (error) {
      result = { error };
    }
    // After close() returned nothing more happens: no send, no status.
    if (this.closed) return;
    let verdict;
    try {
      verdict = classifyProbe(result);
    } catch (error) {
      verdict = { resume: false, reason: String(error && error.message) };
    }
    if (verdict.resume) {
      this.paused = false;
      this.authReason = null;
      this.lastProblem = null;
      try {
        this.pump();
        this.status();
      } catch (_) {
        // the flush tick pumps again; a throw here must not be unhandled
      }
      return;
    }
    // Report a new reason once (a 401 after a 403 pause: the token was
    // revoked), not every probe.
    // Re-armed before anything is reported: a failing callback must not stop
    // the probes and leave the node paused for good.
    if (!this.closing) this.probeTimer = setTimeout(() => this.probeAuth(), this.authProbeMs);
    this.lastProblem = `auth: ${verdict.reason}`; // a batch acked meanwhile cleared it
    if (verdict.reason !== this.authReason) {
      this.authReason = verdict.reason;
      try {
        this.onProbe({ database: this.authDb, status: (result && (result.status || (result.error && result.error.code))) || null, reason: verdict.reason });
        this.status();
      } catch (_) {
        // reporting only
      }
    }
  }

  status() {
    let state = 'ok';
    if (this.paused) state = 'auth';
    else if (this.lastProblem && this.lastProblem.startsWith('retrying')) state = 'retrying';
    else if (this.lastProblem) state = 'error';
    this.onStatus({ state, buffered: this.rows, inFlight: this.inFlight, pending: this.pending, text: this.lastProblem });
  }

  idle() {
    return this.rows === 0 && this.inFlight === 0;
  }

  // Nothing more will happen before deadline without outside help.
  stalled(deadline) {
    if (this.inFlight > 0) return false;
    if (this.paused) return true;
    for (const key of this.keys.values()) {
      if (key.rows.length && key.retryAt <= deadline) return false;
    }
    return true;
  }

  notifyWaiters() {
    const w = this.waiters;
    this.waiters = [];
    for (const fn of w) fn();
  }

  waitChange(ms) {
    return new Promise((resolve) => {
      const t = setTimeout(resolve, ms);
      this.waiters.push(() => {
        clearTimeout(t);
        resolve();
      });
    });
  }

  // Flush everything, waiting at most timeoutMs. Rows still buffered at the
  // deadline fail their messages.
  async close(timeoutMs) {
    this.closing = true;
    clearInterval(this.timer);
    const deadline = this.now() + timeoutMs;
    this.flush();
    while (!this.idle() && this.now() < deadline && !this.stalled(deadline)) {
      this.pump();
      await this.waitChange(Math.min(100, Math.max(1, deadline - this.now())));
    }
    if (this.retryTimer) clearTimeout(this.retryTimer);
    if (this.probeTimer) clearTimeout(this.probeTimer);
    this.probeTimer = null;
    const left = [];
    for (const key of this.keys.values()) {
      for (const e of key.rows) left.push(e);
      key.rows = [];
    }
    this.rows = 0;
    this.bytes = 0;
    if (left.length) {
      const err = new WriteError(`node closed with ${left.length} rows still buffered`, { reason: 'closed', rows: left.length });
      for (const e of left) e.handle.fail(err);
    }
    this.closed = true;
    return { unsent: left.length, inFlight: this.inFlight };
  }
}

module.exports = { Writer, WriteError, GROW_AFTER_MIN, GROW_AFTER_MAX };
