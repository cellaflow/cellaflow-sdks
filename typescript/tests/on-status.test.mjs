// onStatus: what the engine's answers show about a call. Runs against dist/
// with a scripted engine client, so no engine is needed.
import { test } from "node:test";
import assert from "node:assert/strict";

import { CacheStatus, LeaseNotAcquired, LeaseLostError, WorkflowContext, step, tool } from "../dist/index.js";
import { serialize } from "../dist/serialization.js";
import { runWithContext } from "../dist/context.js";

function scriptedClient(answers = [], { renew, delayMs = 0 } = {}) {
  const calls = { acquires: [], renewals: 0, commits: 0, releases: 0 };
  return {
    calls,
    async checkIdempotencyCache(agentId, key, waitTimeoutMs, leaseTtlMs, sessionId, sequence, deadline) {
      calls.acquires.push([agentId, key, waitTimeoutMs, leaseTtlMs, sessionId, sequence, deadline]);
      if (delayMs) await new Promise((r) => setTimeout(r, delayMs));
      const next = answers.shift();
      if (next) return next;
      return { status: CacheStatus.ACQUIRED, fencingToken: 41n, heartbeatIntervalMs: 250n };
    },
    async renewLease(agentId, key, fencingToken, extendMs) {
      calls.renewals += 1;
      if (renew) return renew();
      return { renewed: true, newExpiresAtMs: BigInt(Date.now() + extendMs) };
    },
    async commitStep() {
      calls.commits += 1;
      return {};
    },
    async releaseLease() {
      calls.releases += 1;
      return { released: true };
    },
    close() {},
  };
}

const session = (client) =>
  new WorkflowContext({
    client,
    sessionId: "s-status",
    workflowVersion: "1.0.0",
    coordinationId: "order-1",
    historyKnown: true,
  });

const hit = (result) => ({
  status: CacheStatus.HIT,
  cachedResult: { outputPayload: serialize({ result }) },
});
const inProgress = () => ({ status: CacheStatus.IN_PROGRESS, retryAfterMs: 1n });

test("a granted call reports acquired once, before the body", async () => {
  const client = scriptedClient();
  const order = [];
  const events = [];
  const charge = tool(
    async () => {
      order.push("body");
      return 1;
    },
    { toolName: "charge", onStatus: (e) => (events.push(e), order.push(e.status)) },
  );
  assert.equal(await runWithContext(session(client), () => charge()), 1);
  assert.deepEqual(order, ["acquired", "body"]);
  assert.deepEqual(events, [{ status: "acquired", stepName: "charge", sessionId: "s-status", sequence: events[0].sequence }]);
  assert.equal(typeof events[0].sequence, "number");
  assert.equal(events[0].sequence, client.calls.acquires[0][5]);
  assert.ok(Object.isFrozen(events[0]));
});

test("in_progress repeats, then acquired; step alias supports onStatus", async () => {
  const client = scriptedClient([inProgress(), inProgress()]);
  const seen = [];
  const charge = step(async () => "ok", { toolName: "charge", onStatus: (e) => seen.push(e.status) });
  await runWithContext(session(client), () => charge());
  assert.deepEqual(seen, ["in_progress", "in_progress", "acquired"]);
  assert.equal(client.calls.acquires.length, 3);
});

test("a hit reports cache_hit before the payload is decoded, and runs no body", async () => {
  const client = scriptedClient([{ status: CacheStatus.HIT, cachedResult: { outputPayload: new Uint8Array([0xff, 0xfe]) } }]);
  const seen = [];
  let ran = false;
  const charge = tool(async () => (ran = true), { toolName: "charge", onStatus: (e) => seen.push(e.status) });
  // The undecodable payload fails the call, but the answer was a hit and is reported first.
  await assert.rejects(runWithContext(session(client), () => charge()));
  assert.deepEqual(seen, ["cache_hit"]);
  assert.equal(ran, false);
});

test("a hit with a result reports cache_hit once", async () => {
  const client = scriptedClient([inProgress(), hit("done")]);
  const seen = [];
  const charge = tool(async () => "never", { toolName: "charge", onStatus: (e) => seen.push(e.status) });
  assert.equal(await runWithContext(session(client), () => charge()), "done");
  assert.deepEqual(seen, ["in_progress", "cache_hit"]);
});

test("no event for a failed request or an unknown status", async () => {
  const seen = [];
  const failing = scriptedClient();
  failing.checkIdempotencyCache = async () => {
    throw Object.assign(new Error("[internal] boom"), { code: 3 });
  };
  const a = tool(async () => 1, { toolName: "a", onStatus: (e) => seen.push(e.status) });
  await assert.rejects(runWithContext(session(failing), () => a()));

  const unknown = scriptedClient([{ status: 999 }]);
  let ran = false;
  const b = tool(async () => (ran = true), { toolName: "b", onStatus: (e) => seen.push(e.status) });
  await runWithContext(session(unknown), () => b());
  assert.equal(ran, true);
  assert.deepEqual(seen, []);
});

test("no event for a grant that could not be confirmed", async () => {
  const client = scriptedClient(
    [0, 1, 2].map(() => ({ status: CacheStatus.ACQUIRED, fencingToken: 41n, heartbeatIntervalMs: 2n })),
    { renew: () => ({ renewed: false, failureReason: 2 }), delayMs: 10 },
  );
  const seen = [];
  const charge = tool(async () => 1, { toolName: "charge", onStatus: (e) => seen.push(e.status) });
  await assert.rejects(runWithContext(session(client), () => charge()), (e) => e instanceof LeaseNotAcquired);
  assert.deepEqual(seen, []);
});

test("callback exceptions and rejections are isolated", async () => {
  const warnings = [];
  const warn = console.warn;
  console.warn = (...a) => warnings.push(a.join(" "));
  const unhandled = [];
  const onUnhandled = (e) => unhandled.push(e);
  process.on("unhandledRejection", onUnhandled);
  try {
    const client = scriptedClient([inProgress(), hit(7)]);
    const throwing = tool(async () => 1, {
      toolName: "t",
      onStatus: () => {
        throw new Error("secret detail");
      },
    });
    assert.equal(await runWithContext(session(client), () => throwing()), 7);

    const granted = scriptedClient();
    let ran = false;
    const rejecting = tool(async () => (ran = true), { toolName: "r", onStatus: async () => Promise.reject(new Error("x")) });
    await runWithContext(session(granted), () => rejecting());
    assert.equal(ran, true);
    await new Promise((r) => setTimeout(r, 20));
    assert.deepEqual(unhandled, []);
    assert.ok(warnings.length >= 2);
    assert.ok(warnings.every((w) => !w.includes("secret detail")));
  } finally {
    console.warn = warn;
    process.off("unhandledRejection", onUnhandled);
  }
});

test("a slow observer that outlives the lease keeps the body from starting", async () => {
  const client = scriptedClient();
  let ran = false;
  const restoreFns = [];
  const charge = tool(
    async () => {
      ran = true;
    },
    {
      toolName: "charge",
      ttlMs: 1000,
      onStatus: (e) => {
        if (e.status !== "acquired") return;
        const perf = performance.now.bind(performance);
        const wall = Date.now;
        Object.defineProperty(performance, "now", { value: () => perf() + 60_000, configurable: true, writable: true });
        Date.now = () => wall() + 60_000;
        restoreFns.push(() => {
          delete performance.now;
          Date.now = wall;
        });
      },
    },
  );
  try {
    await assert.rejects(runWithContext(session(client), () => charge()), (e) => e instanceof LeaseLostError);
  } finally {
    restoreFns.forEach((f) => f());
  }
  assert.equal(ran, false);
});

test("a fast answer still backs off when the observer takes long", async () => {
  const perf = performance.now.bind(performance);
  const setT = globalThis.setTimeout;
  const delays = [];
  let offset = 0;
  const client = scriptedClient([inProgress()]);
  const next = client.checkIdempotencyCache;
  client.checkIdempotencyCache = async (...a) => {
    offset = 0; // the clock is back to normal for the retry
    return next(...a);
  };
  Object.defineProperty(performance, "now", { value: () => perf() + offset, configurable: true, writable: true });
  globalThis.setTimeout = (fn, ms, ...rest) => (delays.push(ms), setT(fn, 0, ...rest));
  const charge = tool(async () => 1, {
    toolName: "charge",
    onStatus: (e) => {
      if (e.status === "in_progress") offset = 60_000; // slow observer, after the fast answer
    },
  });
  try {
    await runWithContext(session(client), () => charge());
  } finally {
    globalThis.setTimeout = setT;
    delete performance.now;
  }
  assert.ok(delays.includes(50), `expected a 50 ms back-off, saw ${delays}`);
  assert.equal(client.calls.acquires.length, 2);
});

test("a throwing logger cannot replace the call's outcome", async () => {
  const warn = console.warn;
  console.warn = () => {
    throw new Error("logger down");
  };
  try {
    const client = scriptedClient();
    const charge = tool(async () => 5, {
      toolName: "charge",
      onStatus: () => {
        throw new Error("observer");
      },
    });
    assert.equal(await runWithContext(session(client), () => charge()), 5);
    assert.equal(client.calls.commits, 1);
  } finally {
    console.warn = warn;
  }
});

test("onStatus adds no requests and does not change their arguments", async () => {
  const run = async (opts) => {
    const client = scriptedClient([inProgress()]);
    const charge = tool(async () => 1, { toolName: "charge", ...opts });
    await runWithContext(session(client), () => charge());
    return client.calls;
  };
  const plain = await run({});
  const observed = await run({ onStatus: () => {} });
  assert.deepEqual(observed.acquires, plain.acquires);
  assert.equal(observed.commits, plain.commits);
  assert.equal(observed.releases, plain.releases);
});

test("onStatus must be a function", () => {
  assert.throws(() => tool(async () => 1, { toolName: "x", onStatus: 3 }), /onStatus must be a function/);
});
