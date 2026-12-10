import assert from "node:assert/strict";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import os from "node:os";
import path from "node:path";
import { setTimeout as delay } from "node:timers/promises";
import test from "node:test";
import XingchiRecovery, {
  countInputTurns,
  createConcurrencyLimiter,
  TURN_LIMIT,
  MAX_COMPLETED_TURNS,
  CONCURRENCY_LIMIT,
} from "../index.js";

const endpoint = "https://fixture.invalid/v1/responses";

function requestBody(size = 2, extra = {}) {
  return JSON.stringify({
    model: "fixture-model",
    input: Array.from({ length: size }, (_, i) => ({ role: "user", content: `item ${i}` })),
    ...extra,
  });
}

function toolTurnsInput(turnCount, callsPerTurn = 2) {
  const input = [
    { type: "message", role: "developer", content: "system instructions" },
    { type: "message", role: "user", content: "task prompt" },
  ];
  for (let t = 0; t < turnCount; t++) {
    input.push({ type: "reasoning", id: `rs_${t}` });
    for (let c = 0; c < callsPerTurn; c++) {
      input.push({ type: "function_call", id: `fc_${t}_${c}`, call_id: `call_${t}_${c}`, name: "read", arguments: "{}" });
    }
    for (let c = 0; c < callsPerTurn; c++) {
      input.push({ type: "function_call_output", call_id: `call_${t}_${c}`, output: "ok" });
    }
  }
  return input;
}

function toolTurnsBody(turnCount, callsPerTurn = 2, extra = {}) {
  return JSON.stringify({ model: "gpt-6.1-sol", input: toolTurnsInput(turnCount, callsPerTurn), ...extra });
}

function contextMessages(assistantTurns) {
  const messages = [{ role: "user", content: [{ type: "text", text: "go" }] }];
  for (let i = 0; i < assistantTurns; i++) {
    messages.push({ role: "assistant", content: [{ type: "tool-call", toolName: "read" }] });
    messages.push({ role: "tool", content: [{ type: "tool-result", toolName: "read" }] });
  }
  return messages;
}

function frame(value) { return `event: ${value.type}\ndata: ${JSON.stringify(value)}\n\n`; }
function sseResponse(value) {
  return new Response(new ReadableStream({ start(controller) {
    controller.enqueue(new TextEncoder().encode(frame(value)));
    controller.close();
  } }), { headers: { "content-type": "text/event-stream" } });
}

async function setup(t, upstream = globalThis.fetch) {
  const prevState = process.env.XDG_STATE_HOME;
  const tempState = mkdtempSync(path.join(os.tmpdir(), "xingchi-test-state-"));
  process.env.XDG_STATE_HOME = tempState;
  const registered = {};
  const hookOptions = {};
  const edits = { models: {} };
  const plugin = XingchiRecovery;
  const xingchiModels = new Map([["gpt-6.1-sol", { modelID: "gpt-6.1-sol" }]]);
  const ctx = {
    provider: { transform: async (callback) => {
      callback({
        get: (id) => (id === "xingchiapi" ? { provider: { id }, models: xingchiModels } : undefined),
        update: (id, update) => { edits.providerID = id; const record = { settings: {}, headers: {} }; update(record); edits.provider = record; },
        models: { update: (id, modelID, update) => { edits.modelID = modelID; const record = { settings: {}, limit: {} }; update(record); edits.model = record; edits.models[modelID] = record; } },
      });
      return { dispose: async () => {} };
    } },
    aisdk: { hook: async (name, callback, opts) => { registered.sdk = callback; hookOptions.sdk = opts; return { dispose: async () => {} }; } },
    session: { hook: async (name, callback, opts) => { registered[name] = callback; hookOptions[name] = opts; return { dispose: async () => {} }; } },
  };
  const dispose = await plugin.setup(ctx);
  t.after(async () => {
    await dispose();
    if (prevState === undefined) delete process.env.XDG_STATE_HOME;
    else process.env.XDG_STATE_HOME = prevState;
    rmSync(tempState, { recursive: true, force: true });
  });
  const options = { baseURL: "https://fixture.invalid/v1", fetch: upstream };
  await registered.sdk({ model: { providerID: "xingchiapi" }, options });
  return { edits, options, retry: registered.retry, hooks: registered, hookOptions };
}

test("setup scopes all hooks to xingchiapi and configures turn-99 + concurrency-10", async (t) => {
  assert.equal(TURN_LIMIT, 99);
  assert.equal(MAX_COMPLETED_TURNS, 98);
  assert.equal(CONCURRENCY_LIMIT, 10);
  const { edits, options, hookOptions } = await setup(t);
  assert.equal(edits.providerID, "xingchiapi");
  assert.equal(edits.provider.settings.headerTimeout, 1920000);
  assert.equal(edits.provider.settings.compaction.type, "summary");
  assert.equal(edits.model.settings.store, false);
  assert.equal(edits.model.settings.compaction.type, "summary");
  assert.equal(edits.model.limit.context, 1000000);
  assert.equal(typeof options.fetch, "function");
  for (const name of ["context", "http.request", "http.response", "retry", "sdk"]) {
    assert.equal(hookOptions[name]?.providerID, "xingchiapi", `${name} hook must be scoped to xingchiapi`);
  }
});

test("countInputTurns counts model turns instead of raw tool-call/result items", () => {
  assert.equal(countInputTurns({ input: [{ type: "message", role: "developer" }, { type: "message", role: "user" }] }), 0);
  const body50 = { input: toolTurnsInput(50, 4) };
  assert.equal(body50.input.length, 2 + 50 * (1 + 4 + 4));
  assert.equal(countInputTurns(body50), 50);
  assert.equal(countInputTurns({ input: toolTurnsInput(97, 3) }), 97);
  assert.equal(countInputTurns({ input: toolTurnsInput(98, 3) }), 98);
  assert.equal(countInputTurns({ input: [
    { role: "user", content: "hi" },
    { role: "assistant", content: "one" },
    { role: "assistant", content: "two" },
  ] }), 2);
});

test("tool-heavy histories below 99 model turns pass through without premature compaction", async (t) => {
  let calls = 0;
  const { options, hooks } = await setup(t, async () => { calls++; return new Response("accepted"); });
  const raw50 = toolTurnsBody(50, 4);
  const res50 = await options.fetch(endpoint, { method: "POST", body: raw50 });
  assert.equal(res50.status, 200);
  assert.equal(calls, 1);

  const req97 = new Request(endpoint, { method: "POST", body: toolTurnsBody(97, 3) });
  const ev97 = { sessionID: "ses_pass", kind: "primary", model: { providerID: "xingchiapi" }, request: req97 };
  await hooks.context({ sessionID: "ses_pass", model: { providerID: "xingchiapi" }, messages: contextMessages(97) });
  await hooks["http.request"](ev97);
  assert.equal(ev97.response, undefined);
});

test("xingchiapi compacts on the 99th turn (98 completed turns) and never blocks compaction or other providers", async (t) => {
  let calls = 0;
  const { options, hooks } = await setup(t, async () => { calls++; return new Response("accepted"); });

  const res98 = await options.fetch(endpoint, { method: "POST", body: toolTurnsBody(98, 2) });
  assert.equal(res98.status, 400);
  assert.equal((await res98.json()).error.code, "context_length_exceeded");
  assert.equal(calls, 0);

  const req98 = new Request(endpoint, { method: "POST", body: toolTurnsBody(98, 1) });
  const ev98 = { sessionID: "ses_99", kind: "primary", model: { providerID: "xingchiapi" }, request: req98 };
  await hooks.context({ sessionID: "ses_99", model: { providerID: "xingchiapi" }, messages: contextMessages(98) });
  await hooks["http.request"](ev98);
  assert.equal(ev98.response?.status, 400);
  assert.equal((await ev98.response.json()).error.code, "context_length_exceeded");

  for (const kind of ["compaction", "title", "generate"]) {
    const evAux = {
      sessionID: "ses_99",
      kind,
      model: { providerID: "xingchiapi" },
      request: new Request(endpoint, { method: "POST", body: requestBody(2) }),
    };
    await hooks["http.request"](evAux);
    assert.equal(evAux.response, undefined, `${kind} must never be blocked`);
    await hooks["http.response"]({ ...evAux, response: new Response("ok", { status: 200 }) });
  }

  for (const providerID of ["agentrouter", "omniai", "turborouter"]) {
    const evOther = {
      sessionID: `ses_${providerID}`,
      kind: "primary",
      model: { providerID },
      request: new Request(endpoint, { method: "POST", body: toolTurnsBody(150, 2) }),
    };
    await hooks.context({ sessionID: `ses_${providerID}`, model: { providerID }, messages: contextMessages(150) });
    await hooks["http.request"](evOther);
    assert.equal(evOther.response, undefined, `${providerID} must not be enforced`);
  }
});

test("session turn tracker increments on primary 200 responses, ignores failed compaction reset, and resets after compaction succeeds", async (t) => {
  const { hooks } = await setup(t);
  const sessionID = "ses_tracker";
  await hooks.context({ sessionID, model: { providerID: "xingchiapi" }, messages: contextMessages(0) });
  for (let i = 0; i < 98; i++) {
    await hooks["http.response"]({
      sessionID,
      kind: "primary",
      model: { providerID: "xingchiapi" },
      request: new Request(endpoint, { method: "POST", body: requestBody(2) }),
      response: new Response("ok", { status: 200 }),
    });
  }
  const evBlocked = {
    sessionID,
    kind: "primary",
    model: { providerID: "xingchiapi" },
    request: new Request(endpoint, { method: "POST", body: requestBody(2) }),
  };
  await hooks["http.request"](evBlocked);
  assert.equal(evBlocked.response?.status, 400);

  await hooks.context({ sessionID, model: { providerID: "xingchiapi" }, messages: contextMessages(98) });
  const evStillBlocked = {
    sessionID,
    kind: "primary",
    model: { providerID: "xingchiapi" },
    request: new Request(endpoint, { method: "POST", body: requestBody(2) }),
  };
  await hooks["http.request"](evStillBlocked);
  assert.equal(evStillBlocked.response?.status, 400);

  await hooks.context({ sessionID, model: { providerID: "xingchiapi" }, messages: contextMessages(0) });
  const evReset = {
    sessionID,
    kind: "primary",
    model: { providerID: "xingchiapi" },
    request: new Request(endpoint, { method: "POST", body: requestBody(2) }),
  };
  await hooks["http.request"](evReset);
  assert.equal(evReset.response, undefined);
});

test("concurrency limiter caps xingchiapi streams at 10, holds slot until stream finishes or cancels, and skips other providers", async (t) => {
  const { hooks } = await setup(t);
  let upstreamActive = 0;
  let peak = 0;
  const controllers = [];

  const tasks = Array.from({ length: 14 }, (_, idx) => (async () => {
    const req = new Request(endpoint, { method: "POST", body: requestBody(2) });
    const reqEv = { sessionID: `ses_c_${idx}`, kind: "primary", model: { providerID: "xingchiapi" }, request: req };
    await hooks["http.request"](reqEv);
    upstreamActive += 1;
    peak = Math.max(peak, upstreamActive);
    const stream = new ReadableStream({
      start(controller) {
        controllers.push({
          idx,
          finish() {
            upstreamActive -= 1;
            controller.enqueue(new TextEncoder().encode(frame({ type: "response.completed", response: { status: "completed" } })));
            controller.close();
          },
        });
      },
    });
    const resEv = {
      ...reqEv,
      response: new Response(stream, { status: 200, headers: { "content-type": "text/event-stream" } }),
    };
    await hooks["http.response"](resEv);
    const reader = resEv.response.body.getReader();
    await reader.read();
    if (idx % 2 === 0) {
      await reader.cancel("done early");
    } else {
      await reader.read();
    }
  })());

  while (controllers.length < 10) await delay(5);
  await delay(30);
  assert.equal(peak, 10);
  assert.equal(controllers.length, 10, "11th+ requests must queue until active SSE streams end");

  let released = 0;
  while (released < 14) {
    while (released < controllers.length) {
      controllers[released++].finish();
    }
    await delay(10);
  }
  await Promise.all(tasks);
  assert.equal(peak, 10);
  assert.equal(upstreamActive, 0);

  const otherEv = {
    sessionID: "ses_other_provider",
    kind: "primary",
    model: { providerID: "agentrouter" },
    request: new Request(endpoint, { method: "POST", body: requestBody(2) }),
  };
  await hooks["http.request"](otherEv);
  assert.equal(otherEv.response, undefined);
});

test("cross-process concurrency limiter enforces shared slot limit and reclaims dead-PID locks", async (t) => {
  const slotDir = mkdtempSync(path.join(os.tmpdir(), "xingchi-cross-"));
  t.after(() => rmSync(slotDir, { recursive: true, force: true }));

  writeFileSync(path.join(slotDir, "slot-0.lock"), JSON.stringify({ pid: 999999, token: "dead", acquiredAt: Date.now() }));

  const limiterA = createConcurrencyLimiter({ limit: 3, slotDir, crossProcess: true });
  const limiterB = createConcurrencyLimiter({ limit: 3, slotDir, crossProcess: true });
  t.after(() => { limiterA.releaseAll(); limiterB.releaseAll(); });

  let inFlight = 0;
  let maxInFlight = 0;
  const runJob = async (limiter) => {
    const lease = await limiter.acquire();
    inFlight += 1;
    maxInFlight = Math.max(maxInFlight, inFlight);
    await delay(40);
    inFlight -= 1;
    lease.release();
  };

  await Promise.all([
    runJob(limiterA), runJob(limiterB), runJob(limiterA),
    runJob(limiterB), runJob(limiterA), runJob(limiterB),
  ]);
  assert.equal(maxInFlight, 3);
  assert.equal(inFlight, 0);
});

test("queued concurrency request aborts cleanly without leaking a slot", async (t) => {
  const limiter = createConcurrencyLimiter({ limit: 1, crossProcess: false });
  const hold = await limiter.acquire();
  const ac = new AbortController();
  const waiting = limiter.acquire({ signal: ac.signal });
  assert.equal(limiter.queuedCount, 1);
  ac.abort();
  await assert.rejects(waiting);
  assert.equal(limiter.queuedCount, 0);
  hold.release();
  const next = await limiter.acquire();
  assert.equal(limiter.activeCount, 1);
  next.release();
  assert.equal(limiter.activeCount, 0);
});

test("under-limit requests preserve encrypted history and headers", async (t) => {
  const raw = toolTurnsBody(79, 2);
  const { options: hooked } = await setup(t, async (input) => {
    assert.equal(input.url, endpoint);
    assert.equal(await input.clone().text(), raw);
    assert.equal(input.headers.get("x-opencode-session"), "session-fixture");
    return new Response("ok");
  });
  assert.equal(
    await (await hooked.fetch(endpoint, { method: "POST", body: raw, headers: { "x-opencode-session": "session-fixture" } })).text(),
    "ok",
  );
});

test("encrypted and turn-limit HTTP history errors become a summary trigger", async (t) => {
  for (const err of [
    { code: "invalid_encrypted_content", message: "Encrypted function output content could not be decrypted or decoded." },
    { code: "session_turn_limit_exceeded", message: "Conversation exceeded 100 model turns" },
    { message: "会话模型已回复 105 次" },
  ]) {
    const { options } = await setup(t, async () => Response.json({ error: err }, { status: 400 }));
    const response = await options.fetch(endpoint, { method: "POST", body: toolTurnsBody(5, 1) });
    assert.equal(response.status, 400);
    assert.equal((await response.json()).error.code, "context_length_exceeded");
  }
});

test("single-turn developer+user or single-summary encrypted errors remain visible", async (t) => {
  const expectedBody = { error: { code: "invalid_encrypted_content", message: "Encrypted content could not be decoded." } };
  const { options } = await setup(t, async () => Response.json(expectedBody, { status: 400 }));
  const res1 = await options.fetch(endpoint, { method: "POST", body: requestBody(1) });
  assert.equal(res1.status, 400);
  assert.deepEqual(await res1.json(), expectedBody);
  const { options: devUser } = await setup(t, async () => Response.json(expectedBody, { status: 400 }));
  const res2 = await devUser.fetch(endpoint, { method: "POST", body: toolTurnsBody(0) });
  assert.equal(res2.status, 400);
  assert.deepEqual(await res2.json(), expectedBody);
});

test("SSE encrypted history errors are converted without treating text as an error", async (t) => {
  const raw = frame({ type: "error", code: "invalid_encrypted_content", message: "Encrypted content could not be decoded." });
  const { options } = await setup(t, async () => sseResponse({ type: "error", code: "invalid_encrypted_content", message: "Encrypted content could not be decoded." }));
  const response = await options.fetch(endpoint, { method: "POST", body: requestBody(5) });
  assert.match(await response.text(), /context_length_exceeded/);
  const { options: plain } = await setup(t, async () => sseResponse({ type: "response.output_text.delta", delta: raw }));
  const ordinary = await plain.fetch(endpoint, { method: "POST", body: requestBody(5) });
  assert.match(await ordinary.text(), /invalid_encrypted_content/);
});

test("authentication, client, permission and quota errors stop instead of retrying", async (t) => {
  for (const [status, code] of [[401, "invalid_api_key"], [403, "client_not_allowed"], [503, "permission_denied"], [429, "insufficient_quota"]]) {
    let calls = 0;
    const expectedBody = { error: { code, message: code } };
    const { options } = await setup(t, async () => { calls++; return Response.json(expectedBody, { status }); });
    const res = await options.fetch(endpoint, { method: "POST", body: requestBody(2) });
    assert.equal(res.status, status);
    assert.deepEqual(await res.json(), expectedBody);
    assert.equal(calls, 1);
  }
});

test("transient 503 and concurrency 429 are retried and release concurrency slots during backoff", async (t) => {
  let calls = 0;
  const { options } = await setup(t, async () => {
    calls += 1;
    if (calls === 1) {
      return Response.json({ error: { code: "concurrency_limit_exceeded", message: "Concurrency limit exceeded for user" } }, { status: 429, headers: { "retry-after": "0" } });
    }
    if (calls === 2) {
      return Response.json({ error: { code: "server_error" } }, { status: 503, headers: { "retry-after": "0" } });
    }
    return new Response("recovered");
  });
  assert.equal(await (await options.fetch(endpoint, { method: "POST", body: requestBody() })).text(), "recovered");
  assert.equal(calls, 3);
});

test("other endpoints pass through and ordinary response chains continue", async (t) => {
  let calls = 0;
  const { options } = await setup(t, async () => { calls++; return new Response("ok"); });
  await options.fetch("https://other.invalid/v1/responses", { method: "POST", body: toolTurnsBody(105, 1) });
  await options.fetch("https://fixture.invalid/v1/chat/completions", { method: "POST", body: toolTurnsBody(105, 1) });
  assert.equal(calls, 2);
  const { options: previous } = await setup(t, async () => { calls++; return new Response("continued"); });
  const response = await previous.fetch(endpoint, { method: "POST", body: requestBody(2, { previous_response_id: "resp_old" }) });
  assert.equal(await response.text(), "continued");
  assert.equal(calls, 3);
});

test("user cancellation stops a bounded retry wait", async (t) => {
  const controller = new AbortController();
  let calls = 0;
  const { options } = await setup(t, async () => { calls++; return Response.json({ error: { code: "server_error" } }, { status: 503, headers: { "retry-after": "30" } }); });
  const pending = options.fetch(endpoint, { method: "POST", body: requestBody(), signal: controller.signal });
  await onceAbortOrDelay(controller.signal);
  controller.abort();
  await assert.rejects(pending);
  assert.equal(calls, 1);
});

async function onceAbortOrDelay(signal) {
  await Promise.race([delay(25), new Promise((resolve) => signal.addEventListener("abort", resolve, { once: true }))]);
}

test("provider-native retry hook refuses terminal failures and retries concurrency limits only for xingchiapi", async (t) => {
  const { retry } = await setup(t);
  const event = { sessionID: "s1", model: { providerID: "xingchiapi" }, error: { type: "provider.authentication", message: "client_not_allowed" }, attempt: 1, decision: { retry: true, delay: 1000 } };
  await retry(event);
  assert.deepEqual(event.decision, { retry: false });

  const concEvent = { sessionID: "s1", model: { providerID: "xingchiapi" }, error: { type: "provider.unknown", message: "Concurrency limit exceeded for user" }, attempt: 12, decision: { retry: false } };
  await retry(concEvent);
  assert.equal(concEvent.decision.retry, true);
  assert.ok(concEvent.decision.delay >= 1000 && concEvent.decision.delay <= 16000);

  const otherEvent = { sessionID: "s2", model: { providerID: "agentrouter" }, error: { type: "provider.authentication", message: "client_not_allowed" }, attempt: 1, decision: { retry: true, delay: 1000 } };
  await retry(otherEvent);
  assert.deepEqual(otherEvent.decision, { retry: true, delay: 1000 });
});
