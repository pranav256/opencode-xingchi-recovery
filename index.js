import { setTimeout as delay } from "node:timers/promises";
import { Plugin } from "@opencode/plugin";

const XINGCHI_PROVIDER_ID = "xingchiapi";
const RETRY_WINDOW_MS = 30 * 60 * 1000;
// Trigger compaction when entering the 99th model turn (after 98 completed turns)
// so xingchiapi's hard 100-turn cap is never reached, leaving room for the summary call.
export const TURN_LIMIT = 99;
export const MAX_COMPLETED_TURNS = TURN_LIMIT - 1;

function details(value) {
  let error = value?.error ?? value?.response?.error ?? value;
  if (typeof value?.response?.body === "string") {
    try {
      const parsed = JSON.parse(value.response.body);
      error = parsed?.error ?? error;
    } catch { /* Keep the provider's typed error when its body is not JSON. */ }
  }
  if (typeof error === "string") return { message: error };
  return error && typeof error === "object" ? error : {};
}

function compactionRequired(value, hasHistory) {
  if (!hasHistory) return false;
  const error = details(value);
  const text = `${error.code ?? ""} ${error.message ?? ""}`.toLowerCase();
  return ["invalid_encrypted_content", "could not be decrypted or decoded", "model turns", "会话模型已回复"]
    .some((marker) => text.includes(marker));
}

function terminalError(value) {
  const error = details(value);
  const text = `${error.code ?? ""} ${error.message ?? ""}`.toLowerCase();
  return ["insufficient_quota", "insufficient quota", "insufficient balance", "balance exhausted",
    "credit balance", "billing_hard_limit", "invalid_api_key", "authentication_error",
    "client_not_allowed", "permission_denied", "余额不足", "额度已用尽", "令牌额度不足"]
    .some((marker) => text.includes(marker));
}

function overflow(message = "maximum context length exceeded: compact history before the 100-turn provider limit") {
  return { code: "context_length_exceeded", message };
}

function isModelItem(item) {
  if (!item || typeof item !== "object") return false;
  if (item.role === "assistant") return true;
  if (item.role === "user" || item.role === "developer" || item.role === "system") return false;
  const type = typeof item.type === "string" ? item.type : "";
  if (type.endsWith("_output")) return false;
  return type === "reasoning" || type === "compaction" || type === "function_call" || type.endsWith("_call");
}

function isBoundaryItem(item) {
  if (!item || typeof item !== "object") return false;
  if (item.role === "user" || item.role === "developer" || item.role === "system") return true;
  const type = typeof item.type === "string" ? item.type : "";
  return type.endsWith("_output");
}

export function countInputTurns(body) {
  const input = body?.input;
  if (!Array.isArray(input)) return 0;
  let turns = 0;
  let inModelTurn = false;
  let sawAssistantMessage = false;
  for (const item of input) {
    if (isBoundaryItem(item)) {
      inModelTurn = false;
      sawAssistantMessage = false;
      continue;
    }
    if (!isModelItem(item)) continue;
    if (item.role === "assistant") {
      if (!inModelTurn || sawAssistantMessage) {
        turns += 1;
        inModelTurn = true;
      }
      sawAssistantMessage = true;
    } else if (!inModelTurn) {
      turns += 1;
      inModelTurn = true;
      sawAssistantMessage = false;
    }
  }
  return turns;
}

function hasMultiTurnHistory(body) {
  if (!body || typeof body !== "object") return false;
  if (countInputTurns(body) > 0) return true;
  if (!Array.isArray(body.input)) return false;
  return body.input.filter((item) => item?.role !== "developer" && item?.role !== "system").length > 1;
}

function streamResponse(response, hasHistory) {
  let pending = "";
  let ended = false;
  const decoder = new TextDecoder();
  const encoder = new TextEncoder();
  const stream = new TransformStream({
    transform(chunk, controller) {
      pending += decoder.decode(chunk, { stream: true });
      let boundary;
      while ((boundary = /\r?\n\r?\n/.exec(pending))) {
        let frame = pending.slice(0, boundary.index + boundary[0].length);
        pending = pending.slice(frame.length);
        const data = frame.split(/\r?\n/).filter((line) => line.startsWith("data:"))
          .map((line) => line.slice(5).trimStart()).join("\n");
        let event;
        try { event = JSON.parse(data); } catch { /* Comments and [DONE] are not JSON events. */ }
        if (["response.completed", "response.failed", "response.incomplete", "error"].includes(event?.type)) ended = true;
        if (["error", "response.failed"].includes(event?.type) && compactionRequired(event, hasHistory)) {
          frame = `event: error\ndata: ${JSON.stringify(overflow())}\n\n`;
        }
        controller.enqueue(encoder.encode(frame));
      }
      if (pending.length > 8 * 1024 * 1024) throw new Error("Upstream SSE frame exceeds 8 MiB");
    },
    flush(controller) {
      if (pending) controller.enqueue(encoder.encode(pending + "\n\n"));
      if (!ended) controller.enqueue(encoder.encode(`event: error\ndata: ${JSON.stringify({
        code: "upstream_stream_incomplete", message: "Server error: upstream stream disconnected before completion",
      })}\n\n`));
    },
  });
  const headers = new Headers(response.headers);
  headers.delete("content-length");
  headers.delete("content-encoding");
  return new Response(response.body.pipeThrough(stream), { status: response.status, headers });
}

async function responseHistory(request) {
  try {
    const body = await request.clone().json();
    return body && typeof body === "object"
      ? {
          body,
          size: Array.isArray(body.input) ? body.input.length : 1,
          turns: countInputTurns(body),
          hasHistory: hasMultiTurnHistory(body),
        }
      : undefined;
  } catch {
    return undefined;
  }
}

export async function responseResult(request, response, allowCompactionMapping = true) {
  if (response.headers.get("x-xingchi-recovery") === "1") return response;
  const url = new URL(request.url);
  if (!url.pathname.endsWith("/responses")) return response;
  const history = await responseHistory(request);
  if (!history) return response;
  if (allowCompactionMapping && response.status === 400) {
    let error;
    try { error = await response.clone().json(); } catch { /* Preserve the provider's raw response. */ }
    if (compactionRequired(error, history.hasHistory)) {
      await response.body?.cancel();
      return Response.json({ error: overflow() }, { status: 400, headers: { "x-xingchi-recovery": "1" } });
    }
  }
  return response.ok && response.body && response.headers.get("content-type")?.includes("text/event-stream")
    ? streamResponse(response, allowCompactionMapping && history.hasHistory)
    : response;
}

export async function guardRequest(request, sessionTurns = 0) {
  if (!new URL(request.url).pathname.endsWith("/responses")) return;
  const history = await responseHistory(request);
  if (!history) return;
  const effectiveTurns = Math.max(history.turns, sessionTurns);
  if (effectiveTurns >= MAX_COMPLETED_TURNS) {
    return Response.json(
      { error: overflow(`maximum context length exceeded: compacting at turn ${TURN_LIMIT} before xingchiapi's 100-turn limit`) },
      { status: 400, headers: { "x-xingchi-recovery": "1" } },
    );
  }
}

export function recoveryFetch(upstream, baseURL, lifetime) {
  const endpoint = new URL(baseURL);
  const pathSuffix = endpoint.pathname.replace(/\/$/, "") + "/responses";
  return async (input, init) => {
    const request = input instanceof Request ? new Request(input, init) : new Request(input, init);
    const url = new URL(request.url);
    if (url.origin !== endpoint.origin || url.pathname !== pathSuffix) return upstream(request, init);
    const guarded = await guardRequest(request);
    if (guarded) return guarded;
    const signal = AbortSignal.any([lifetime.signal, request.signal]);
    const deadline = Date.now() + RETRY_WINDOW_MS;
    for (let attempt = 0; ; attempt++) {
      signal.throwIfAborted();
      let response;
      try {
        response = await upstream(request.clone(), { signal });
      } catch (error) {
        if (signal.aborted || Date.now() >= deadline || !(error instanceof TypeError || error?.name === "TimeoutError")) throw error;
      }
      if (response) {
        let error;
        if (!response.ok) {
          try { error = await response.clone().json(); } catch { /* Preserve non-JSON provider errors. */ }
        }
        const history = await responseHistory(request);
        if (response.status === 400 && compactionRequired(error, history?.hasHistory ?? false)) {
          await response.body?.cancel();
          return Response.json({ error: overflow() }, { status: 400, headers: { "x-xingchi-recovery": "1" } });
        }
        const retryable = (response.status === 429 || response.status >= 500) && !terminalError(error);
        if (!retryable || Date.now() >= deadline) {
          const result = await responseResult(request, response);
          result.headers.set("x-xingchi-recovery", "1");
          return result;
        }
        await response.body?.cancel();
        const retryAfter = response.headers.get("retry-after");
        const seconds = retryAfter ? Number(retryAfter) : NaN;
        const wait = Number.isFinite(seconds) ? seconds * 1000 : Math.min(30000, 1000 * 2 ** Math.min(attempt, 5));
        await delay(Math.max(0, Math.min(deadline - Date.now(), wait)), undefined, { signal });
      }
    }
  };
}

export default Plugin.define({
  id: "xingchi-recovery",
  setup: async (ctx) => {
    const lifetime = new AbortController();
    const registrations = [];
    const sessionTurns = new Map();

    const getState = (sessionID) => {
      let state = sessionTurns.get(sessionID);
      if (!state) {
        state = { windowAssistants: 0, completedResponses: 0 };
        sessionTurns.set(sessionID, state);
      }
      return state;
    };

    registrations.push(await ctx.provider.transform((edit) => {
      const record = typeof edit.get === "function" ? edit.get(XINGCHI_PROVIDER_ID) : undefined;
      if (typeof edit.get === "function" && !record) return;
      edit.update(XINGCHI_PROVIDER_ID, (provider) => {
        provider.settings = {
          ...provider.settings,
          headerTimeout: RETRY_WINDOW_MS + 120000,
          compaction: { type: "summary" },
        };
        const headers = { ...provider.headers };
        if (headers["User-Agent"] === "Cursor/0.45.0") delete headers["User-Agent"];
        provider.headers = headers;
      });
      const modelIDs = record?.models ? Array.from(record.models.keys()) : ["gpt-6.1-sol"];
      for (const modelID of modelIDs) {
        edit.models.update(XINGCHI_PROVIDER_ID, modelID, (model) => {
          model.limit = {
            ...model.limit,
            context: model.limit?.context ?? 1000000,
            output: model.limit?.output ?? 8192,
          };
          model.settings = { ...model.settings, store: false, compaction: { type: "summary" } };
        });
      }
    }));

    registrations.push(await ctx.session.hook("context", (event) => {
      if (event.model?.providerID !== XINGCHI_PROVIDER_ID) return;
      const assistantCount = Array.isArray(event.messages)
        ? event.messages.filter((m) => m?.role === "assistant").length
        : 0;
      const state = getState(event.sessionID);
      if (assistantCount < state.windowAssistants) {
        state.completedResponses = assistantCount;
      }
      state.windowAssistants = assistantCount;
    }, { providerID: XINGCHI_PROVIDER_ID }));

    registrations.push(await ctx.session.hook("http.request", async (event) => {
      if (event.model?.providerID !== XINGCHI_PROVIDER_ID || event.response) return;
      if (event.kind !== "primary") return;
      const state = getState(event.sessionID);
      const trackedTurns = Math.max(state.windowAssistants, state.completedResponses);
      event.response = await guardRequest(event.request, trackedTurns);
    }, { providerID: XINGCHI_PROVIDER_ID }));

    registrations.push(await ctx.session.hook("http.response", async (event) => {
      if (event.model?.providerID !== XINGCHI_PROVIDER_ID) return;
      if (
        event.kind === "primary"
        && event.response?.ok
        && event.response.headers.get("x-xingchi-recovery") !== "1"
      ) {
        getState(event.sessionID).completedResponses += 1;
      }
      event.response = await responseResult(event.request, event.response, event.kind === "primary");
    }, { providerID: XINGCHI_PROVIDER_ID }));

    registrations.push(await ctx.aisdk.hook("sdk", (event) => {
      if (event.model?.providerID !== XINGCHI_PROVIDER_ID) return;
      event.options.headerTimeout = RETRY_WINDOW_MS + 120000;
      event.options.store = false;
      if (typeof event.options.baseURL === "string")
        event.options.fetch = recoveryFetch(event.options.fetch ?? globalThis.fetch, event.options.baseURL, lifetime);
    }, { providerID: XINGCHI_PROVIDER_ID }));

    registrations.push(await ctx.session.hook("retry", (event) => {
      if (event.model?.providerID !== XINGCHI_PROVIDER_ID) return;
      if (compactionRequired(event.error, true)) event.decision = { retry: false };
      if (terminalError({ code: event.error.type, message: event.error.message })) event.decision = { retry: false };
    }, { providerID: XINGCHI_PROVIDER_ID }));

    return async () => {
      lifetime.abort();
      sessionTurns.clear();
      await Promise.all(registrations.map((registration) => registration.dispose()));
    };
  },
});
