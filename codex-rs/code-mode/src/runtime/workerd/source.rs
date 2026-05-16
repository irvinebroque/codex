use std::fs;
use std::path::Path;

const WORKERD_COMPATIBILITY_DATE: &str = "2026-05-07";

pub(super) fn write_runtime_files(
    temp_dir: &Path,
    source: &str,
    token: &str,
) -> Result<(), String> {
    fs::write(temp_dir.join("config.capnp"), config_source())
        .map_err(|err| format!("failed to write workerd config: {err}"))?;
    fs::write(temp_dir.join("worker.js"), worker_source(token)?)
        .map_err(|err| format!("failed to write workerd control worker: {err}"))?;
    fs::write(temp_dir.join("exec_main.mjs"), exec_source(source))
        .map_err(|err| format!("failed to write exec source for workerd: {err}"))
}

fn exec_source(source: &str) -> String {
    format!(
        r#"export async function __codexRun() {{
{source}
}}
"#
    )
}

fn worker_source(token: &str) -> Result<String, String> {
    let token = serde_json::to_string(token)
        .map_err(|err| format!("failed to encode workerd auth token: {err}"))?;
    Ok(WORKER_SOURCE.replace("__CODEX_AUTH_TOKEN__", &token))
}

fn config_source() -> String {
    format!(
        r#"using Workerd = import "/workerd/workerd.capnp";

const config :Workerd.Config = (
  services = [
    (name = "main", worker = .mainWorker),
    (name = "internet", network = (allow = [])),
  ],
  sockets = [ (name = "http", address = "127.0.0.1:0", http = (), service = "main") ],
);

const mainWorker :Workerd.Worker = (
  modules = [
    (name = "worker.js", esModule = embed "worker.js"),
    (name = "exec_main.mjs", esModule = embed "exec_main.mjs"),
  ],
  compatibilityDate = "{WORKERD_COMPATIBILITY_DATE}",
  compatibilityFlags = ["no_handle_cross_request_promise_resolution"],
);
"#
    )
}

const WORKER_SOURCE: &str = r#"
const nativeSetTimeout = globalThis.setTimeout.bind(globalThis);
const nativeClearTimeout = globalThis.clearTimeout.bind(globalThis);
const NativeResponse = globalThis.Response;
const NativeURL = globalThis.URL;
const EXIT_SENTINEL = "__codex_code_mode_exit__";
const AUTH_HEADER = "x-codex-workerd-token";
const CODEX_AUTH_TOKEN = __CODEX_AUTH_TOKEN__;
const CONTINUATION_EVENT_TIMEOUT_MS = 25;

let state = {
  started: false,
  completed: false,
  events: [],
  waiters: [],
  pendingTools: new Map(),
  pendingTimeouts: new Map(),
  nextToolCallId: 1,
  nextTimeoutId: 1,
  storedValues: {},
  toolCallId: "",
};

const PRUNED_GLOBALS = [
  "AbortController",
  "AbortSignal",
  "atob",
  "Blob",
  "btoa",
  "ByteLengthQueuingStrategy",
  "Cache",
  "caches",
  "CacheStorage",
  "CloseEvent",
  "Cloudflare",
  "CompressionStream",
  "console",
  "CountQueuingStrategy",
  "Crypto",
  "crypto",
  "CryptoKey",
  "CustomEvent",
  "DecompressionStream",
  "DOMException",
  "Event",
  "EventSource",
  "EventTarget",
  "fetch",
  "File",
  "FixedLengthStream",
  "FormData",
  "Headers",
  "IdentityTransformStream",
  "MessageEvent",
  "navigator",
  "origin",
  "Performance",
  "performance",
  "queueMicrotask",
  "ReadableByteStreamController",
  "ReadableStream",
  "ReadableStreamBYOBReader",
  "ReadableStreamBYOBRequest",
  "ReadableStreamDefaultController",
  "ReadableStreamDefaultReader",
  "Request",
  "Response",
  "Scheduler",
  "scheduler",
  "self",
  "ServiceWorkerGlobalScope",
  "structuredClone",
  "SubtleCrypto",
  "TextDecoder",
  "TextEncoder",
  "TransformStream",
  "TransformStreamDefaultController",
  "URL",
  "URLPattern",
  "URLSearchParams",
  "WebAssembly",
  "WebSocket",
  "WebTransport",
  "WritableStream",
  "WritableStreamDefaultController",
  "WritableStreamDefaultWriter",
];

function pushEvent(event) {
  state.events.push(event);
  const waiters = state.waiters.splice(0);
  for (const waiter of waiters) {
    waiter();
  }
}

function drainEvents() {
  return state.events.splice(0);
}

function sleep(ms) {
  return new Promise((resolve) => nativeSetTimeout(resolve, ms));
}

async function waitForEvents(timeoutMs) {
  if (state.events.length > 0 || state.completed || timeoutMs <= 0) {
    await sleep(0);
    return drainEvents();
  }

  return await new Promise((resolve) => {
    let done = false;
    const finish = () => {
      if (done) return;
      done = true;
      nativeClearTimeout(timer);
      resolve(drainEvents());
    };
    const timer = nativeSetTimeout(finish, timeoutMs);
    state.waiters.push(finish);
  });
}

function errorToText(error) {
  if (error && typeof error.stack === "string") {
    return error.stack;
  }
  return String(error);
}

function serializeOutputText(value) {
  if (
    value === undefined ||
    value === null ||
    typeof value === "boolean" ||
    typeof value === "number" ||
    typeof value === "bigint" ||
    typeof value === "string"
  ) {
    return String(value);
  }
  const stringified = JSON.stringify(value);
  return stringified === undefined ? String(value) : stringified;
}

function jsonClone(value) {
  const stringified = JSON.stringify(value);
  if (stringified === undefined) {
    return undefined;
  }
  return JSON.parse(stringified);
}

function validationError(message) {
  throw message;
}

function normalizeImage(value, detailOverride) {
  let imageUrl;
  let detail;
  if (typeof value === "string") {
    imageUrl = value;
  } else if (value && typeof value === "object" && !Array.isArray(value)) {
    if ("image_url" in value && value.image_url !== undefined) {
      if (typeof value.image_url !== "string") {
        validationError("image expects a non-empty image URL string, an object with image_url and optional detail, or a raw MCP image block");
      }
      imageUrl = value.image_url;
      detail = value.detail;
    } else if (value.type === "image") {
      const data = value.data;
      if (typeof data !== "string" || data.length === 0) {
        validationError("image expected MCP image data");
      }
      if (data.toLowerCase().startsWith("data:")) {
        imageUrl = data;
      } else {
        const mimeType = value.mimeType || value.mime_type || "application/octet-stream";
        imageUrl = `data:${mimeType};base64,${data}`;
      }
      const metaDetail = value._meta && value._meta["codex/imageDetail"];
      if (["auto", "low", "high", "original"].includes(metaDetail)) {
        detail = metaDetail;
      }
    }
  }

  if (typeof detailOverride === "string") {
    detail = detailOverride;
  } else if (detailOverride !== undefined && detailOverride !== null) {
    validationError("image detail must be a string when provided");
  }

  if (typeof imageUrl !== "string" || imageUrl.length === 0) {
    validationError("image expects a non-empty image URL string, an object with image_url and optional detail, or a raw MCP image block");
  }
  const lowerUrl = imageUrl.toLowerCase();
  if (!lowerUrl.startsWith("http://") && !lowerUrl.startsWith("https://") && !lowerUrl.startsWith("data:")) {
    validationError("image expects an http(s) or data URL");
  }

  if (detail === undefined || detail === null) {
    detail = "high";
  }
  const normalizedDetail = String(detail).toLowerCase();
  if (!["auto", "low", "high", "original"].includes(normalizedDetail)) {
    validationError("image detail must be one of: auto, low, high, original");
  }

  return {
    type: "input_image",
    image_url: imageUrl,
    detail: normalizedDetail,
  };
}

function installGlobals(config) {
  delete globalThis.Atomics;
  delete globalThis.SharedArrayBuffer;
  for (const name of PRUNED_GLOBALS) {
    delete globalThis[name];
  }

  state.storedValues = config.stored_values || {};
  state.toolCallId = config.tool_call_id || "";

  const tools = {};
  const allTools = [];
  for (const tool of config.enabled_tools || []) {
    tools[tool.global_name] = (...args) => {
      const id = `tool-${state.nextToolCallId++}`;
      let serializedInput;
      if (args.length > 0) {
        serializedInput = jsonClone(args[0]);
      }
      return new Promise((resolve, reject) => {
        state.pendingTools.set(id, { resolve, reject });
        const event = {
          type: "tool_call",
          id,
          name: tool.tool_name,
          kind: tool.kind,
        };
        if (serializedInput !== undefined) {
          event.input = serializedInput;
        }
        pushEvent(event);
      });
    };
    allTools.push({ name: tool.global_name, description: tool.description });
  }

  globalThis.tools = tools;
  globalThis.ALL_TOOLS = allTools;
  globalThis.clearTimeout = (timeoutId) => {
    if (timeoutId !== undefined && timeoutId !== null) {
      state.pendingTimeouts.delete(Number(timeoutId));
    }
  };
  globalThis.setTimeout = (callback, delayMs = 0) => {
    if (typeof callback !== "function") {
      validationError("setTimeout expects a function callback");
    }
    const timeoutId = state.nextTimeoutId++;
    const delay = Number(delayMs);
    const normalizedDelay = Number.isFinite(delay) && delay > 0 ? Math.trunc(delay) : 0;
    state.pendingTimeouts.set(timeoutId, callback);
    pushEvent({ type: "set_timeout", id: timeoutId, delay_ms: normalizedDelay });
    return timeoutId;
  };
  globalThis.text = (value) => {
    pushEvent({
      type: "content_item",
      item: { type: "input_text", text: serializeOutputText(value) },
    });
  };
  globalThis.image = (value, detailOverride) => {
    pushEvent({
      type: "content_item",
      item: normalizeImage(value, detailOverride),
    });
  };
  globalThis.store = (key, value) => {
    const name = String(key);
    const cloned = jsonClone(value);
    if (cloned === undefined) {
      validationError(`Unable to store ${JSON.stringify(name)}. Only plain serializable objects can be stored.`);
    }
    state.storedValues[name] = cloned;
  };
  globalThis.load = (key) => state.storedValues[String(key)];
  globalThis.notify = (value) => {
    const text = serializeOutputText(value);
    if (text.trim() === "") {
      validationError("notify expects non-empty text");
    }
    pushEvent({
      type: "notify",
      call_id: state.toolCallId,
      text,
    });
  };
  globalThis.yield_control = () => {
    pushEvent({ type: "yield_requested" });
  };
  globalThis.exit = () => {
    throw EXIT_SENTINEL;
  };
}

function complete(errorText) {
  state.completed = true;
  pushEvent({
    type: "result",
    stored_values: state.storedValues,
    error_text: errorText,
  });
}

function start(config, ctx) {
  if (state.started) {
    return;
  }
  state.started = true;
  installGlobals(config);
  const runPromise = import("./exec_main.mjs").then(
    (module) => module.__codexRun(),
  ).then(
    () => complete(null),
    (error) => complete(error === EXIT_SENTINEL ? null : errorToText(error)),
  );
  ctx.waitUntil(runPromise);
}

async function resolveTool(id, result, isError) {
  const pending = state.pendingTools.get(id);
  if (!pending) {
    throw new Error(`unknown tool call \`${id}\``);
  }
  state.pendingTools.delete(id);
  if (isError) {
    pending.reject(result);
  } else {
    pending.resolve(result);
  }
  await sleep(0);
}

async function fireTimeout(id) {
  const callback = state.pendingTimeouts.get(id);
  if (!callback) {
    return;
  }
  state.pendingTimeouts.delete(id);
  callback();
  await sleep(0);
}

function authorize(request) {
  return request.headers.get(AUTH_HEADER) === CODEX_AUTH_TOKEN;
}

export default {
  async fetch(request, env, ctx) {
    const url = new NativeURL(request.url);
    if (url.pathname === "/health") {
      return new NativeResponse("ok");
    }
    if (!authorize(request)) {
      return new NativeResponse("unauthorized", { status: 401 });
    }

    try {
      if (url.pathname === "/start") {
        const config = await request.json();
        start(config, ctx);
        return NativeResponse.json(await waitForEvents(0));
      }
      if (url.pathname === "/events") {
        const body = await request.json();
        return NativeResponse.json(await waitForEvents(body.timeout_ms || 0));
      }
      if (url.pathname === "/tool-response") {
        const body = await request.json();
        await resolveTool(body.id, body.result, false);
        return NativeResponse.json(await waitForEvents(CONTINUATION_EVENT_TIMEOUT_MS));
      }
      if (url.pathname === "/tool-error") {
        const body = await request.json();
        await resolveTool(body.id, body.error_text, true);
        return NativeResponse.json(await waitForEvents(CONTINUATION_EVENT_TIMEOUT_MS));
      }
      if (url.pathname === "/timeout-fired") {
        const body = await request.json();
        await fireTimeout(body.id);
        return NativeResponse.json(await waitForEvents(CONTINUATION_EVENT_TIMEOUT_MS));
      }
      return new NativeResponse("not found", { status: 404 });
    } catch (error) {
      return new NativeResponse(errorToText(error), { status: 500 });
    }
  },
};
"#;
