use std::fs;
use std::path::Path;

mod dynamic_worker;

const WORKERD_COMPATIBILITY_DATE: &str = "2026-05-07";
const DYNAMIC_WORKER_MODULE: &str = "codex-runtime.js";
const DYNAMIC_WORKER_TEMPLATE_MODULE: &str = "codex-runtime-template.js";

pub(super) fn write_runtime_files(temp_dir: &Path, control_auth_token: &str) -> Result<(), String> {
    fs::write(temp_dir.join("config.capnp"), config_source())
        .map_err(|err| format!("failed to write workerd config: {err}"))?;
    fs::write(
        temp_dir.join("worker.js"),
        worker_source(control_auth_token)?,
    )
    .map_err(|err| format!("failed to write workerd control worker: {err}"))?;
    fs::write(
        temp_dir.join(DYNAMIC_WORKER_TEMPLATE_MODULE),
        dynamic_worker::SOURCE,
    )
    .map_err(|err| format!("failed to write workerd Dynamic Worker template: {err}"))
}

fn worker_source(control_auth_token: &str) -> Result<String, String> {
    let control_auth_token = serde_json::to_string(control_auth_token)
        .map_err(|err| format!("failed to encode workerd auth token: {err}"))?;
    Ok(WORKER_SOURCE
        .replace("__CODEX_CONTROL_AUTH_TOKEN__", &control_auth_token)
        .replace("__WORKERD_COMPATIBILITY_DATE__", WORKERD_COMPATIBILITY_DATE)
        .replace("__DYNAMIC_WORKER_MODULE__", DYNAMIC_WORKER_MODULE)
        .replace(
            "__DYNAMIC_WORKER_TEMPLATE_MODULE__",
            DYNAMIC_WORKER_TEMPLATE_MODULE,
        )
        .replace(
            "__USER_SOURCE_PLACEHOLDER__",
            dynamic_worker::USER_SOURCE_PLACEHOLDER,
        ))
}

fn config_source() -> String {
    format!(
        r#"using Workerd = import "/workerd/workerd.capnp";

const config :Workerd.Config = (
  services = [
    (name = "main", worker = .mainWorker),
    (name = "internet", network = (allow = [])),
  ],
  sockets = [
    (
      name = "control",
      address = "127.0.0.1:0",
      http = (),
      service = "main"
    )
  ],
);

const mainWorker :Workerd.Worker = (
  modules = [
    (name = "worker.js", esModule = embed "worker.js"),
    (name = "{DYNAMIC_WORKER_TEMPLATE_MODULE}", text = embed "{DYNAMIC_WORKER_TEMPLATE_MODULE}"),
  ],
  bindings = [
    (name = "LOADER", workerLoader = ()),
  ],
  compatibilityDate = "{WORKERD_COMPATIBILITY_DATE}",
  compatibilityFlags = [
    "no_handle_cross_request_promise_resolution",
    "experimental",
  ],
);
"#
    )
}

const WORKER_SOURCE: &str = r#"
import dynamicWorkerTemplate from "__DYNAMIC_WORKER_TEMPLATE_MODULE__";

const CONTROL_AUTH_TOKEN = __CODEX_CONTROL_AUTH_TOKEN__;
const DYNAMIC_WORKER_MODULE = "__DYNAMIC_WORKER_MODULE__";
const USER_SOURCE_PLACEHOLDER = "__USER_SOURCE_PLACEHOLDER__";
// The public host contract is a streaming subscription. The adapter drains buffered Dynamic
// Worker events instead of holding a Dynamic Worker RPC promise across later control requests.
const STREAM_POLL_INTERVAL_MS = 25;
const TEXT_ENCODER = new TextEncoder();

let state = {
  executions: new Map(),
};

function dynamicWorkerSource(source) {
  return dynamicWorkerTemplate.replace(USER_SOURCE_PLACEHOLDER, () => source);
}

function dynamicWorkerCode(source) {
  return {
    compatibilityDate: "__WORKERD_COMPATIBILITY_DATE__",
    compatibilityFlags: [
      "no_handle_cross_request_promise_resolution",
    ],
    mainModule: DYNAMIC_WORKER_MODULE,
    modules: {
      [DYNAMIC_WORKER_MODULE]: dynamicWorkerSource(source),
    },
    globalOutbound: null,
  };
}

function executionId(value) {
  return String(value || "default");
}

function runtimeConfig(config) {
  return {
    enabled_tools: config.enabled_tools || [],
    stored_values: config.stored_values || {},
    tool_call_id: config.tool_call_id || "",
  };
}

function getExecution(id) {
  const execution = state.executions.get(executionId(id));
  if (!execution) {
    throw new Error(`unknown execution \`${executionId(id)}\``);
  }
  return execution;
}

function runtimeFor(id, env) {
  const normalizedId = executionId(id);
  const execution = getExecution(normalizedId);
  const worker = env.LOADER.get(normalizedId, () => dynamicWorkerCode(execution.source));
  return worker.getEntrypoint("CodexRuntime");
}

function createExecution(config) {
  const id = executionId(config.execution_id);
  if (state.executions.has(id)) {
    throw new Error(`execution \`${id}\` already started`);
  }

  state.executions.set(id, {
    runtimeConfig: runtimeConfig(config),
    source: String(config.source || ""),
  });
  return { execution_id: id };
}

async function startExecution(config, env, ctx) {
  const id = executionId(config.execution_id);
  const execution = getExecution(id);
  const runtime = runtimeFor(id, env);
  const startPromise = runtime.start(execution.runtimeConfig);
  if (ctx && typeof ctx.waitUntil === "function") {
    ctx.waitUntil(startPromise.catch(() => {}));
  }
  await startPromise;
  return { ok: true };
}

function parseJsonPayload(payloadJson) {
  return payloadJson && payloadJson.length > 0 ? JSON.parse(payloadJson) : null;
}

function sleep(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

class CodexControlApi {
  constructor(env, ctx) {
    this.env = env;
    this.ctx = ctx;
  }

  health() {
    return JSON.stringify({ ok: true });
  }

  createWorker(payloadJson) {
    return JSON.stringify(createExecution(parseJsonPayload(payloadJson)));
  }

  async execute(payloadJson) {
    return JSON.stringify(await startExecution(parseJsonPayload(payloadJson), this.env, this.ctx));
  }

  async start(payloadJson) {
    const body = parseJsonPayload(payloadJson);
    createExecution(body);
    const startBody = { execution_id: body.execution_id };
    return JSON.stringify(await startExecution(startBody, this.env, this.ctx));
  }

  async events(payloadJson) {
    const body = parseJsonPayload(payloadJson);
    const runtime = runtimeFor(body.execution_id, this.env);
    return JSON.stringify(await runtime.events(body.timeout_ms || 0));
  }

  async toolResponse(payloadJson) {
    const body = parseJsonPayload(payloadJson);
    const runtime = runtimeFor(body.execution_id, this.env);
    await runtime.toolResponse(body.id, body.result);
    return JSON.stringify({ ok: true });
  }

  async toolError(payloadJson) {
    const body = parseJsonPayload(payloadJson);
    const runtime = runtimeFor(body.execution_id, this.env);
    await runtime.toolError(body.id, body.error_text);
    return JSON.stringify({ ok: true });
  }

  async timeoutFired(payloadJson) {
    const body = parseJsonPayload(payloadJson);
    const runtime = runtimeFor(body.execution_id, this.env);
    await runtime.timeoutFired(body.id);
    return JSON.stringify({ ok: true });
  }
}

function encodeCapnwebValue(value) {
  if (value === undefined) {
    return ["undefined"];
  }
  if (typeof value === "number" && !Number.isFinite(value)) {
    if (value === Infinity) {
      return ["inf"];
    }
    if (value === -Infinity) {
      return ["-inf"];
    }
    return ["nan"];
  }
  if (Array.isArray(value)) {
    return [value.map(encodeCapnwebValue)];
  }
  if (value && typeof value === "object") {
    const result = {};
    for (const key in value) {
      result[key] = encodeCapnwebValue(value[key]);
    }
    return result;
  }
  return value;
}

function encodeCapnwebError(error) {
  if (error && typeof error === "object") {
    return ["error", error.name || "Error", error.message || String(error), error.stack || null];
  }
  return ["error", "Error", String(error), null];
}

function decodeCapnwebValue(expression) {
  if (Array.isArray(expression)) {
    if (expression.length === 1 && Array.isArray(expression[0])) {
      return expression[0].map(decodeCapnwebValue);
    }
    switch (expression[0]) {
      case "undefined":
        return undefined;
      case "inf":
        return Infinity;
      case "-inf":
        return -Infinity;
      case "nan":
        return NaN;
      default:
        return expression;
    }
  }
  if (expression && typeof expression === "object") {
    const result = {};
    for (const key in expression) {
      result[key] = decodeCapnwebValue(expression[key]);
    }
    return result;
  }
  return expression;
}

async function evaluateCapnwebExpression(expression, exports) {
  if (!Array.isArray(expression)) {
    return decodeCapnwebValue(expression);
  }

  if (expression[0] !== "pipeline" && expression[0] !== "import") {
    return decodeCapnwebValue(expression);
  }

  const target = await exports[expression[1]];
  if (target === undefined) {
    throw new Error(`unknown Cap'n Web export \`${expression[1]}\``);
  }

  const path = expression[2] || [];
  const callArguments = expression[3];
  if (callArguments !== undefined) {
    const args = callArguments.map(decodeCapnwebValue);
    let receiver = target;
    for (let i = 0; i + 1 < path.length; i++) {
      receiver = await receiver[path[i]];
    }

    const fn = path.length === 0 ? receiver : receiver[path[path.length - 1]];
    if (typeof fn !== "function") {
      throw new Error(`Cap'n Web target path \`${path.join(".")}\` is not callable`);
    }
    return await fn.apply(receiver, args);
  }

  let value = target;
  for (const part of path) {
    value = await value[part];
  }
  return value;
}

async function handleCapnwebBatch(request, api) {
  if (request.method !== "POST") {
    return new Response("This endpoint only accepts POST requests.", { status: 405 });
  }

  const exports = [api];
  const responseLines = [];
  const body = await request.text();
  const lines = body.length === 0 ? [] : body.split("\n");

  for (const line of lines) {
    const message = JSON.parse(line);
    switch (message[0]) {
      case "push": {
        const promise = Promise.resolve().then(() => evaluateCapnwebExpression(message[1], exports));
        promise.catch(() => {});
        exports.push(promise);
        break;
      }
      case "pull": {
        const id = message[1];
        try {
          const value = await exports[id];
          responseLines.push(JSON.stringify(["resolve", id, encodeCapnwebValue(value)]));
        } catch (error) {
          responseLines.push(JSON.stringify(["reject", id, encodeCapnwebError(error)]));
        }
        break;
      }
      case "release":
        delete exports[message[1]];
        break;
      case "abort":
        throw new Error("Cap'n Web request aborted");
      default:
        throw new Error(`unknown Cap'n Web message \`${message[0]}\``);
    }
  }

  return new Response(responseLines.join("\n"));
}

function streamExecutionEvents(id, env) {
  const runtime = runtimeFor(id, env);
  let canceled = false;
  const stream = new ReadableStream({
    start(controller) {
      pumpExecutionEvents(runtime, controller, () => canceled);
    },
    cancel() {
      canceled = true;
    },
  });
  return new Response(stream, {
    headers: {
      "Content-Type": "application/x-ndjson",
      "Cache-Control": "no-store",
    },
  });
}

async function pumpExecutionEvents(runtime, controller, isCanceled) {
  try {
    while (!isCanceled()) {
      const events = await runtime.events(0);
      if (isCanceled()) {
        return;
      }
      for (const event of events) {
        controller.enqueue(TEXT_ENCODER.encode(JSON.stringify(event) + "\n"));
        if (event && event.type === "result") {
          controller.close();
          return;
        }
      }
      if (events.length === 0) {
        await sleep(STREAM_POLL_INTERVAL_MS);
      }
    }
  } catch (error) {
    controller.error(error);
  }
}

export default {
  async fetch(request, env, ctx) {
    if (request.headers.get("Authorization") !== `Bearer ${CONTROL_AUTH_TOKEN}`) {
      await request.body?.cancel();
      return new Response("unauthorized", { status: 401 });
    }
    const url = new URL(request.url);
    const match = url.pathname.match(/^\/executions\/([^/]+)\/events$/);
    if (match && request.method === "GET") {
      return streamExecutionEvents(decodeURIComponent(match[1]), env);
    }
    return await handleCapnwebBatch(request, new CodexControlApi(env, ctx));
  },
};
"#;
