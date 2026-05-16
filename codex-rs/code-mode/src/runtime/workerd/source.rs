use std::fs;
use std::path::Path;

mod dynamic_worker;

const WORKERD_COMPATIBILITY_DATE: &str = "2026-05-07";
const DYNAMIC_WORKER_MODULE: &str = "codex-runtime.js";
const DYNAMIC_WORKER_TEMPLATE_MODULE: &str = "codex-runtime-template.js";

pub(super) fn write_runtime_files(temp_dir: &Path, token: &str) -> Result<(), String> {
    fs::write(temp_dir.join("config.capnp"), config_source())
        .map_err(|err| format!("failed to write workerd config: {err}"))?;
    fs::write(temp_dir.join("worker.js"), worker_source(token)?)
        .map_err(|err| format!("failed to write workerd control worker: {err}"))?;
    fs::write(
        temp_dir.join(DYNAMIC_WORKER_TEMPLATE_MODULE),
        dynamic_worker::SOURCE,
    )
    .map_err(|err| format!("failed to write workerd Dynamic Worker template: {err}"))
}

fn worker_source(token: &str) -> Result<String, String> {
    let token = serde_json::to_string(token)
        .map_err(|err| format!("failed to encode workerd auth token: {err}"))?;
    Ok(WORKER_SOURCE
        .replace("__CODEX_AUTH_TOKEN__", &token)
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
  sockets = [ (name = "http", address = "127.0.0.1:0", http = (), service = "main") ],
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
  ],
);
"#
    )
}

const WORKER_SOURCE: &str = r#"
import dynamicWorkerTemplate from "__DYNAMIC_WORKER_TEMPLATE_MODULE__";

const NativeResponse = globalThis.Response;
const NativeURL = globalThis.URL;
const AUTH_HEADER = "x-codex-workerd-token";
const CODEX_AUTH_TOKEN = __CODEX_AUTH_TOKEN__;
const DYNAMIC_WORKER_MODULE = "__DYNAMIC_WORKER_MODULE__";
const USER_SOURCE_PLACEHOLDER = "__USER_SOURCE_PLACEHOLDER__";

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

function errorToText(error) {
  if (error && typeof error.stack === "string") {
    return error.stack;
  }
  return String(error);
}

function authorize(request) {
  return request.headers.get(AUTH_HEADER) === CODEX_AUTH_TOKEN;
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

async function startExecution(config, env, ctx) {
  const id = executionId(config.execution_id);
  if (state.executions.has(id)) {
    throw new Error(`execution \`${id}\` already started`);
  }

  state.executions.set(id, { source: String(config.source || "") });
  const runtime = runtimeFor(id, env);
  const startPromise = runtime.start(runtimeConfig(config));
  ctx.waitUntil(startPromise.catch(() => {}));
  return await runtime.events(0);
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
        return NativeResponse.json(await startExecution(config, env, ctx));
      }
      if (url.pathname === "/events") {
        const body = await request.json();
        const runtime = runtimeFor(body.execution_id, env);
        return NativeResponse.json(await runtime.events(body.timeout_ms || 0));
      }
      if (url.pathname === "/tool-response") {
        const body = await request.json();
        const runtime = runtimeFor(body.execution_id, env);
        return NativeResponse.json(await runtime.toolResponse(body.id, body.result));
      }
      if (url.pathname === "/tool-error") {
        const body = await request.json();
        const runtime = runtimeFor(body.execution_id, env);
        return NativeResponse.json(await runtime.toolError(body.id, body.error_text));
      }
      if (url.pathname === "/timeout-fired") {
        const body = await request.json();
        const runtime = runtimeFor(body.execution_id, env);
        return NativeResponse.json(await runtime.timeoutFired(body.id));
      }
      return new NativeResponse("not found", { status: 404 });
    } catch (error) {
      return new NativeResponse(errorToText(error), { status: 500 });
    }
  },
};
"#;
