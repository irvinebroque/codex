use std::collections::HashMap;
use std::fmt::Write as _;
use std::process::Child;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::mpsc as std_mpsc;
use std::thread;
use std::time::Duration;

use codex_protocol::ToolName;
use rand::RngCore;
use reqwest::blocking::Client;
use serde::Deserialize;
use serde::Serialize;
use serde_json::Value as JsonValue;
use tempfile::TempDir;
use tokio::sync::mpsc;

use super::ExecuteRequest;
use super::PendingRuntimeMode;
use super::RuntimeCommand;
use super::RuntimeControlCommand;
use super::RuntimeEvent;
use crate::description::CodeModeToolKind;
use crate::description::EnabledToolMetadata;
use crate::description::enabled_tool_metadata;
use crate::response::FunctionCallOutputContentItem;

mod process;
mod source;

use process::WorkerdCommand;
use process::resolve_workerd_command;
use process::spawn_and_wait_workerd;
use process::stop_child;
use source::write_runtime_files;

const AUTH_HEADER: &str = "x-codex-workerd-token";
const EVENT_POLL_TIMEOUT_MS: u64 = 25;
const COMMAND_POLL_TIMEOUT_MS: u64 = 25;

#[derive(Clone)]
pub(crate) struct RuntimeTerminator {
    child: Arc<Mutex<Option<Child>>>,
}

impl std::fmt::Debug for RuntimeTerminator {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RuntimeTerminator").finish_non_exhaustive()
    }
}

impl RuntimeTerminator {
    pub(crate) fn terminate_execution(&self) -> bool {
        let Ok(mut child) = self.child.lock() else {
            return false;
        };
        let Some(child) = child.as_mut() else {
            return false;
        };
        child.kill().is_ok()
    }
}

#[derive(Serialize)]
struct StartRequest {
    execution_id: String,
    enabled_tools: Vec<EnabledToolMetadata>,
    stored_values: HashMap<String, JsonValue>,
    tool_call_id: String,
    source: String,
}

#[derive(Serialize)]
struct EventRequest {
    execution_id: String,
    timeout_ms: u64,
}

#[derive(Serialize)]
struct ToolResponseRequest {
    execution_id: String,
    id: String,
    result: JsonValue,
}

#[derive(Serialize)]
struct ToolErrorRequest {
    execution_id: String,
    id: String,
    error_text: String,
}

#[derive(Serialize)]
struct TimeoutFiredRequest {
    execution_id: String,
    id: u64,
}

#[derive(Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum WorkerEvent {
    ContentItem {
        item: FunctionCallOutputContentItem,
    },
    YieldRequested,
    ToolCall {
        id: String,
        name: ToolName,
        kind: CodeModeToolKind,
        #[serde(default)]
        input: Option<JsonValue>,
    },
    Notify {
        call_id: String,
        text: String,
    },
    SetTimeout {
        id: u64,
        delay_ms: u64,
    },
    Result {
        stored_values: HashMap<String, JsonValue>,
        error_text: Option<String>,
    },
}

pub(crate) fn spawn_runtime(
    request: ExecuteRequest,
    event_tx: mpsc::UnboundedSender<RuntimeEvent>,
    pending_mode: PendingRuntimeMode,
) -> Result<
    (
        std_mpsc::Sender<RuntimeCommand>,
        std_mpsc::Sender<RuntimeControlCommand>,
        RuntimeTerminator,
    ),
    String,
> {
    let workerd = resolve_workerd_command()?;
    let (command_tx, command_rx) = std_mpsc::channel();
    let (control_tx, control_rx) = std_mpsc::channel();
    let runtime_command_tx = command_tx.clone();
    let child = Arc::new(Mutex::new(None));
    let terminator = RuntimeTerminator {
        child: Arc::clone(&child),
    };
    let context = RuntimeContext {
        event_tx,
        command_rx,
        control_rx,
        runtime_command_tx,
        pending_mode,
        child_slot: child,
    };

    thread::spawn(move || {
        run_runtime(workerd, request, context);
    });

    Ok((command_tx, control_tx, terminator))
}

struct RuntimeContext {
    event_tx: mpsc::UnboundedSender<RuntimeEvent>,
    command_rx: std_mpsc::Receiver<RuntimeCommand>,
    control_rx: std_mpsc::Receiver<RuntimeControlCommand>,
    runtime_command_tx: std_mpsc::Sender<RuntimeCommand>,
    pending_mode: PendingRuntimeMode,
    child_slot: Arc<Mutex<Option<Child>>>,
}

fn run_runtime(workerd: WorkerdCommand, request: ExecuteRequest, context: RuntimeContext) {
    let result = run_runtime_inner(workerd, request, &context);
    if let Err(error_text) = result {
        send_result(&context.event_tx, HashMap::new(), Some(error_text));
    }
    stop_child(&context.child_slot);
}

fn run_runtime_inner(
    workerd: WorkerdCommand,
    request: ExecuteRequest,
    context: &RuntimeContext,
) -> Result<(), String> {
    let temp_dir =
        TempDir::new().map_err(|err| format!("failed to create workerd temp dir: {err}"))?;
    let token = auth_token();
    write_runtime_files(temp_dir.path(), &token)?;

    let client = Client::new();
    let base_url = spawn_and_wait_workerd(
        &workerd,
        temp_dir.path(),
        &client,
        Arc::clone(&context.child_slot),
    )?;
    let _ = context.event_tx.send(RuntimeEvent::Started);

    let enabled_tools = request
        .enabled_tools
        .iter()
        .map(enabled_tool_metadata)
        .collect::<Vec<_>>();
    let events = post_json(
        &client,
        &base_url,
        &token,
        "start",
        &StartRequest {
            execution_id: request.cell_id.clone(),
            enabled_tools,
            stored_values: request.stored_values,
            tool_call_id: request.tool_call_id,
            source: request.source,
        },
    )?;
    if emit_worker_events(events, &context.event_tx, &context.runtime_command_tx) {
        return Ok(());
    }

    let mut pending_announced = false;
    loop {
        while let Ok(command) = context.command_rx.try_recv() {
            if handle_runtime_command(
                &client,
                &base_url,
                &token,
                &request.cell_id,
                command,
                &context.event_tx,
                &context.runtime_command_tx,
            )? {
                return Ok(());
            }
            pending_announced = false;
        }

        let events = post_json(
            &client,
            &base_url,
            &token,
            "events",
            &EventRequest {
                execution_id: request.cell_id.clone(),
                timeout_ms: EVENT_POLL_TIMEOUT_MS,
            },
        )?;
        if !events.is_empty() {
            pending_announced = false;
        }
        if emit_worker_events(events, &context.event_tx, &context.runtime_command_tx) {
            return Ok(());
        }

        if !pending_announced {
            let _ = context.event_tx.send(RuntimeEvent::Pending);
            pending_announced = true;
        }

        match context.pending_mode {
            PendingRuntimeMode::Continue => {
                match context
                    .command_rx
                    .recv_timeout(Duration::from_millis(COMMAND_POLL_TIMEOUT_MS))
                {
                    Ok(command) => {
                        if handle_runtime_command(
                            &client,
                            &base_url,
                            &token,
                            &request.cell_id,
                            command,
                            &context.event_tx,
                            &context.runtime_command_tx,
                        )? {
                            return Ok(());
                        }
                        pending_announced = false;
                    }
                    Err(std_mpsc::RecvTimeoutError::Timeout) => {}
                    Err(std_mpsc::RecvTimeoutError::Disconnected) => return Ok(()),
                }
            }
            PendingRuntimeMode::PauseUntilResumed => match context.control_rx.recv().ok() {
                Some(RuntimeControlCommand::Resume) => {
                    pending_announced = false;
                }
                Some(RuntimeControlCommand::Terminate) => return Ok(()),
                None => return Ok(()),
            },
        }
    }
}

fn handle_runtime_command(
    client: &Client,
    base_url: &str,
    token: &str,
    execution_id: &str,
    command: RuntimeCommand,
    event_tx: &mpsc::UnboundedSender<RuntimeEvent>,
    runtime_command_tx: &std_mpsc::Sender<RuntimeCommand>,
) -> Result<bool, String> {
    let events = match command {
        RuntimeCommand::Terminate => return Ok(true),
        RuntimeCommand::ToolResponse { id, result } => post_json(
            client,
            base_url,
            token,
            "tool-response",
            &ToolResponseRequest {
                execution_id: execution_id.to_string(),
                id,
                result,
            },
        )?,
        RuntimeCommand::ToolError { id, error_text } => post_json(
            client,
            base_url,
            token,
            "tool-error",
            &ToolErrorRequest {
                execution_id: execution_id.to_string(),
                id,
                error_text,
            },
        )?,
        RuntimeCommand::TimeoutFired { id } => post_json(
            client,
            base_url,
            token,
            "timeout-fired",
            &TimeoutFiredRequest {
                execution_id: execution_id.to_string(),
                id,
            },
        )?,
    };

    Ok(emit_worker_events(events, event_tx, runtime_command_tx))
}

fn emit_worker_events(
    events: Vec<WorkerEvent>,
    event_tx: &mpsc::UnboundedSender<RuntimeEvent>,
    runtime_command_tx: &std_mpsc::Sender<RuntimeCommand>,
) -> bool {
    for event in events {
        match event {
            WorkerEvent::ContentItem { item } => {
                let _ = event_tx.send(RuntimeEvent::ContentItem(item));
            }
            WorkerEvent::YieldRequested => {
                let _ = event_tx.send(RuntimeEvent::YieldRequested);
            }
            WorkerEvent::ToolCall {
                id,
                name,
                kind,
                input,
            } => {
                let _ = event_tx.send(RuntimeEvent::ToolCall {
                    id,
                    name,
                    kind,
                    input,
                });
            }
            WorkerEvent::Notify { call_id, text } => {
                let _ = event_tx.send(RuntimeEvent::Notify { call_id, text });
            }
            WorkerEvent::SetTimeout { id, delay_ms } => {
                let runtime_command_tx = runtime_command_tx.clone();
                thread::spawn(move || {
                    thread::sleep(Duration::from_millis(delay_ms));
                    let _ = runtime_command_tx.send(RuntimeCommand::TimeoutFired { id });
                });
            }
            WorkerEvent::Result {
                stored_values,
                error_text,
            } => {
                send_result(event_tx, stored_values, error_text);
                return true;
            }
        }
    }
    false
}

fn send_result(
    event_tx: &mpsc::UnboundedSender<RuntimeEvent>,
    stored_values: HashMap<String, JsonValue>,
    error_text: Option<String>,
) {
    let _ = event_tx.send(RuntimeEvent::Result {
        stored_values,
        error_text,
    });
}

fn auth_token() -> String {
    let mut bytes = [0_u8; 32];
    rand::rng().fill_bytes(&mut bytes);
    let mut token = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        let _ = write!(token, "{byte:02x}");
    }
    token
}

fn post_json<T: Serialize>(
    client: &Client,
    base_url: &str,
    token: &str,
    path: &str,
    body: &T,
) -> Result<Vec<WorkerEvent>, String> {
    let url = format!("{base_url}/{path}");
    let response = client
        .post(url)
        .header(AUTH_HEADER, token)
        .json(body)
        .send()
        .map_err(|err| format!("workerd control request `{path}` failed: {err}"))?;
    let status = response.status();
    if !status.is_success() {
        let text = response.text().unwrap_or_else(|err| err.to_string());
        return Err(format!(
            "workerd control request `{path}` returned {status}: {text}"
        ));
    }
    response
        .json::<Vec<WorkerEvent>>()
        .map_err(|err| format!("workerd control response `{path}` was invalid: {err}"))
}
