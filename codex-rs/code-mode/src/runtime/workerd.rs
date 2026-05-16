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

mod control;
mod process;
mod source;

use control::WorkerdControlClient;
use control::WorkerdExecution;
use process::WorkerdCommand;
use process::resolve_workerd_command;
use process::spawn_and_wait_workerd;
use process::stop_child;
use source::write_runtime_files;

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
struct CreateWorkerRequest {
    execution_id: String,
    enabled_tools: Vec<EnabledToolMetadata>,
    source: String,
    tool_call_id: String,
    stored_values: HashMap<String, JsonValue>,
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
    Pending,
    ContentItem {
        item: FunctionCallOutputContentItem,
    },
    Log {
        level: String,
        message: String,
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

    let address =
        spawn_and_wait_workerd(&workerd, temp_dir.path(), Arc::clone(&context.child_slot))?;
    let client = WorkerdControlClient::connect(&address, token)?;
    let execution_id = request.cell_id.clone();
    let enabled_tools = request
        .enabled_tools
        .iter()
        .map(enabled_tool_metadata)
        .collect::<Vec<_>>();

    let execution = client.create_worker(&CreateWorkerRequest {
        execution_id: execution_id.clone(),
        enabled_tools,
        source: request.source,
        tool_call_id: request.tool_call_id,
        stored_values: request.stored_values,
    })?;
    execution.execute()?;
    let worker_event_rx = spawn_event_stream_reader(execution.clone())?;
    let _ = context.event_tx.send(RuntimeEvent::Started);

    loop {
        while let Ok(command) = context.command_rx.try_recv() {
            if handle_runtime_command(&execution, &execution_id, command)? {
                return Ok(());
            }
        }

        match worker_event_rx.recv_timeout(Duration::from_millis(COMMAND_POLL_TIMEOUT_MS)) {
            Ok(Ok(event)) => {
                let pending = matches!(event, WorkerEvent::Pending);
                if emit_worker_event(event, &context.event_tx, &context.runtime_command_tx) {
                    return Ok(());
                }
                if pending && context.pending_mode == PendingRuntimeMode::PauseUntilResumed {
                    match context.control_rx.recv().ok() {
                        Some(RuntimeControlCommand::Resume) => {}
                        Some(RuntimeControlCommand::Terminate) | None => return Ok(()),
                    }
                }
            }
            Ok(Err(error)) => return Err(error),
            Err(std_mpsc::RecvTimeoutError::Timeout) => {}
            Err(std_mpsc::RecvTimeoutError::Disconnected) => {
                return Err("workerd event stream ended unexpectedly".to_string());
            }
        }
    }
}

fn spawn_event_stream_reader(
    execution: WorkerdExecution,
) -> Result<std_mpsc::Receiver<Result<WorkerEvent, String>>, String> {
    let mut stream = execution.events()?;
    let (event_tx, event_rx) = std_mpsc::channel();
    thread::spawn(move || {
        loop {
            match stream.next_json::<WorkerEvent>() {
                Ok(Some(event)) => {
                    if event_tx.send(Ok(event)).is_err() {
                        break;
                    }
                }
                Ok(None) => break,
                Err(error) => {
                    let _ = event_tx.send(Err(error));
                    break;
                }
            }
        }
    });
    Ok(event_rx)
}

fn handle_runtime_command(
    execution: &WorkerdExecution,
    execution_id: &str,
    command: RuntimeCommand,
) -> Result<bool, String> {
    match command {
        RuntimeCommand::Terminate => return Ok(true),
        RuntimeCommand::ToolResponse { id, result } => {
            execution.tool_response(&ToolResponseRequest {
                execution_id: execution_id.to_string(),
                id,
                result,
            })?
        }
        RuntimeCommand::ToolError { id, error_text } => {
            execution.tool_error(&ToolErrorRequest {
                execution_id: execution_id.to_string(),
                id,
                error_text,
            })?
        }
        RuntimeCommand::TimeoutFired { id } => execution.timeout_fired(&TimeoutFiredRequest {
            execution_id: execution_id.to_string(),
            id,
        })?,
    }

    Ok(false)
}

fn emit_worker_event(
    event: WorkerEvent,
    event_tx: &mpsc::UnboundedSender<RuntimeEvent>,
    runtime_command_tx: &std_mpsc::Sender<RuntimeCommand>,
) -> bool {
    match event {
        WorkerEvent::Pending => {
            let _ = event_tx.send(RuntimeEvent::Pending);
        }
        WorkerEvent::ContentItem { item } => {
            let _ = event_tx.send(RuntimeEvent::ContentItem(item));
        }
        WorkerEvent::Log { level, message } => {
            tracing::debug!(level, message, "workerd runtime log");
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
