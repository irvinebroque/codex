use std::env;
use std::ffi::OsString;
use std::net::TcpListener;
use std::path::Path;
use std::path::PathBuf;
use std::process::Child;
use std::process::Command;
use std::process::Stdio;
use std::sync::Arc;
use std::sync::Mutex;
use std::thread;
use std::time::Duration;
use std::time::Instant;

use reqwest::blocking::Client;

const WORKERD_ENV_VAR: &str = "CODEX_WORKERD_PATH";
const LEGACY_WORKERD_ENV_VAR: &str = "CODEX_WORKERD";
const WORKERD_NPM_VERSION: &str = "1.20260507.1";
const STARTUP_TIMEOUT: Duration = Duration::from_secs(15);
const STARTUP_ATTEMPTS: usize = 3;

#[derive(Clone, Debug)]
pub(super) struct WorkerdCommand {
    pub(super) program: PathBuf,
    pub(super) prefix_args: Vec<OsString>,
}

fn wait_for_workerd(client: &Client, base_url: &str) -> Result<(), String> {
    let deadline = Instant::now() + STARTUP_TIMEOUT;
    while Instant::now() < deadline {
        match client.get(format!("{base_url}/health")).send() {
            Ok(response) if response.status().is_success() => return Ok(()),
            Ok(_) | Err(_) => thread::sleep(Duration::from_millis(25)),
        }
    }
    Err("timed out waiting for workerd to start".to_string())
}

fn spawn_workerd(workerd: &WorkerdCommand, temp_dir: &Path, port: u16) -> Result<Child, String> {
    let mut command = Command::new(&workerd.program);
    command
        .args(&workerd.prefix_args)
        .arg("serve")
        .arg("--experimental")
        .arg(temp_dir.join("config.capnp"))
        .arg("--socket-addr")
        .arg(format!("http=127.0.0.1:{port}"))
        .current_dir(temp_dir)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null());
    command
        .spawn()
        .map_err(|err| format!("failed to spawn workerd: {err}"))
}

pub(super) fn spawn_and_wait_workerd(
    workerd: &WorkerdCommand,
    temp_dir: &Path,
    client: &Client,
    child_slot: Arc<Mutex<Option<Child>>>,
) -> Result<String, String> {
    let mut last_error = None;
    for _ in 0..STARTUP_ATTEMPTS {
        let port = allocate_local_port()?;
        let child = spawn_workerd(workerd, temp_dir, port)?;
        {
            let mut slot = child_slot
                .lock()
                .map_err(|_| "failed to store workerd process handle".to_string())?;
            *slot = Some(child);
        }

        let base_url = format!("http://127.0.0.1:{port}");
        match wait_for_workerd(client, &base_url) {
            Ok(()) => return Ok(base_url),
            Err(error) => {
                last_error = Some(error);
                stop_child(&child_slot);
            }
        }
    }

    Err(last_error.unwrap_or_else(|| "failed to start workerd".to_string()))
}

pub(super) fn stop_child(child_slot: &Arc<Mutex<Option<Child>>>) {
    let Ok(mut child) = child_slot.lock() else {
        return;
    };
    let Some(mut child) = child.take() else {
        return;
    };
    match child.try_wait() {
        Ok(Some(_)) => {}
        Ok(None) | Err(_) => {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

fn allocate_local_port() -> Result<u16, String> {
    let listener = TcpListener::bind(("127.0.0.1", 0))
        .map_err(|err| format!("failed to allocate workerd port: {err}"))?;
    listener
        .local_addr()
        .map(|addr| addr.port())
        .map_err(|err| format!("failed to read workerd port: {err}"))
}

pub(super) fn resolve_workerd_command() -> Result<WorkerdCommand, String> {
    for var in [WORKERD_ENV_VAR, LEGACY_WORKERD_ENV_VAR] {
        if let Some(path) = env::var_os(var).filter(|value| !value.is_empty()) {
            return Ok(WorkerdCommand {
                program: PathBuf::from(path),
                prefix_args: Vec::new(),
            });
        }
    }

    if let Some(path) = packaged_workerd_path() {
        return Ok(WorkerdCommand {
            program: path,
            prefix_args: Vec::new(),
        });
    }

    if let Some(path) = find_on_path(workerd_binary_name()) {
        return Ok(WorkerdCommand {
            program: path,
            prefix_args: Vec::new(),
        });
    }

    #[cfg(debug_assertions)]
    if let Some(npx) = find_on_path(if cfg!(windows) { "npx.cmd" } else { "npx" }) {
        return Ok(WorkerdCommand {
            program: npx,
            prefix_args: vec![
                "--yes".into(),
                format!("workerd@{WORKERD_NPM_VERSION}").into(),
            ],
        });
    }

    Err(format!(
        "workerd binary not found. Install workerd or set {WORKERD_ENV_VAR} to its path."
    ))
}

fn packaged_workerd_path() -> Option<PathBuf> {
    let current_exe = env::current_exe().ok()?;
    let exe_dir = current_exe.parent()?;
    let binary_name = workerd_binary_name();
    let mut candidates = vec![exe_dir.join(binary_name)];
    if let Some(package_target_dir) = exe_dir.parent() {
        candidates.push(package_target_dir.join("path").join(binary_name));
        candidates.push(package_target_dir.join("codex-resources").join(binary_name));
    }
    candidates.into_iter().find(|path| path.is_file())
}

fn workerd_binary_name() -> &'static str {
    if cfg!(windows) {
        "workerd.exe"
    } else {
        "workerd"
    }
}

fn find_on_path(binary_name: &str) -> Option<PathBuf> {
    let paths = env::var_os("PATH")?;
    env::split_paths(&paths)
        .map(|path| path.join(binary_name))
        .find(|path| path.is_file())
}
