use std::env;
use std::ffi::OsString;
use std::io::ErrorKind;
use std::io::Read;
use std::io::Write;
use std::net::TcpListener;
use std::net::TcpStream;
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

const WORKERD_ENV_VAR: &str = "CODEX_WORKERD_PATH";
const LEGACY_WORKERD_ENV_VAR: &str = "CODEX_WORKERD";
const WORKERD_NPM_VERSION: &str = "1.20260507.1";
const STARTUP_TIMEOUT: Duration = Duration::from_secs(15);
const STARTUP_ATTEMPTS: usize = 3;
const CONNECT_ATTEMPT_TIMEOUT: Duration = Duration::from_millis(250);

#[derive(Clone, Debug)]
pub(super) struct WorkerdCommand {
    pub(super) program: PathBuf,
    pub(super) prefix_args: Vec<OsString>,
}

fn wait_for_workerd(address: &str) -> Result<(), String> {
    let deadline = Instant::now() + STARTUP_TIMEOUT;
    while Instant::now() < deadline {
        match try_connect(address) {
            Ok(()) => return Ok(()),
            Err(_) => thread::sleep(Duration::from_millis(25)),
        }
    }
    Err("timed out waiting for workerd to start".to_string())
}

fn try_connect(address: &str) -> Result<(), String> {
    let mut stream = TcpStream::connect_timeout(
        &address
            .parse()
            .map_err(|err| format!("failed to parse workerd address `{address}`: {err}"))?,
        CONNECT_ATTEMPT_TIMEOUT,
    )
    .map_err(|err| format!("failed to connect to workerd: {err}"))?;
    stream
        .set_read_timeout(Some(CONNECT_ATTEMPT_TIMEOUT))
        .map_err(|err| format!("failed to set workerd readiness read timeout: {err}"))?;
    stream
        .set_write_timeout(Some(CONNECT_ATTEMPT_TIMEOUT))
        .map_err(|err| format!("failed to set workerd readiness write timeout: {err}"))?;
    let request = format!("GET / HTTP/1.1\r\nHost: {address}\r\nConnection: close\r\n\r\n");
    stream
        .write_all(request.as_bytes())
        .map_err(|err| format!("failed to write workerd readiness request: {err}"))?;
    let mut response = [0_u8; 1];
    match stream.read(&mut response) {
        Ok(_) => Ok(()),
        Err(err) if err.kind() == ErrorKind::ConnectionReset => Ok(()),
        Err(err) => Err(format!("failed to read workerd readiness response: {err}")),
    }
}

fn spawn_workerd(workerd: &WorkerdCommand, temp_dir: &Path, port: u16) -> Result<Child, String> {
    let mut command = Command::new(&workerd.program);
    command
        .args(&workerd.prefix_args)
        .arg("serve")
        .arg("--experimental")
        .arg(temp_dir.join("config.capnp"))
        .arg("--socket-addr")
        .arg(format!("control=127.0.0.1:{port}"))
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

        let address = format!("127.0.0.1:{port}");
        match wait_for_workerd(&address) {
            Ok(()) => return Ok(address),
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
    packaged_workerd_candidates_for_exe(&current_exe)
        .into_iter()
        .find(|path| path.is_file())
}

fn packaged_workerd_candidates_for_exe(current_exe: &Path) -> Vec<PathBuf> {
    let Some(exe_dir) = current_exe.parent() else {
        return Vec::new();
    };
    let binary_name = workerd_binary_name();
    let mut candidates = vec![
        exe_dir.join("codex-resources").join(binary_name),
        exe_dir.join(binary_name),
    ];
    if let Some(package_target_dir) = exe_dir.parent() {
        candidates.push(package_target_dir.join("path").join(binary_name));
        candidates.push(package_target_dir.join("codex-resources").join(binary_name));
    }
    candidates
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

#[cfg(test)]
mod tests {
    use std::path::Path;

    use pretty_assertions::assert_eq;

    use super::packaged_workerd_candidates_for_exe;
    use super::workerd_binary_name;

    #[test]
    fn finds_standalone_bundled_workerd_next_to_exe_resources() {
        let exe = Path::new("/tmp/codex-release/codex");
        let candidates = packaged_workerd_candidates_for_exe(exe);

        assert_eq!(
            candidates.first().expect("candidate"),
            &Path::new("/tmp/codex-release")
                .join("codex-resources")
                .join(workerd_binary_name())
        );
    }

    #[test]
    fn finds_npm_bundled_workerd_next_to_target_vendor_dir() {
        let exe = Path::new("/tmp/package/vendor/aarch64-apple-darwin/codex/codex");
        let candidates = packaged_workerd_candidates_for_exe(exe);

        assert!(
            candidates.contains(
                &Path::new("/tmp/package/vendor/aarch64-apple-darwin")
                    .join("codex-resources")
                    .join(workerd_binary_name())
            )
        );
    }
}
