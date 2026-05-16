use std::io::ErrorKind;
use std::io::Read;
use std::io::Write;
use std::net::SocketAddr;
use std::net::TcpStream;
use std::str;
use std::time::Duration;

use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_json::Value as JsonValue;
use serde_json::json;

const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
const READ_TIMEOUT: Duration = Duration::from_secs(30);
const MAX_CONTROL_FRAME_BYTES: usize = 16 * 1024 * 1024;

#[derive(Clone, Copy)]
pub(super) enum ControlMethod {
    Health,
    CreateWorker,
    Execute,
    ToolResponse,
    ToolError,
    TimeoutFired,
}

impl ControlMethod {
    fn as_str(self) -> &'static str {
        match self {
            ControlMethod::Health => "health",
            ControlMethod::CreateWorker => "createWorker",
            ControlMethod::Execute => "execute",
            ControlMethod::ToolResponse => "toolResponse",
            ControlMethod::ToolError => "toolError",
            ControlMethod::TimeoutFired => "timeoutFired",
        }
    }
}

#[derive(serde::Deserialize)]
struct CreateWorkerResponse {
    execution_id: String,
}

#[derive(Serialize)]
struct ExecutionRequest<'a> {
    execution_id: &'a str,
}

#[derive(Clone)]
pub(super) struct WorkerdControlClient {
    address: SocketAddr,
    token: String,
}

#[derive(Clone)]
pub(super) struct WorkerdExecution {
    client: WorkerdControlClient,
    execution_id: String,
}

impl WorkerdControlClient {
    pub(super) fn connect(address: &str, token: String) -> Result<Self, String> {
        let address = address
            .parse()
            .map_err(|err| format!("failed to parse workerd address `{address}`: {err}"))?;
        let client = Self { address, token };
        let _: serde_json::Value = client.call_json(ControlMethod::Health, &())?;
        Ok(client)
    }

    pub(super) fn create_worker<T>(&self, body: &T) -> Result<WorkerdExecution, String>
    where
        T: Serialize,
    {
        let response: CreateWorkerResponse = self.call_json(ControlMethod::CreateWorker, body)?;
        Ok(WorkerdExecution {
            client: self.clone(),
            execution_id: response.execution_id,
        })
    }

    pub(super) fn call_json<T, R>(&self, method: ControlMethod, body: &T) -> Result<R, String>
    where
        T: Serialize,
        R: DeserializeOwned,
    {
        let payload = serde_json::to_string(body)
            .map_err(|err| format!("workerd control request was invalid: {err}"))?;
        let batch = encode_capnweb_call(method.as_str(), &payload)?;
        let response = post_http_batch(self.address, &self.token, &batch)?;
        let payload = decode_capnweb_response(&response)?;
        serde_json::from_str(&payload)
            .map_err(|err| format!("workerd control response JSON was invalid: {err}"))
    }
}

impl WorkerdExecution {
    pub(super) fn execute(&self) -> Result<(), String> {
        let _: JsonValue = self.client.call_json(
            ControlMethod::Execute,
            &ExecutionRequest {
                execution_id: &self.execution_id,
            },
        )?;
        Ok(())
    }

    pub(super) fn tool_response<T>(&self, body: &T) -> Result<(), String>
    where
        T: Serialize,
    {
        let _: JsonValue = self.client.call_json(ControlMethod::ToolResponse, body)?;
        Ok(())
    }

    pub(super) fn tool_error<T>(&self, body: &T) -> Result<(), String>
    where
        T: Serialize,
    {
        let _: JsonValue = self.client.call_json(ControlMethod::ToolError, body)?;
        Ok(())
    }

    pub(super) fn timeout_fired<T>(&self, body: &T) -> Result<(), String>
    where
        T: Serialize,
    {
        let _: JsonValue = self.client.call_json(ControlMethod::TimeoutFired, body)?;
        Ok(())
    }

    pub(super) fn events(&self) -> Result<WorkerdEventStream, String> {
        open_event_stream(self.client.address, &self.client.token, &self.execution_id)
    }
}

fn encode_capnweb_call(method: &str, payload_json: &str) -> Result<String, String> {
    let push = json!(["push", ["pipeline", 0, [method], [payload_json]]]);
    let pull = json!(["pull", 1]);
    Ok(format!(
        "{}\n{}",
        serde_json::to_string(&push)
            .map_err(|err| format!("failed to encode Cap'n Web request: {err}"))?,
        serde_json::to_string(&pull)
            .map_err(|err| format!("failed to encode Cap'n Web request: {err}"))?
    ))
}

pub(super) struct WorkerdEventStream {
    stream: TcpStream,
    mode: BodyMode,
    pending: Vec<u8>,
}

enum BodyMode {
    CloseDelimited,
    ContentLength { remaining: usize },
    Chunked { remaining_in_chunk: usize },
    Finished,
}

impl WorkerdEventStream {
    pub(super) fn next_json<R>(&mut self) -> Result<Option<R>, String>
    where
        R: DeserializeOwned,
    {
        let Some(line) = self.next_line()? else {
            return Ok(None);
        };
        serde_json::from_str(&line)
            .map(Some)
            .map_err(|err| format!("workerd event stream item was invalid: {err}"))
    }

    fn next_line(&mut self) -> Result<Option<String>, String> {
        loop {
            if let Some(index) = self.pending.iter().position(|byte| *byte == b'\n') {
                let mut line = self.pending.drain(..=index).collect::<Vec<_>>();
                if line.last() == Some(&b'\n') {
                    line.pop();
                }
                if line.last() == Some(&b'\r') {
                    line.pop();
                }
                return String::from_utf8(line)
                    .map(Some)
                    .map_err(|err| format!("workerd event stream item was not UTF-8: {err}"));
            }

            let Some(byte) = self.read_body_byte()? else {
                if self.pending.is_empty() {
                    return Ok(None);
                }
                let line = std::mem::take(&mut self.pending);
                return String::from_utf8(line)
                    .map(Some)
                    .map_err(|err| format!("workerd event stream item was not UTF-8: {err}"));
            };
            self.pending.push(byte);
        }
    }

    fn read_body_byte(&mut self) -> Result<Option<u8>, String> {
        match self.mode {
            BodyMode::CloseDelimited => {
                let mut byte = [0_u8; 1];
                match self.stream.read(&mut byte) {
                    Ok(0) => Ok(None),
                    Ok(_) => Ok(Some(byte[0])),
                    Err(err) if err.kind() == ErrorKind::ConnectionReset => Ok(None),
                    Err(err) => Err(format!("failed to read workerd event stream: {err}")),
                }
            }
            BodyMode::ContentLength { ref mut remaining } => {
                if *remaining == 0 {
                    return Ok(None);
                }
                let mut byte = [0_u8; 1];
                self.stream
                    .read_exact(&mut byte)
                    .map_err(|err| format!("failed to read workerd event stream: {err}"))?;
                *remaining -= 1;
                Ok(Some(byte[0]))
            }
            BodyMode::Chunked {
                ref mut remaining_in_chunk,
            } => {
                if *remaining_in_chunk == 0 {
                    let line = read_http_line(&mut self.stream)?;
                    let size_text = line.split_once(';').map_or(line.as_str(), |(size, _)| size);
                    let size = usize::from_str_radix(size_text.trim(), 16).map_err(|err| {
                        format!("workerd event stream chunk size was invalid: {err}")
                    })?;
                    if size == 0 {
                        read_http_trailers(&mut self.stream)?;
                        self.mode = BodyMode::Finished;
                        return Ok(None);
                    }
                    *remaining_in_chunk = size;
                }

                let mut byte = [0_u8; 1];
                self.stream
                    .read_exact(&mut byte)
                    .map_err(|err| format!("failed to read workerd event stream: {err}"))?;
                *remaining_in_chunk -= 1;
                if *remaining_in_chunk == 0 {
                    let mut crlf = [0_u8; 2];
                    self.stream.read_exact(&mut crlf).map_err(|err| {
                        format!("failed to read workerd event stream chunk terminator: {err}")
                    })?;
                    if crlf != *b"\r\n" {
                        return Err("workerd event stream chunk terminator was invalid".to_string());
                    }
                }
                Ok(Some(byte[0]))
            }
            BodyMode::Finished => Ok(None),
        }
    }
}

fn open_event_stream(
    address: SocketAddr,
    token: &str,
    execution_id: &str,
) -> Result<WorkerdEventStream, String> {
    let mut stream = TcpStream::connect_timeout(&address, CONNECT_TIMEOUT)
        .map_err(|err| format!("failed to connect to workerd at {address}: {err}"))?;
    stream
        .set_nodelay(true)
        .map_err(|err| format!("failed to configure workerd event stream: {err}"))?;
    stream
        .set_read_timeout(Some(READ_TIMEOUT))
        .map_err(|err| format!("failed to set workerd event stream read timeout: {err}"))?;
    stream
        .set_write_timeout(Some(CONNECT_TIMEOUT))
        .map_err(|err| format!("failed to set workerd event stream write timeout: {err}"))?;

    let path = format!(
        "/executions/{}/events",
        percent_encode_path_segment(execution_id)
    );
    let request = format!(
        "GET {path} HTTP/1.1\r\n\
         Host: {address}\r\n\
         Authorization: Bearer {token}\r\n\
         Accept: application/x-ndjson\r\n\
         Connection: close\r\n\
         \r\n"
    );
    stream
        .write_all(request.as_bytes())
        .map_err(|err| format!("failed to write workerd event stream request: {err}"))?;

    let (status, headers) = read_http_headers(&mut stream)?;
    if !(200..300).contains(&status) {
        return Err(format!("workerd event stream failed: HTTP {status}"));
    }
    stream
        .set_read_timeout(None)
        .map_err(|err| format!("failed to configure workerd event stream: {err}"))?;

    Ok(WorkerdEventStream {
        stream,
        mode: body_mode_from_headers(&headers)?,
        pending: Vec::new(),
    })
}

fn post_http_batch(address: SocketAddr, token: &str, body: &str) -> Result<String, String> {
    if body.len() > MAX_CONTROL_FRAME_BYTES {
        return Err(format!(
            "workerd control request exceeded {MAX_CONTROL_FRAME_BYTES} bytes"
        ));
    }

    let mut stream = TcpStream::connect_timeout(&address, CONNECT_TIMEOUT)
        .map_err(|err| format!("failed to connect to workerd at {address}: {err}"))?;
    stream
        .set_nodelay(true)
        .map_err(|err| format!("failed to configure workerd connection: {err}"))?;
    stream
        .set_read_timeout(Some(READ_TIMEOUT))
        .map_err(|err| format!("failed to set workerd read timeout: {err}"))?;
    stream
        .set_write_timeout(Some(CONNECT_TIMEOUT))
        .map_err(|err| format!("failed to set workerd write timeout: {err}"))?;

    let request = format!(
        "POST / HTTP/1.1\r\n\
         Host: {address}\r\n\
         Authorization: Bearer {token}\r\n\
         Content-Type: text/plain;charset=UTF-8\r\n\
         Content-Length: {}\r\n\
         Connection: close\r\n\
         \r\n\
         {body}",
        body.len()
    );
    stream
        .write_all(request.as_bytes())
        .map_err(|err| format!("failed to write workerd control request: {err}"))?;

    let response = read_http_response_bytes(&mut stream)?;
    decode_http_response(&response)
}

fn percent_encode_path_segment(value: &str) -> String {
    let mut encoded = String::new();
    for byte in value.bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'.' | b'_' | b'~') {
            encoded.push(char::from(byte));
        } else {
            encoded.push_str(&format!("%{byte:02X}"));
        }
    }
    encoded
}

fn read_http_response_bytes(stream: &mut TcpStream) -> Result<Vec<u8>, String> {
    let mut response = Vec::new();
    let mut buffer = [0_u8; 8192];
    loop {
        match stream.read(&mut buffer) {
            Ok(0) => return Ok(response),
            Ok(count) => {
                response.extend_from_slice(&buffer[..count]);
                if http_response_is_complete(&response) {
                    return Ok(response);
                }
            }
            Err(err) if err.kind() == ErrorKind::ConnectionReset && !response.is_empty() => {
                return Ok(response);
            }
            Err(err) => return Err(format!("failed to read workerd control response: {err}")),
        }
    }
}

fn http_response_is_complete(response: &[u8]) -> bool {
    let Some(header_end) = response.windows(4).position(|window| window == b"\r\n\r\n") else {
        return false;
    };
    let Ok(headers) = str::from_utf8(&response[..header_end]) else {
        return false;
    };
    let body = &response[header_end + 4..];
    let mut content_length = None;
    let mut is_chunked = false;
    for line in headers.split("\r\n").skip(1) {
        if let Some((name, value)) = line.split_once(':') {
            let name = name.trim();
            let value = value.trim();
            if name.eq_ignore_ascii_case("content-length") {
                content_length = value.parse::<usize>().ok();
            } else if name.eq_ignore_ascii_case("transfer-encoding")
                && value
                    .split(',')
                    .any(|encoding| encoding.trim().eq_ignore_ascii_case("chunked"))
            {
                is_chunked = true;
            }
        }
    }
    if is_chunked {
        decode_chunked_body(body).is_ok()
    } else {
        content_length.is_some_and(|len| body.len() >= len)
    }
}

fn decode_http_response(response: &[u8]) -> Result<String, String> {
    let header_end = response
        .windows(4)
        .position(|window| window == b"\r\n\r\n")
        .ok_or_else(|| "workerd control response was not valid HTTP".to_string())?;
    let headers = str::from_utf8(&response[..header_end])
        .map_err(|err| format!("workerd control response headers were invalid: {err}"))?;
    let body = &response[header_end + 4..];
    let mut lines = headers.split("\r\n");
    let status_line = lines
        .next()
        .ok_or_else(|| "workerd control response was missing a status line".to_string())?;
    let status = status_line
        .split_whitespace()
        .nth(1)
        .ok_or_else(|| "workerd control response had an invalid status line".to_string())?;
    let status: u16 = status
        .parse()
        .map_err(|err| format!("workerd control response had an invalid status code: {err}"))?;

    let mut content_length = None;
    let mut is_chunked = false;
    for line in lines {
        if let Some((name, value)) = line.split_once(':') {
            let name = name.trim();
            let value = value.trim();
            if name.eq_ignore_ascii_case("content-length") {
                content_length = Some(value.parse::<usize>().map_err(|err| {
                    format!("workerd control response had an invalid content-length: {err}")
                })?);
            } else if name.eq_ignore_ascii_case("transfer-encoding")
                && value
                    .split(',')
                    .any(|encoding| encoding.trim().eq_ignore_ascii_case("chunked"))
            {
                is_chunked = true;
            }
        }
    }

    let body = if is_chunked {
        decode_chunked_body(body)?
    } else if let Some(len) = content_length {
        if body.len() < len {
            return Err("workerd control response body was truncated".to_string());
        }
        body[..len].to_vec()
    } else {
        body.to_vec()
    };

    let body = String::from_utf8(body)
        .map_err(|err| format!("workerd control response body was invalid UTF-8: {err}"))?;
    if !(200..300).contains(&status) {
        return Err(format!(
            "workerd control request failed: HTTP {status}: {body}"
        ));
    }
    Ok(body)
}

fn decode_chunked_body(body: &[u8]) -> Result<Vec<u8>, String> {
    let mut cursor = 0;
    let mut decoded = Vec::new();
    loop {
        let line_end = find_crlf(&body[cursor..])
            .map(|offset| cursor + offset)
            .ok_or_else(|| "workerd control response chunk was truncated".to_string())?;
        let size_text = str::from_utf8(&body[cursor..line_end])
            .map_err(|err| format!("workerd control response chunk size was invalid: {err}"))?;
        let size_text = size_text
            .split_once(';')
            .map_or(size_text, |(size, _)| size);
        let size = usize::from_str_radix(size_text.trim(), 16)
            .map_err(|err| format!("workerd control response chunk size was invalid: {err}"))?;
        cursor = line_end + 2;
        if size == 0 {
            break;
        }
        let chunk_end = cursor + size;
        if body.len() < chunk_end + 2 || &body[chunk_end..chunk_end + 2] != b"\r\n" {
            return Err("workerd control response chunk body was truncated".to_string());
        }
        decoded.extend_from_slice(&body[cursor..chunk_end]);
        cursor = chunk_end + 2;
    }
    Ok(decoded)
}

fn find_crlf(bytes: &[u8]) -> Option<usize> {
    bytes.windows(2).position(|window| window == b"\r\n")
}

fn read_http_headers(stream: &mut TcpStream) -> Result<(u16, Vec<(String, String)>), String> {
    let status_line = read_http_line(stream)?;
    let status = status_line
        .split_whitespace()
        .nth(1)
        .ok_or_else(|| "workerd HTTP response had an invalid status line".to_string())?;
    let status: u16 = status
        .parse()
        .map_err(|err| format!("workerd HTTP response had an invalid status code: {err}"))?;

    let mut headers = Vec::new();
    loop {
        let line = read_http_line(stream)?;
        if line.is_empty() {
            break;
        }
        if let Some((name, value)) = line.split_once(':') {
            headers.push((name.trim().to_string(), value.trim().to_string()));
        }
    }
    Ok((status, headers))
}

fn body_mode_from_headers(headers: &[(String, String)]) -> Result<BodyMode, String> {
    let mut content_length = None;
    let mut is_chunked = false;
    for (name, value) in headers {
        if name.eq_ignore_ascii_case("content-length") {
            content_length = Some(
                value
                    .parse::<usize>()
                    .map_err(|err| format!("workerd HTTP content-length was invalid: {err}"))?,
            );
        } else if name.eq_ignore_ascii_case("transfer-encoding")
            && value
                .split(',')
                .any(|encoding| encoding.trim().eq_ignore_ascii_case("chunked"))
        {
            is_chunked = true;
        }
    }

    if is_chunked {
        Ok(BodyMode::Chunked {
            remaining_in_chunk: 0,
        })
    } else if let Some(remaining) = content_length {
        Ok(BodyMode::ContentLength { remaining })
    } else {
        Ok(BodyMode::CloseDelimited)
    }
}

fn read_http_line(stream: &mut TcpStream) -> Result<String, String> {
    let mut line = Vec::new();
    let mut byte = [0_u8; 1];
    loop {
        stream
            .read_exact(&mut byte)
            .map_err(|err| format!("failed to read workerd HTTP response: {err}"))?;
        line.push(byte[0]);
        if line.ends_with(b"\n") {
            break;
        }
        if line.len() > 16 * 1024 {
            return Err("workerd HTTP response line was too long".to_string());
        }
    }
    if line.ends_with(b"\n") {
        line.pop();
    }
    if line.ends_with(b"\r") {
        line.pop();
    }
    String::from_utf8(line)
        .map_err(|err| format!("workerd HTTP response line was invalid UTF-8: {err}"))
}

fn read_http_trailers(stream: &mut TcpStream) -> Result<(), String> {
    loop {
        if read_http_line(stream)?.is_empty() {
            return Ok(());
        }
    }
}

fn decode_capnweb_response(response: &str) -> Result<String, String> {
    for line in response.lines() {
        let message: JsonValue = serde_json::from_str(line)
            .map_err(|err| format!("workerd Cap'n Web response was invalid: {err}"))?;
        let Some(items) = message.as_array() else {
            return Err("workerd Cap'n Web response was not an array".to_string());
        };
        let kind = items.first().and_then(JsonValue::as_str);
        let id = items.get(1).and_then(JsonValue::as_u64);
        let value = items.get(2);
        match (kind, id, value) {
            (Some("resolve"), Some(1), Some(value)) => {
                return value.as_str().map(str::to_string).ok_or_else(|| {
                    "workerd Cap'n Web response did not resolve to a JSON string".to_string()
                });
            }
            (Some("reject"), Some(1), Some(value)) => return Err(decode_capnweb_error(value)),
            (Some("resolve" | "reject"), Some(_), Some(_)) => {}
            _ => return Err("workerd Cap'n Web response had an unexpected shape".to_string()),
        }
    }
    Err("workerd Cap'n Web response did not resolve the control call".to_string())
}

fn decode_capnweb_error(value: &JsonValue) -> String {
    let Some(items) = value.as_array() else {
        return value.to_string();
    };
    if items.first().and_then(JsonValue::as_str) != Some("error") {
        return value.to_string();
    }
    let name = items.get(1).and_then(JsonValue::as_str).unwrap_or("Error");
    let message = items.get(2).and_then(JsonValue::as_str).unwrap_or_default();
    let stack = items.get(3).and_then(JsonValue::as_str);
    if let Some(stack) = stack.filter(|stack| !stack.is_empty()) {
        stack.to_string()
    } else if message.is_empty() {
        name.to_string()
    } else {
        format!("{name}: {message}")
    }
}
