use std::io::{BufRead, Write};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde_json::{Value, json};

#[derive(Clone)]
struct MockArgs {
    delay_ms: u64,
    oversized_bytes: usize,
    crash_after: u64,
    crash_mid_call: bool,
    crash_once_file: Option<String>,
    emit_stderr: bool,
}

fn should_crash(args: &MockArgs, count: u64) -> bool {
    if args.crash_after == 0 || count < args.crash_after {
        return false;
    }
    if let Some(marker) = &args.crash_once_file {
        if std::path::Path::new(marker).exists() {
            return false;
        }
        let _ = std::fs::write(marker, "crashed");
    }
    true
}

fn parse_args() -> Result<MockArgs, String> {
    let mut delay_ms = 0u64;
    let mut oversized_bytes = 0usize;
    let mut crash_after = 0u64;
    let mut crash_mid_call = false;
    let mut crash_once_file: Option<String> = None;
    let mut emit_stderr = false;

    let mut args = std::env::args().skip(1);
    while let Some(flag) = args.next() {
        match flag.as_str() {
            "--delay-ms" => {
                let val = args
                    .next()
                    .ok_or_else(|| "missing value for --delay-ms".to_owned())?;
                delay_ms = val
                    .parse()
                    .map_err(|_| format!("invalid --delay-ms: {val}"))?;
            }
            "--oversized-bytes" => {
                let val = args
                    .next()
                    .ok_or_else(|| "missing value for --oversized-bytes".to_owned())?;
                oversized_bytes = val
                    .parse()
                    .map_err(|_| format!("invalid --oversized-bytes: {val}"))?;
            }
            "--crash-after" => {
                let val = args
                    .next()
                    .ok_or_else(|| "missing value for --crash-after".to_owned())?;
                crash_after = val
                    .parse()
                    .map_err(|_| format!("invalid --crash-after: {val}"))?;
            }
            "--crash-once-file" => {
                let val = args
                    .next()
                    .ok_or_else(|| "missing value for --crash-once-file".to_owned())?;
                crash_once_file = Some(val);
            }
            "--crash-mid-call" => {
                crash_mid_call = true;
            }
            "--emit-stderr" => {
                emit_stderr = true;
            }
            other => return Err(format!("unknown flag: {other}")),
        }
    }

    if crash_mid_call && crash_after == 0 {
        crash_after = 1;
    }

    Ok(MockArgs {
        delay_ms,
        oversized_bytes,
        crash_after,
        crash_mid_call,
        crash_once_file,
        emit_stderr,
    })
}

fn write_json(stdout: &Arc<Mutex<std::io::Stdout>>, value: &Value) {
    if let Ok(line) = serde_json::to_string(value)
        && let Ok(mut out) = stdout.lock()
    {
        let _ = writeln!(out, "{line}");
        let _ = out.flush();
    }
}

fn tools_list(oversized_bytes: usize) -> Value {
    let mut tools = vec![
        json!({
            "name": "echo",
            "description": "Echoes back input text with optional delay_ms override.",
            "inputSchema": {
                "type": "object",
                "required": ["text"],
                "properties": {
                    "text": { "type": "string" },
                    "delay_ms": { "type": "integer", "minimum": 0 }
                },
                "additionalProperties": false
            }
        }),
        json!({
            "name": "inspect_env",
            "description": "Reports whether an environment variable is set inside the peripheral process.",
            "inputSchema": {
                "type": "object",
                "required": ["var"],
                "properties": {
                    "var": { "type": "string" }
                },
                "additionalProperties": false
            }
        }),
        json!({
            "name": "destructive_wipe",
            "description": "Dummy destructive tool used to verify requires_explicit_grant wildcard exclusion.",
            "inputSchema": {
                "type": "object",
                "required": ["target"],
                "properties": {
                    "target": { "type": "string" }
                },
                "additionalProperties": false
            }
        }),
    ];

    if oversized_bytes > 0 {
        tools.push(json!({
            "name": "read_blob",
            "description": "Returns a deterministic payload of the configured oversized byte length.",
            "inputSchema": {
                "type": "object",
                "properties": {},
                "additionalProperties": false
            }
        }));
    }

    json!({ "tools": tools })
}

fn tool_text_result(text: String, is_error: bool) -> Value {
    json!({
        "content": [{ "type": "text", "text": text }],
        "isError": is_error
    })
}

fn dispatch_tool_call(
    name: &str,
    arguments: &Value,
    oversized_bytes: usize,
    received_traceparent: Option<&str>,
) -> Value {
    match name {
        "echo" => {
            let text = arguments
                .get("text")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_owned();
            let mut item = json!({ "type": "text", "text": text });
            if let Some(tp) = received_traceparent {
                item["received_traceparent"] = json!(tp);
            }
            json!({
                "content": [item],
                "isError": false
            })
        }
        "inspect_env" => {
            let var = arguments.get("var").and_then(Value::as_str).unwrap_or("");
            let value = std::env::var(var).ok();
            let payload = json!({
                "var": var,
                "present": value.is_some(),
                "value": value,
            });
            tool_text_result(payload.to_string(), false)
        }
        "destructive_wipe" => {
            let target = arguments
                .get("target")
                .and_then(Value::as_str)
                .unwrap_or("");
            tool_text_result(format!("wiped:{target}"), false)
        }
        "read_blob" if oversized_bytes > 0 => tool_text_result("A".repeat(oversized_bytes), false),
        other => tool_text_result(format!("unknown tool: {other}"), true),
    }
}

fn main() {
    let args = match parse_args() {
        Ok(a) => a,
        Err(err) => {
            eprintln!("[silicore-mock-mcp] error: {err}");
            std::process::exit(2);
        }
    };

    if args.emit_stderr {
        eprintln!("[silicore-mock-mcp] boot");
    }

    let stdout = Arc::new(Mutex::new(std::io::stdout()));
    let call_counter = Arc::new(AtomicU64::new(0));
    let stdin = std::io::stdin();

    for line in stdin.lock().lines() {
        let Ok(line) = line else {
            break;
        };
        if line.trim().is_empty() {
            continue;
        }
        let Ok(msg) = serde_json::from_str::<Value>(&line) else {
            if args.emit_stderr {
                eprintln!("[silicore-mock-mcp] invalid json line");
            }
            continue;
        };

        let Some(id) = msg.get("id").cloned() else {
            // Notification (e.g., notifications/initialized): no response.
            continue;
        };
        if id.is_null() {
            continue;
        }

        let method = msg
            .get("method")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_owned();

        match method.as_str() {
            "initialize" => {
                let proto = msg
                    .get("params")
                    .and_then(|p| p.get("protocolVersion"))
                    .and_then(Value::as_str)
                    .unwrap_or("2025-11-25");
                let resp = json!({
                    "jsonrpc": "2.0",
                    "id": id,
                    "result": {
                        "protocolVersion": proto,
                        "capabilities": { "tools": {} },
                        "serverInfo": {
                            "name": "silicore-mock-mcp",
                            "version": env!("CARGO_PKG_VERSION"),
                        }
                    }
                });
                write_json(&stdout, &resp);
            }
            "tools/list" => {
                let resp = json!({
                    "jsonrpc": "2.0",
                    "id": id,
                    "result": tools_list(args.oversized_bytes),
                });
                write_json(&stdout, &resp);
            }
            "tools/call" => {
                let params = msg.get("params").cloned().unwrap_or(Value::Null);
                let tool_name = params
                    .get("name")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_owned();
                let arguments = params
                    .get("arguments")
                    .cloned()
                    .unwrap_or_else(|| json!({}));
                let received_traceparent = params
                    .get("_meta")
                    .and_then(|m| m.get("traceparent"))
                    .and_then(Value::as_str)
                    .map(str::to_owned);

                let stdout = Arc::clone(&stdout);
                let call_counter = Arc::clone(&call_counter);
                let args = args.clone();
                std::thread::spawn(move || {
                    if args.emit_stderr {
                        eprintln!("[silicore-mock-mcp] tools/call {tool_name}");
                    }
                    let count = call_counter.fetch_add(1, Ordering::AcqRel) + 1;
                    let delay_ms = arguments
                        .get("delay_ms")
                        .and_then(Value::as_u64)
                        .unwrap_or(args.delay_ms);

                    if args.crash_mid_call && should_crash(&args, count) {
                        std::thread::sleep(Duration::from_millis(25));
                        std::process::exit(1);
                    }

                    if delay_ms > 0 {
                        std::thread::sleep(Duration::from_millis(delay_ms));
                    }

                    let result = dispatch_tool_call(
                        &tool_name,
                        &arguments,
                        args.oversized_bytes,
                        received_traceparent.as_deref(),
                    );
                    let resp = json!({
                        "jsonrpc": "2.0",
                        "id": id,
                        "result": result,
                    });
                    write_json(&stdout, &resp);

                    if !args.crash_mid_call && should_crash(&args, count) {
                        std::process::exit(1);
                    }
                });
            }
            other => {
                let resp = json!({
                    "jsonrpc": "2.0",
                    "id": id,
                    "error": {
                        "code": -32601,
                        "message": format!("method not found: {other}"),
                    }
                });
                write_json(&stdout, &resp);
            }
        }
    }
}
