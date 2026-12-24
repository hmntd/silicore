use std::collections::BTreeMap;
use std::env;
use std::fs;
use std::time::Duration;

use serde_json::Value;
use silicore_kernel::planner::{PlannerConfig, compile_dag, submit_dag};

struct CliArgs {
    goal: String,
    kernel_url: String,
    base_url: String,
    api_key_env: String,
    model_id: String,
    max_tokens: u64,
    max_wall_time_ms: u64,
    max_cost_usd: f64,
    initial_context_file: Option<String>,
    skip_discovery: bool,
    dry_run: bool,
    wait: bool,
}

fn next_val(args: &mut impl Iterator<Item = String>, flag: &str) -> Result<String, String> {
    args.next()
        .ok_or_else(|| format!("missing value for flag {flag}"))
}

fn parse_args() -> Result<CliArgs, String> {
    let mut goal: Option<String> = None;
    let mut kernel_url =
        env::var("SILICORE_KERNEL_URL").unwrap_or_else(|_| "http://127.0.0.1:8080".to_owned());
    let mut base_url =
        env::var("OPENAI_BASE_URL").unwrap_or_else(|_| "https://api.openai.com/v1".to_owned());
    let mut api_key_env = "OPENAI_API_KEY".to_owned();
    let mut model_id: Option<String> = None;
    let mut max_tokens: u64 = 45_000;
    let mut max_wall_time_ms: u64 = 120_000;
    let mut max_cost_usd: f64 = 0.25;
    let mut initial_context_file: Option<String> = None;
    let mut skip_discovery = false;
    let mut dry_run = false;
    let mut wait = false;

    let mut args = env::args().skip(1);
    while let Some(flag) = args.next() {
        match flag.as_str() {
            "--skip-discovery" => skip_discovery = true,
            "--dry-run" => dry_run = true,
            "--wait" => wait = true,
            "--goal" => goal = Some(next_val(&mut args, &flag)?),
            "--kernel-url" => kernel_url = next_val(&mut args, &flag)?,
            "--base-url" => base_url = next_val(&mut args, &flag)?,
            "--api-key-env" => api_key_env = next_val(&mut args, &flag)?,
            "--model-id" => model_id = Some(next_val(&mut args, &flag)?),
            "--max-tokens" => {
                max_tokens = next_val(&mut args, &flag)?
                    .parse()
                    .map_err(|_| "invalid --max-tokens")?
            }
            "--max-wall-time-ms" => {
                max_wall_time_ms = next_val(&mut args, &flag)?
                    .parse()
                    .map_err(|_| "invalid --max-wall-time-ms")?
            }
            "--max-cost-usd" => {
                max_cost_usd = next_val(&mut args, &flag)?
                    .parse()
                    .map_err(|_| "invalid --max-cost-usd")?
            }
            "--initial-context-file" => initial_context_file = Some(next_val(&mut args, &flag)?),
            other => return Err(format!("unknown flag: {other}")),
        }
    }

    Ok(CliArgs {
        goal: goal.ok_or_else(|| "missing required flag --goal".to_owned())?,
        kernel_url: kernel_url.trim_end_matches('/').to_owned(),
        base_url: base_url.trim_end_matches('/').to_owned(),
        api_key_env,
        model_id: model_id.ok_or_else(|| "missing required flag --model-id".to_owned())?,
        max_tokens,
        max_wall_time_ms,
        max_cost_usd,
        initial_context_file,
        skip_discovery,
        dry_run,
        wait,
    })
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args = parse_args()?;
    let api_key = env::var(&args.api_key_env)
        .ok()
        .filter(|k| !k.trim().is_empty());

    let initial_context: BTreeMap<String, Value> = match &args.initial_context_file {
        Some(path) => {
            let raw = fs::read_to_string(path)?;
            serde_json::from_str(&raw)?
        }
        None => BTreeMap::new(),
    };

    let http = reqwest::Client::new();
    let cfg = PlannerConfig {
        goal: args.goal,
        kernel_url: args.kernel_url.clone(),
        base_url: args.base_url,
        api_key,
        model_id: args.model_id,
        max_tokens: args.max_tokens,
        max_wall_time_ms: args.max_wall_time_ms,
        max_cost_usd: args.max_cost_usd,
        initial_context,
        skip_discovery: args.skip_discovery,
        request_timeout_ms: 90_000,
    };

    let compiled = compile_dag(&http, &cfg).await?;
    eprintln!(
        "planner_tokens={} attempts={} job_id={}",
        compiled.planner_tokens, compiled.attempts, compiled.dag.job_id
    );

    if args.dry_run {
        println!("{}", serde_json::to_string_pretty(&compiled.dag)?);
        return Ok(());
    }

    let accepted = submit_dag(&http, &args.kernel_url, &compiled.dag).await?;
    if !args.wait {
        println!("{}", serde_json::to_string_pretty(&accepted)?);
        return Ok(());
    }

    let poll_url = format!("{}/v1/jobs/{}", args.kernel_url, compiled.dag.job_id);
    loop {
        let resp = http.get(&poll_url).send().await?;
        let status_json: Value = resp.json().await?;
        let status = status_json
            .get("status")
            .and_then(Value::as_str)
            .unwrap_or("");
        match status {
            "COMPLETED" => {
                println!("{}", serde_json::to_string_pretty(&status_json)?);
                return Ok(());
            }
            "FAILED" | "CANCELLED" => {
                eprintln!("{}", serde_json::to_string_pretty(&status_json)?);
                std::process::exit(1);
            }
            _ => tokio::time::sleep(Duration::from_millis(500)).await,
        }
    }
}
