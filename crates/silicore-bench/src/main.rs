use std::fs;
use std::path::PathBuf;
use std::str::FromStr;

use clap::Parser;
use silicore_bench::{
    BenchConfig, BenchMode, PricingPair, WorkloadId, evaluate_thresholds,
    render_markdown_scorecard, run_benchmark,
};
use silicore_kernel::worker::CorePricing;
use uuid::Uuid;

#[derive(Debug, Parser)]
#[command(name = "silicore-bench", version)]
#[command(
    about = "Head-to-head benchmark harness comparing silicore against a transparent Manager-LLM baseline"
)]
struct Cli {
    #[arg(long, default_value = "deterministic-mock")]
    mode: String,

    #[arg(long, default_value_t = 3)]
    trials: usize,

    #[arg(long, default_value = "B1,B2,B3,B4")]
    workloads: String,

    #[arg(
        long,
        env = "SILICORE_KERNEL_URL",
        default_value = "http://127.0.0.1:8080"
    )]
    kernel_url: String,

    #[arg(long, env = "REDIS_URL", default_value = "redis://127.0.0.1:6379")]
    redis_url: String,

    #[arg(
        long,
        env = "DATABASE_URL",
        default_value = "postgres://silicore:silicore@127.0.0.1:5432/silicore"
    )]
    database_url: String,

    #[arg(long, default_value = "bench_mcp")]
    mcp_server_id: String,

    #[arg(long, env = "OPENAI_BASE_URL")]
    base_url: Option<String>,

    #[arg(long, default_value = "OPENAI_API_KEY")]
    api_key_env: String,

    #[arg(long)]
    reasoning_model: Option<String>,

    #[arg(long)]
    fast_model: Option<String>,

    #[arg(long, default_value_t = 3.0)]
    reasoning_input_usd_per_1m: f64,

    #[arg(long, default_value_t = 0.30)]
    reasoning_cached_usd_per_1m: f64,

    #[arg(long, default_value_t = 15.0)]
    reasoning_output_usd_per_1m: f64,

    #[arg(long, default_value_t = 0.15)]
    fast_input_usd_per_1m: f64,

    #[arg(long, default_value_t = 0.015)]
    fast_cached_usd_per_1m: f64,

    #[arg(long, default_value_t = 0.60)]
    fast_output_usd_per_1m: f64,

    #[arg(long)]
    output: Option<PathBuf>,

    #[arg(long)]
    markdown_out: Option<PathBuf>,

    #[arg(long, default_value_t = true, action = clap::ArgAction::Set)]
    assert_thresholds: bool,
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("warn")),
        )
        .init();

    let cli = Cli::parse();
    let mode = BenchMode::from_str(&cli.mode)?;
    let workloads: Vec<WorkloadId> = cli
        .workloads
        .split(',')
        .filter(|s| !s.trim().is_empty())
        .map(WorkloadId::from_str)
        .collect::<Result<Vec<_>, _>>()?;
    if workloads.is_empty() {
        return Err("at least one workload must be specified in --workloads".into());
    }

    let (reasoning_model, fast_model) = match mode {
        BenchMode::DeterministicMock => (
            cli.reasoning_model
                .unwrap_or_else(|| "mock-reasoning".to_owned()),
            cli.fast_model
                .unwrap_or_else(|| "mock-fast-extract".to_owned()),
        ),
        BenchMode::LiveApi => {
            if cli.base_url.is_none() {
                return Err("--base-url (or OPENAI_BASE_URL) is required in live-api mode".into());
            }
            let r = cli
                .reasoning_model
                .ok_or("--reasoning-model is required in live-api mode")?;
            let f = cli
                .fast_model
                .ok_or("--fast-model is required in live-api mode")?;
            (r, f)
        }
    };

    let api_key = std::env::var(&cli.api_key_env)
        .ok()
        .filter(|s| !s.trim().is_empty());

    let cfg = BenchConfig {
        mode,
        trials: cli.trials.max(1),
        workloads,
        kernel_url: cli.kernel_url,
        redis_url: cli.redis_url,
        database_url: cli.database_url,
        mcp_server_id: cli.mcp_server_id,
        base_url: cli.base_url,
        api_key,
        reasoning_model,
        fast_model,
        pricing: PricingPair {
            reasoning: CorePricing {
                input_usd_per_1m: cli.reasoning_input_usd_per_1m,
                cached_input_usd_per_1m: cli.reasoning_cached_usd_per_1m,
                output_usd_per_1m: cli.reasoning_output_usd_per_1m,
            },
            fast: CorePricing {
                input_usd_per_1m: cli.fast_input_usd_per_1m,
                cached_input_usd_per_1m: cli.fast_cached_usd_per_1m,
                output_usd_per_1m: cli.fast_output_usd_per_1m,
            },
        },
    };

    let report = run_benchmark(&cfg).await?;

    let output_path = cli
        .output
        .unwrap_or_else(|| PathBuf::from(format!("benchmarks/results/{}.json", Uuid::now_v7())));
    if let Some(parent) = output_path.parent()
        && !parent.as_os_str().is_empty()
    {
        fs::create_dir_all(parent)?;
    }
    let json_text = serde_json::to_string_pretty(&report)?;
    fs::write(&output_path, &json_text)?;

    let markdown = render_markdown_scorecard(&report);
    if let Some(md_path) = cli.markdown_out {
        if let Some(parent) = md_path.parent()
            && !parent.as_os_str().is_empty()
        {
            fs::create_dir_all(parent)?;
        }
        fs::write(&md_path, &markdown)?;
    }

    println!("{markdown}");
    println!("JSON report written to {}", output_path.display());

    if cli.assert_thresholds {
        let failed: Vec<_> = evaluate_thresholds(&report)
            .into_iter()
            .filter(|c| !c.passed)
            .collect();
        if !failed.is_empty() {
            eprintln!("FAILED {} RFC-004 §4.4 threshold check(s):", failed.len());
            for c in &failed {
                eprintln!(
                    "  - [{}] {}: actual {} (target {})",
                    c.workload, c.name, c.actual, c.target
                );
            }
            std::process::exit(1);
        }
    }

    Ok(())
}
