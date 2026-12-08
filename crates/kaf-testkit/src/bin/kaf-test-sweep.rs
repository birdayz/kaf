//! `cargo run -p kaf-testkit --bin kaf-test-sweep -- [--brokers HOST:PORT] [--delete] [--min-age-minutes N]`
//!
//! Lists (default) or deletes (`--delete`) test topics and groups of earlier runs on
//! the shared broker: known test prefixes only, older than `--min-age-minutes`
//! (default 60), never `scale-*` or `cache-*`.

use std::process::ExitCode;
use std::time::Duration;

use kaf_testkit::{SweepOptions, sweep};

#[tokio::main(flavor = "current_thread")]
async fn main() -> ExitCode {
    let mut brokers = std::env::var("KAF_TEST_BROKERS").unwrap_or_else(|_| "localhost:9092".into());
    let mut opts = SweepOptions::default();
    let mut args = std::env::args().skip(1);
    while let Some(a) = args.next() {
        match a.as_str() {
            "--brokers" => match args.next() {
                Some(b) => brokers = b,
                None => return usage("--brokers needs a value"),
            },
            "--delete" => opts.dry_run = false,
            "--min-age-minutes" => match args.next().and_then(|v| v.parse::<u64>().ok()) {
                Some(m) => opts.min_age = Duration::from_secs(m * 60),
                None => return usage("--min-age-minutes needs a number"),
            },
            _ => return usage(&format!("unknown argument {a:?}")),
        }
    }
    match sweep(&brokers, &opts).await {
        Ok(r) => {
            for c in &r.matched {
                println!("{:?}\t{}", c.kind, c.name);
            }
            eprintln!(
                "{} matched, {} deleted, {} with unknown age left alone{}",
                r.matched.len(),
                r.deleted,
                r.unknown_age,
                if opts.dry_run {
                    " (dry run; pass --delete)"
                } else {
                    ""
                }
            );
            for f in &r.failures {
                eprintln!("failed: {f}");
            }
            if r.failures.is_empty() {
                ExitCode::SUCCESS
            } else {
                ExitCode::FAILURE
            }
        }
        Err(e) => {
            eprintln!("error: {e}");
            ExitCode::FAILURE
        }
    }
}

fn usage(msg: &str) -> ExitCode {
    eprintln!(
        "error: {msg}\nusage: kaf-test-sweep [--brokers HOST:PORT] [--delete] [--min-age-minutes N]"
    );
    ExitCode::from(2)
}
