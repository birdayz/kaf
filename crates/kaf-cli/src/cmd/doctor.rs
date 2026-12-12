//! `kaf doctor`: connectivity diagnosis (RFC 0002). Live step-by-step view on
//! a terminal, a plain table in pipes, the full report with `-o json|yaml`.

use std::io::{self, Write};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use clap::Args;
use kaf_doctor::{Check, Observer, Options, Report, Status, Step};
use unicode_width::UnicodeWidthStr;

use crate::Ctx;
use crate::output::{Cell, Column, Format, Out, Style, Table};

#[derive(Args)]
pub struct DoctorArgs {
    /// Skip the permission probes (describe topics, list groups)
    #[arg(long)]
    no_probes: bool,
    /// Skip the Schema Registry checks
    #[arg(long, conflicts_with = "registry_only")]
    no_registry: bool,
    /// Check only the Schema Registry, not Kafka
    #[arg(long)]
    registry_only: bool,
    /// Deadline for each network step, e.g. 5s, 500ms
    #[arg(long, value_name = "DURATION", default_value = "10s", value_parser = parse_duration)]
    step_timeout: Duration,
}

/// A positive duration (`5s`, `500ms`, `1m30s`); a bare number is seconds.
/// Shares the parser of `--since`-style flags (`kaf_core::time`).
fn parse_duration(s: &str) -> Result<Duration, String> {
    let s = s.trim();
    let text = if !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit()) {
        format!("{s}s")
    } else {
        s.to_string()
    };
    let d = kaf_core::time::parse_duration(&text)
        .ok_or_else(|| format!("invalid duration {s:?}; use e.g. 10s, 500ms or 1m30s"))?;
    if d.is_zero() {
        return Err("duration must be positive".into());
    }
    Ok(d)
}

pub async fn run(ctx: &Ctx, args: DoctorArgs) -> anyhow::Result<()> {
    let profile = ctx.profile()?;
    let options = Options {
        timeout: args.step_timeout,
        probes: !args.no_probes,
        registry: !args.no_registry,
        kafka: !args.registry_only,
        ..Options::default()
    };
    let out = &ctx.out;
    let live = out.tty && matches!(out.format, None | Some(Format::Table));
    let report = if live {
        let mut view = Live::start(out, profile.display_name(), &profile.cluster.brokers);
        let report = kaf_doctor::diagnose(&profile, &options, &mut view).await;
        view.stop();
        view.summary(&report)?;
        report
    } else {
        let report = kaf_doctor::diagnose(&profile, &options, &mut ()).await;
        print_report(out, &report)?;
        report
    };
    match report.status {
        Status::Fail => {
            let failed: Vec<&str> = report
                .steps
                .iter()
                .filter(|s| report.effective(s) == Status::Fail)
                .map(|s| s.check.label())
                .collect();
            anyhow::bail!(
                "{} check{} failed: {}",
                failed.len(),
                if failed.len() == 1 { "" } else { "s" },
                failed.join(", ")
            )
        }
        _ => Ok(()),
    }
}

fn print_report(out: &Out, report: &Report) -> io::Result<()> {
    if matches!(out.format, Some(Format::Json | Format::Yaml)) {
        return out.object(report, |_| Ok(()));
    }
    let mut t = Table::new(vec![
        Column::left("STATUS"),
        Column::left("CHECK"),
        Column::left("TARGET"),
        Column::right("MS"),
        Column::left("SUMMARY"),
        Column::left("HINT").priority(1),
    ]);
    for s in &report.steps {
        let status = report.effective(s);
        t.row(vec![
            Cell::text(status_id(status)).style(status_style(status)),
            Cell::text(s.check.id()),
            Cell::text(s.target.clone().unwrap_or_else(|| "-".into())),
            Cell::text(s.duration_ms.map_or_else(|| "-".into(), |d| d.to_string())),
            Cell::text(s.summary.clone()),
            Cell::text(s.hint.clone().unwrap_or_else(|| "-".into())),
        ]);
    }
    out.list(&report.steps, t, |s| s.check.id().to_string())
}

fn status_id(s: Status) -> &'static str {
    match s {
        Status::Skip => "skip",
        Status::Ok => "ok",
        Status::Warn => "warn",
        Status::Fail => "fail",
    }
}

fn status_style(s: Status) -> Style {
    match s {
        Status::Skip => Style::Muted,
        Status::Ok => Style::Good,
        Status::Warn => Style::Warn,
        Status::Fail => Style::Bad,
    }
}

fn icon(s: Status) -> &'static str {
    match s {
        Status::Skip => "–",
        Status::Ok => "✓",
        Status::Warn => "!",
        Status::Fail => "✗",
    }
}

const SPINNER: [&str; 10] = ["⠋", "⠙", "⠹", "⠸", "⠼", "⠴", "⠦", "⠧", "⠇", "⠏"];
const LABEL_WIDTH: usize = 14;
const TIME_WIDTH: usize = 8;

/// Text the spinner redraws while a step runs.
#[derive(Default)]
struct Spin {
    active: Option<String>,
    frame: usize,
}

/// Live terminal view: a spinner on the running step, a line per finished step.
struct Live {
    color: bool,
    width: usize,
    spin: Arc<Mutex<Spin>>,
    ticker: Option<tokio::task::JoinHandle<()>>,
    /// Target of the previous step, for group headings.
    group: Option<Option<String>>,
}

impl Live {
    fn start(out: &Out, cluster: &str, brokers: &[String]) -> Self {
        let mut live = Self {
            color: out.color,
            width: out.width.unwrap_or(100).clamp(40, 120),
            spin: Arc::new(Mutex::new(Spin::default())),
            ticker: None,
            group: None,
        };
        let title = format!("kaf doctor · {cluster} · {}", brokers.join(","));
        println!("{}\n", live.paint(&title, Style::Strong));
        let spin = live.spin.clone();
        let color = live.color;
        let ticker = tokio::spawn(async move {
            let mut tick = tokio::time::interval(Duration::from_millis(80));
            loop {
                tick.tick().await;
                let Ok(mut s) = spin.lock() else { return };
                s.frame = s.frame.wrapping_add(1);
                if let Some(text) = &s.active {
                    let frame = SPINNER[s.frame % SPINNER.len()];
                    let frame = if color {
                        format!("\x1b[36m{frame}\x1b[0m")
                    } else {
                        frame.to_string()
                    };
                    let mut o = io::stdout().lock();
                    let _ = write!(o, "\r  {frame} {text}");
                    let _ = o.flush();
                }
            }
        });
        live.ticker = Some(ticker);
        live
    }

    fn stop(&mut self) {
        if let Some(t) = self.ticker.take() {
            t.abort();
        }
    }

    fn paint(&self, s: &str, style: Style) -> String {
        if self.color && style != Style::Normal && !s.is_empty() {
            let code = match style {
                Style::Muted => "2",
                Style::Accent => "36",
                Style::Good => "32",
                Style::Warn => "33",
                Style::Bad => "31",
                Style::Strong => "1",
                Style::Normal => "0",
            };
            format!("\x1b[{code}m{s}\x1b[0m")
        } else {
            s.to_string()
        }
    }

    fn heading(&mut self, target: Option<&str>) {
        let target = target.map(str::to_string);
        let previous = self.group.replace(target.clone());
        let heading = match (&previous, &target) {
            (_, Some(t)) if previous.as_ref() != Some(&Some(t.clone())) => Some(t.clone()),
            (Some(Some(_)), None) => Some("cluster".to_string()),
            _ => None,
        };
        if let Some(h) = heading {
            println!("{}", self.paint(&h, Style::Strong));
        }
    }

    fn render(&self, step: &Step) -> String {
        let status_style = status_style(step.status);
        let time = step.duration_ms.map(format_ms).unwrap_or_default();
        let label = format!("{:<LABEL_WIDTH$}", step.check.label());
        let summary_style = match step.status {
            Status::Skip => Style::Muted,
            Status::Fail => Style::Bad,
            _ => Style::Normal,
        };
        let mut lines = vec![format!(
            "  {} {} {} {}",
            self.paint(icon(step.status), status_style),
            label,
            self.paint(&format!("{time:>TIME_WIDTH$}"), Style::Muted),
            self.paint(&step.summary, summary_style)
        )];
        let indent = 4 + LABEL_WIDTH + 1 + TIME_WIDTH + 1;
        for d in &step.details {
            for l in wrap(d, self.width.saturating_sub(indent)) {
                lines.push(format!(
                    "{}{}",
                    " ".repeat(indent),
                    self.paint(&l, Style::Muted)
                ));
            }
        }
        if let Some(h) = &step.hint {
            let prefix = "hint: ";
            let wrapped = wrap(h, self.width.saturating_sub(indent + prefix.len()));
            for (i, l) in wrapped.iter().enumerate() {
                let p = if i == 0 { prefix } else { "      " };
                lines.push(format!(
                    "{}{}{l}",
                    " ".repeat(indent),
                    self.paint(p, Style::Warn)
                ));
            }
        }
        lines.join("\n")
    }

    fn summary(&self, report: &Report) -> io::Result<()> {
        let fails = report.count(Status::Fail);
        let warns = report.count(Status::Warn);
        let took = format_ms(report.duration_ms);
        let line = if fails > 0 {
            self.paint(
                &format!(
                    "✗ {fails} failed{} in {took}. Fix the first failure above and run kaf doctor again.",
                    if warns > 0 {
                        format!(", {warns} warning{}", plural(warns))
                    } else {
                        String::new()
                    }
                ),
                Style::Bad,
            )
        } else if warns > 0 {
            self.paint(
                &format!(
                    "! All checks passed with {warns} warning{} in {took}.",
                    plural(warns)
                ),
                Style::Warn,
            )
        } else {
            self.paint(&format!("✓ All checks passed in {took}."), Style::Good)
        };
        let mut o = io::stdout().lock();
        writeln!(o, "\n{line}")
    }
}

impl Observer for Live {
    fn started(&mut self, check: Check, target: Option<&str>) {
        self.heading(target);
        let text = check.label().to_string();
        if let Ok(mut s) = self.spin.lock() {
            let mut o = io::stdout().lock();
            let _ = write!(o, "  {} {text}", SPINNER[s.frame % SPINNER.len()]);
            let _ = o.flush();
            s.active = Some(text);
        }
    }

    fn finished(&mut self, step: &Step) {
        let rendered = self.render(step);
        if let Ok(mut s) = self.spin.lock() {
            s.active = None;
            let mut o = io::stdout().lock();
            let _ = writeln!(o, "\r\x1b[2K{rendered}");
            let _ = o.flush();
        }
    }
}

impl Drop for Live {
    fn drop(&mut self) {
        self.stop();
    }
}

fn plural(n: usize) -> &'static str {
    if n == 1 { "" } else { "s" }
}

fn format_ms(ms: f64) -> String {
    if ms < 10.0 {
        format!("{ms:.1} ms")
    } else if ms < 1000.0 {
        format!("{ms:.0} ms")
    } else {
        format!("{:.1} s", ms / 1000.0)
    }
}

/// Greedy word wrap by display width.
fn wrap(text: &str, width: usize) -> Vec<String> {
    let width = width.max(20);
    let mut lines = Vec::new();
    let mut line = String::new();
    for word in text.split_whitespace() {
        if !line.is_empty() && line.width() + 1 + word.width() > width {
            lines.push(std::mem::take(&mut line));
        }
        if !line.is_empty() {
            line.push(' ');
        }
        line.push_str(word);
    }
    if !line.is_empty() {
        lines.push(line);
    }
    lines
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn durations() {
        assert_eq!(parse_duration("5s").unwrap(), Duration::from_secs(5));
        assert_eq!(parse_duration("250ms").unwrap(), Duration::from_millis(250));
        assert_eq!(parse_duration("2m").unwrap(), Duration::from_secs(120));
        assert_eq!(parse_duration("7").unwrap(), Duration::from_secs(7));
        assert!(parse_duration("0s").is_err());
        assert_eq!(parse_duration("1m30s").unwrap(), Duration::from_secs(90));
        assert!(parse_duration("5x").is_err());
        assert!(parse_duration("x").is_err());
    }

    #[test]
    fn times_and_wrapping() {
        assert_eq!(format_ms(0.34), "0.3 ms");
        assert_eq!(format_ms(123.4), "123 ms");
        assert_eq!(format_ms(3653.8), "3.7 s");
        let w = wrap(
            "one two three four five six seven eight nine ten eleven",
            20,
        );
        assert!(w.iter().all(|l| l.width() <= 20), "{w:?}");
        assert_eq!(
            w.join(" "),
            "one two three four five six seven eight nine ten eleven"
        );
    }
}
