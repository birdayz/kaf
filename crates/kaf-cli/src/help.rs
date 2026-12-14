//! Help polish applied to the whole command tree in one place: examples in
//! the style of `kubectl`, descriptions of positional arguments, and the
//! dynamic completers of cluster, topic and group names (audit X4).
//!
//! Keeping this out of the per-command argument structs keeps those free of
//! documentation boilerplate and lets one test check every example against
//! the real parser.

use clap::Command;
use clap_complete::engine::ArgValueCompleter;

use crate::cmd::completion;

/// `after_help` of the commands people start with. Command path (space
/// separated, empty for `kaf` itself) and the text; every `kaf ...` line is
/// parsed by a test.
const EXAMPLES: &[(&str, &str)] = &[
    (
        "",
        "\
Examples:
  # No config needed for a local broker on localhost:9092
  kaf topics

  # Add a cluster, or run the wizard (Confluent Cloud, Redpanda, MSK, Event Hubs)
  kaf config add
  kaf config add-cluster local -b localhost:9092

  # Records: metadata on stderr, value on stdout, so pipes just work
  kaf consume orders -n 10 | jq .
  echo '{\"id\":1}' | kaf produce orders -k customer-42

  # Terminal UI, desktop app and MCP server
  kaf ui
  kaf desktop
  kaf mcp install claude-code

Run 'kaf <command> --help' for more. Docs: https://github.com/birdayz/kaf",
    ),
    (
        "topics",
        "\
Examples:
  # All topics, or only those matching a glob
  kaf topics
  kaf topics 'orders-*'

  # One name per line, for xargs and friends
  kaf topics -o name | grep '^tmp-'",
    ),
    (
        "topic describe",
        "\
Examples:
  kaf topic describe orders
  kaf topic describe orders --all-configs -o json",
    ),
    (
        "topic create",
        "\
Examples:
  # Broker defaults for partitions and replication
  kaf topic create orders
  kaf topic create orders -p 12 -r 3 --topic-config retention.ms=604800000
  kaf topic create customers --compact --dry-run",
    ),
    (
        "topic delete",
        "\
Examples:
  kaf topic delete orders
  kaf topic delete 'tmp-*' --dry-run
  kaf topic delete 'tmp-*' -y",
    ),
    (
        "topic set-config",
        "\
Examples:
  kaf topic set-config orders cleanup.policy=compact,delete retention.ms=86400000",
    ),
    (
        "topic partition-for",
        "\
Examples:
  # Where do different clients' partitioners send key customer-42?
  kaf topic partition-for orders customer-42
  kaf topic partition-for orders customer-42 --partitioner java",
    ),
    (
        "topic truncate",
        "\
Examples:
  kaf topic truncate orders --before -7d --dry-run
  kaf topic truncate orders -p 0,1 --before 1500",
    ),
    (
        "topic lag",
        "\
Examples:
  kaf topic lag orders
  kaf topic lag orders -o json",
    ),
    (
        "groups",
        "\
Examples:
  kaf groups
  kaf groups --lag
  kaf groups -o name | xargs -n1 kaf group describe",
    ),
    (
        "group describe",
        "\
Examples:
  kaf group describe billing
  kaf group describe billing -t orders --no-members",
    ),
    (
        "group commit",
        "\
Examples:
  # Preview, then move a stopped group to the start / to one hour ago
  kaf group commit billing -t orders --offset oldest --all-partitions --dry-run
  kaf group commit billing -t orders --offset -1h --all-partitions
  kaf group commit billing -t orders --offset +10 -p 3",
    ),
    (
        "group peek",
        "\
Examples:
  # The next record each partition of the group will read
  kaf group peek billing -t orders",
    ),
    (
        "consume",
        "\
Examples:
  # Everything, then exit
  kaf consume orders

  # The last 20 offsets of every partition, as JSON lines
  kaf consume orders -n 20 -o jsonl

  # Follow new records, from one hour ago, filtered
  kaf consume orders -f --offset -1h --grep 'ERROR|WARN'
  kaf consume orders --key customer-42

  # Copy committed records to a topic with the same partition count
  # Use a byte-preserving pipe (PowerShell 7.4+ on Windows)
  kaf consume orders --read-committed --exact -o jsonl | kaf produce orders-copy --input jsonl",
    ),
    (
        "produce",
        "\
Examples:
  # One record per line
  echo 'hello' | kaf produce greetings
  printf 'a\\nb\\n' | kaf produce greetings -k user-1 -H source:cli

  # Tombstone for a key of a compacted topic
  kaf produce customers --tombstone -k customer-42

  # Templates, e.g. 100 generated records
  echo '{\"id\": {{ i }}, \"at\": \"{{ now() }}\"}' | kaf produce events -n 100 --template",
    ),
    (
        "query",
        "\
Examples:
  # Reads only the partition the key hashes to
  kaf query orders -k customer-42
  kaf query orders -k customer-42 --grep refund",
    ),
    (
        "doctor",
        "\
Examples:
  # DNS, TCP, TLS, SASL, ApiVersions, Metadata, advertised listeners
  kaf doctor
  kaf doctor -c prod -o json",
    ),
    (
        "config add-cluster",
        "\
Examples:
  kaf config add-cluster local -b localhost:9092
  kaf config add-cluster prod -b b1:9093,b2:9093 --security-protocol SASL_SSL \\
      --sasl-mechanism SCRAM-SHA-512 --username app --password env:KAFKA_PASSWORD",
    ),
    (
        "config add",
        "\
Examples:
  # Interactive wizard
  kaf config add

  # Scripted, per provider
  kaf config add confluent prod --bootstrap pkc-abc12.eu-central-1.aws.confluent.cloud:9092 \\
      --api-key KEY --api-secret env:CC_SECRET
  kaf config add redpanda rp --bootstrap seed-abc.byoc.prd.cloud.redpanda.com:9092 \\
      --user app --password env:RP_PASSWORD
  kaf config add msk orders --bootstrap b-1.orders.abc123.c2.kafka.eu-west-1.amazonaws.com:9098
  kaf config add k8s kafka/my-cluster",
    ),
    (
        "config import",
        "\
Examples:
  kaf config import ccloud
  kaf config import rpk
  kaf config import properties client.properties --name prod",
    ),
    (
        "config use-cluster",
        "\
Examples:
  kaf config use-cluster prod
  kaf config get-clusters",
    ),
    (
        "provider",
        "\
Examples:
  # A kube context as a provider; its clusters are kinds (strimzi, redpanda, ...)
  kaf provider add k8s prod-eu --context prod-eu -n kafka
  kaf provider ls
  kaf provider status prod-eu
  kaf provider edit prod-eu --set 'namespaces=[kafka,redpanda]'
  kaf provider remove prod-eu",
    ),
    (
        "provider add k8s",
        "\
Examples:
  kaf provider add k8s
  kaf provider add k8s prod-eu --context prod-eu -n kafka --kind strimzi",
    ),
    (
        "clusters",
        "\
Examples:
  # Configured clusters, grouped by provider
  kaf clusters

  # What the providers see, and import it (the current kube context needs no setup)
  kaf clusters discover
  kaf clusters import prod-eu kafka/my-cluster
  kaf clusters import prod-eu --all

  # By hand, and housekeeping
  kaf clusters add local -b localhost:9092
  kaf clusters rename local dev
  kaf clusters sync --dry-run",
    ),
    (
        "clusters import",
        "\
Examples:
  kaf clusters import prod-eu kafka/my-cluster
  kaf clusters import prod-eu my-cluster --listener tls --user app
  kaf clusters import prod-eu --all --kind strimzi",
    ),
    (
        "clusters sync",
        "\
Examples:
  # Refresh imported entries from their providers; gone clusters are only reported
  kaf clusters sync --dry-run
  kaf clusters sync k8s/kafka/my-cluster
  kaf clusters sync --provider prod-eu -o json",
    ),
    (
        "k8s ls",
        "\
Examples:
  # Strimzi, Redpanda Operator, Confluent for Kubernetes and plain Services
  kaf k8s ls
  kaf k8s ls -A --context prod-eu",
    ),
    (
        "schemas",
        "\
Examples:
  kaf schemas
  kaf schemas 'orders-*' -o name",
    ),
    (
        "schema register",
        "\
Examples:
  kaf schema register orders-value -f order.avsc --dry-run
  kaf schema register orders-value -f order.avsc",
    ),
    (
        "schema describe",
        "\
Examples:
  kaf schema describe orders-value
  kaf schema describe orders-value@3 -o json",
    ),
    (
        "mcp",
        "\
Examples:
  # Register kaf with an MCP client (read-only tools by default)
  kaf mcp install claude-code
  kaf mcp install cursor --clusters dev,staging --allow-write

  # See what an agent would get
  kaf mcp tools --all-clusters",
    ),
    (
        "ui",
        "\
Examples:
  kaf ui
  kaf ui -c prod
  kaf ui --demo",
    ),
    (
        "desktop",
        "\
Examples:
  kaf desktop -c prod
  kaf desktop --synthetic
  kaf desktop --help",
    ),
    (
        "completion",
        "\
Completions include subcommands, flags and the names of clusters, topics and
groups (read from the cluster with a short timeout; silent when it fails).

Examples:
  # bash: add to ~/.bashrc
  source <(kaf completion bash)

  # zsh: add to ~/.zshrc
  source <(kaf completion zsh)

  # fish
  kaf completion fish | source

  # PowerShell: add to $PROFILE
  kaf completion powershell | Out-String | Invoke-Expression",
    ),
];

/// Help of positional arguments the argument structs leave undocumented.
/// `(command path prefix, argument id)`, longest matching prefix first.
const ARG_HELP: &[(&str, &str, &str)] = &[
    (
        "config use-cluster",
        "name",
        "Cluster name (see `kaf config get-clusters`)",
    ),
    ("config remove-cluster", "name", "Cluster name"),
    ("config add", "name", "Name for the new cluster entry"),
    ("topic create", "name", "Name of the new topic"),
    ("", "topic", "Topic name"),
    ("", "topics", "Topic (repeatable, or comma-separated)"),
    ("", "group", "Consumer group ID"),
    ("group delete", "groups", "Consumer group IDs"),
    (
        "config add-cluster",
        "name",
        "Name for the new cluster entry",
    ),
    (
        "config add-eventhub",
        "name",
        "Name for the new cluster entry",
    ),
    (
        "config import rpk",
        "profile",
        "rpk profile to import [default: all profiles]",
    ),
    (
        "config import properties",
        "file",
        "client.properties file (Java or librdkafka keys)",
    ),
    ("topic partition-for", "key", "Record key, as text"),
    ("schema", "subject", "Subject name"),
    (
        "schema export",
        "dir",
        "Directory to write to (created if missing)",
    ),
    (
        "schema import",
        "dir",
        "Directory written by `kaf schema export`",
    ),
];

/// Applies examples, argument help and completers to `cmd` and all of its
/// subcommands.
pub fn polish(cmd: Command) -> Command {
    polish_at(cmd, String::new())
}

fn polish_at(cmd: Command, path: String) -> Command {
    let mut cmd = cmd.mut_args(|arg| {
        let id = arg.get_id().as_str().to_owned();
        let mut arg = arg;
        if arg.get_help().is_none() && arg.is_positional()
            || id == "topics" && arg.get_help().is_none()
        {
            let help = ARG_HELP
                .iter()
                .filter(|(prefix, aid, _)| {
                    *aid == id
                        && (prefix.is_empty()
                            || path == *prefix
                            || path.starts_with(&format!("{prefix} ")))
                })
                .max_by_key(|(prefix, _, _)| prefix.len());
            if let Some((_, _, text)) = help {
                arg = arg.help(*text);
            }
        }
        match id.as_str() {
            "topic" | "topics" => arg.add(ArgValueCompleter::new(completion::topics)),
            "group" => arg.add(ArgValueCompleter::new(completion::groups)),
            "cluster" => arg.add(ArgValueCompleter::new(completion::clusters)),
            "name"
                if matches!(
                    path.as_str(),
                    "config use-cluster"
                        | "config remove-cluster"
                        | "clusters use"
                        | "clusters remove"
                        | "clusters edit"
                ) =>
            {
                arg.add(ArgValueCompleter::new(completion::clusters))
            }
            "old" if path == "clusters rename" => {
                arg.add(ArgValueCompleter::new(completion::clusters))
            }
            "names" if path == "clusters sync" => {
                arg.add(ArgValueCompleter::new(completion::clusters))
            }
            _ => arg,
        }
    });
    if let Some((_, text)) = EXAMPLES.iter().find(|(p, _)| *p == path) {
        cmd = cmd.after_help(*text);
    }
    cmd.mut_subcommands(|sub| {
        let sub_path = if path.is_empty() {
            sub.get_name().to_owned()
        } else {
            format!("{path} {}", sub.get_name())
        };
        polish_at(sub, sub_path)
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::CommandFactory;

    fn root() -> Command {
        polish(crate::Cli::command())
    }

    /// Splits like a POSIX shell for the quoting the examples use: single and
    /// double quotes, and backslash-escaped characters.
    fn split(line: &str) -> Vec<String> {
        let mut words = Vec::new();
        let mut cur = String::new();
        let mut in_word = false;
        let mut quote: Option<char> = None;
        let mut chars = line.chars();
        while let Some(c) = chars.next() {
            match (quote, c) {
                (Some(q), c) if c == q => quote = None,
                (Some('"'), '\\') => {
                    if let Some(n) = chars.next() {
                        cur.push(n);
                    }
                }
                (Some(_), c) => cur.push(c),
                (None, '\'' | '"') => {
                    quote = Some(c);
                    in_word = true;
                }
                (None, '\\') => {
                    if let Some(n) = chars.next() {
                        cur.push(n);
                        in_word = true;
                    }
                }
                (None, c) if c.is_whitespace() => {
                    if in_word {
                        words.push(std::mem::take(&mut cur));
                        in_word = false;
                    }
                }
                (None, c) => {
                    cur.push(c);
                    in_word = true;
                }
            }
        }
        if in_word {
            words.push(cur);
        }
        words
    }

    /// Every `kaf ...` command line of the examples, with continuation lines
    /// joined and pipelines cut to the kaf stage(s).
    fn example_commands() -> Vec<(String, String)> {
        let mut out = Vec::new();
        for (path, text) in EXAMPLES {
            let mut joined: Vec<String> = Vec::new();
            for line in text.lines() {
                let trimmed = line.trim();
                if let Some(last) = joined.last_mut().filter(|l| l.ends_with('\\')) {
                    last.pop();
                    last.push(' ');
                    last.push_str(trimmed);
                } else {
                    joined.push(trimmed.to_owned());
                }
            }
            for line in joined {
                if line.starts_with('#') {
                    continue;
                }
                // Cut pipelines and process substitutions into stages.
                for stage in line.split(" | ").flat_map(|s| s.split("<(")) {
                    let stage = stage.trim().trim_end_matches(')');
                    if stage.starts_with("kaf ") {
                        out.push((path.to_string(), stage.to_owned()));
                    } else if let Some(i) = stage.find(" | kaf ") {
                        out.push((path.to_string(), stage[i + 3..].to_owned()));
                    }
                }
            }
        }
        out
    }

    #[test]
    fn splitter_handles_quotes() {
        assert_eq!(
            split("a 'b c' \"d\\\"e\" f\\ g"),
            ["a", "b c", "d\"e", "f g"]
        );
    }

    #[test]
    fn every_example_parses() {
        let cmds = example_commands();
        assert!(cmds.len() > 40, "found only {} examples", cmds.len());
        for (path, line) in cmds {
            // Skip the shell-only completion lines (they are not kaf syntax errors).
            let words = split(&line);
            let result = root().try_get_matches_from(words.iter());
            if let Err(e) = result {
                use clap::error::ErrorKind::*;
                assert!(
                    matches!(e.kind(), DisplayHelp | DisplayVersion),
                    "example under {path:?} does not parse: {line}\n{e}"
                );
            }
        }
    }

    #[test]
    fn every_example_belongs_to_a_command() {
        let root = root();
        for (path, _) in EXAMPLES {
            let mut cmd = &root;
            for word in path.split_whitespace() {
                cmd = cmd
                    .find_subcommand(word)
                    .unwrap_or_else(|| panic!("no command {path:?}"));
            }
            assert!(cmd.get_after_help().is_some(), "{path:?}");
        }
    }

    #[test]
    fn positional_arguments_have_help() {
        let root = root();
        for (path, id) in [
            ("topic describe", "topic"),
            ("topic create", "name"),
            ("group describe", "group"),
            ("config use-cluster", "name"),
            ("consume", "topic"),
        ] {
            let mut cmd = &root;
            for word in path.split_whitespace() {
                cmd = cmd.find_subcommand(word).expect("command");
            }
            let arg = cmd
                .get_arguments()
                .find(|a| a.get_id() == id)
                .unwrap_or_else(|| panic!("{path} has no {id}"));
            assert!(arg.get_help().is_some(), "{path} <{id}> lacks help");
        }
    }

    #[test]
    fn deprecated_flags_stay_hidden() {
        let mut root = root();
        let consume = root
            .find_subcommand_mut("consume")
            .expect("consume")
            .render_long_help()
            .to_string();
        assert!(!consume.contains("--raw"), "{consume}");
        let help = root.render_long_help().to_string();
        assert!(!help.contains("noconfirm"), "{help}");
        assert!(!help.contains("generate"), "generate must stay hidden");
    }

    #[test]
    fn dynamic_completion_offers_subcommands() {
        use clap_complete::engine::complete;
        // The cluster completer reads the config the process was started
        // with; here that is the user's, so only the prefix is checked.
        let mut cmd = root();
        let args: Vec<std::ffi::OsString> = ["kaf", "config", "use-cluster", "zz-none"]
            .map(Into::into)
            .to_vec();
        let got = complete(&mut cmd, args, 3, None).expect("complete");
        assert!(got.is_empty(), "{got:?}");

        let mut cmd = root();
        let got = complete(&mut cmd, vec!["kaf".into(), "top".into()], 1, None).expect("complete");
        let names: Vec<String> = got
            .iter()
            .map(|c| c.get_value().to_string_lossy().into_owned())
            .collect();
        assert!(
            names.contains(&"topics".to_owned()) && names.contains(&"topic".to_owned()),
            "{names:?}"
        );
    }
}
