//! kaf 0.2 compatibility suite (RFC 0001 principle 2, RFC 0002 command tree).
//!
//! Every command, alias, flag and argument form of kaf 0.2 (git history,
//! fd9c0ca) is a row of [rows] with its status in kaf 1.0 and a machine check:
//!
//! * [Check::Flags], [Check::Cmd], [Check::Accepts] and [Check::Rejects] run
//!   the binary without a broker;
//! * [Check::Test] names a test in this file that exercises the behavior
//!   against a real broker (KAF_TEST_BROKERS; skipped when unset).
//!
//! tests/fixtures/compat-0.2.md is generated from [rows] (test compat_doc_is_current;
//! regenerate with KAF_UPDATE_COMPAT_DOC=1), and
//! table_covers_the_kaf_0_2_source ties the table to the cobra registrations
//! extracted from the Go source (fixtures/kaf-0.2-cobra.txt), so a flag cannot
//! be forgotten.

use std::collections::BTreeSet;
use std::io::{BufRead, BufReader, Write};
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use serde_json::Value;

// ---------------------------------------------------------------------------
// The table
// ---------------------------------------------------------------------------

#[derive(Clone, Copy, PartialEq, Eq)]
enum Status {
    /// Same behavior.
    Same,
    /// Intentional change; the note says why and what replaces it.
    Changed,
    /// New in kaf 1.0.
    New,
}

impl Status {
    fn symbol(self) -> &'static str {
        match self {
            Status::Same => "=",
            Status::Changed => "Δ",
            Status::New => "+",
        }
    }
}

enum Check {
    /// `kaf PATH --help` lists all of these flags (long, short or alias).
    Flags(&'static str, &'static [&'static str]),
    /// `kaf PATH --help` works (command or alias exists).
    Cmd(&'static str),
    /// The arguments are accepted by the parser (not a usage error), run
    /// against an unreachable broker.
    Accepts(&'static [&'static str]),
    /// The arguments fail and stderr contains every fragment.
    Rejects(&'static [&'static str], &'static [&'static str]),
    /// Behavior test in this file (needs a broker unless noted there).
    Test(&'static str),
}

struct Row {
    area: &'static str,
    cmd: &'static str,
    item: &'static str,
    status: Status,
    note: &'static str,
    checks: Vec<Check>,
}

fn row(
    area: &'static str,
    cmd: &'static str,
    item: &'static str,
    status: Status,
    note: &'static str,
    checks: Vec<Check>,
) -> Row {
    Row {
        area,
        cmd,
        item,
        status,
        note,
        checks,
    }
}

use Check::{Accepts, Cmd, Flags, Rejects, Test};
use Status::{Changed, New, Same};

#[rustfmt::skip]
fn rows() -> Vec<Row> {
    let g = "Global";
    let c = "Config";
    let t = "Topics";
    let gr = "Groups";
    let n = "Nodes";
    let co = "Consume";
    let p = "Produce";
    let q = "Query";
    let sh = "Shell";
    let nw = "New in kaf 1.0";
    vec![
        // ---- global ------------------------------------------------------
        row(g, "kaf", "--config PATH", Same, "Also `KAF_CONFIG`.", vec![Flags("", &["--config"])]),
        row(g, "kaf", "-b, --brokers a:9092,b:9092", Same, "Comma separated or repeated; works without any config. Also `KAF_BROKERS`.", vec![Flags("", &["-b", "--brokers"]), Accepts(&["-b", "a:1,b:2", "topics"]), Test("brokers_flag_without_config")]),
        row(g, "kaf", "--schema-registry URL", Same, "Also `KAF_SCHEMA_REGISTRY`.", vec![Flags("", &["--schema-registry"])]),
        row(g, "kaf", "-v, --verbose", Changed, "0.2 turned on sarama logging; kaf 1.0 logs to stderr through `tracing` (`-v` debug, `-vv` trace; `KAF_LOG` takes a filter).", vec![Flags("", &["-v", "--verbose"]), Accepts(&["-vv", "topics"])]),
        row(g, "kaf", "-c, --cluster NAME", Same, "Temporary current cluster. Also `KAF_CLUSTER`.", vec![Flags("", &["-c", "--cluster"]), Test("config_lifecycle")]),
        row(g, "kaf", "--version", Changed, "Prints `kaf 1.x.y` instead of `VERSION (COMMIT)`; `-V` also works.", vec![Flags("", &["--version"]), Test("version_and_help")]),
        row(g, "kaf", "-h, --help", Same, "", vec![Flags("", &["-h", "--help"])]),
        row(g, "kaf", "config file ~/.kaf/config (all examples/*.yaml)", Same, "kaf 0.2 files are read unchanged; written files stay readable by kaf 0.2 unless new-only keys are used.", vec![Test("config_examples_load"), Test("written_config_is_0_2_shaped"), Test("sasl_config_of_0_2_connects")]),
        // ---- config ------------------------------------------------------
        row(c, "config", "config", Same, "", vec![Cmd("config")]),
        row(c, "config add-cluster", "add-cluster NAME -b BROKERS", Changed, "Gains auth flags (`--security-protocol --sasl-mechanism --username ...`) and runs a connectivity check (`--no-check` skips); an existing name is an error unless `--force`.", vec![Cmd("config add-cluster"), Accepts(&["config", "add-cluster", "x", "-b", "a:1", "--no-check"]), Test("config_lifecycle")]),
        row(c, "config add-cluster", "--broker-version VERSION", Changed, "Accepted and ignored: the protocol version is negotiated (ApiVersions).", vec![Accepts(&["config", "add-cluster", "x", "-b", "a:1", "--broker-version", "2.3.0", "--no-check"])]),
        row(c, "config add-eventhub", "add-eventhub NAME --eh-connstring CONNSTRING", Changed, "The broker comes from the connection string's `Endpoint=sb://HOST/` (0.2 always appended `.servicebus.windows.net`).", vec![Flags("config add-eventhub", &["--eh-connstring"]), Test("config_lifecycle")]),
        row(c, "config use-cluster", "use-cluster NAME", Same, "", vec![Cmd("config use-cluster"), Test("config_lifecycle")]),
        row(c, "config select-cluster", "select-cluster", Same, "Fuzzy picker; lists the clusters when stdout is not a terminal.", vec![Cmd("config select-cluster"), Test("config_lifecycle")]),
        row(c, "config select-cluster", "alias `ls`", Same, "", vec![Cmd("config ls"), Test("config_lifecycle")]),
        row(c, "config get-clusters", "get-clusters [--no-headers]", Same, "Adds AUTH and PROVIDER columns.", vec![Cmd("config get-clusters"), Flags("config get-clusters", &["--no-headers"]), Test("config_lifecycle")]),
        row(c, "config current-context", "current-context", Same, "", vec![Cmd("config current-context"), Test("config_lifecycle")]),
        row(c, "config remove-cluster", "remove-cluster NAME", Changed, "Confirms on a terminal (`-y`/`--noconfirm` skips; refuses without a terminal unless `-y`); also removes the keychain secrets kaf stored.", vec![Cmd("config remove-cluster"), Test("config_lifecycle")]),
        row(c, "config import", "import ccloud", Changed, "Idempotent upsert of cluster `ccloud` (audit S7); 0.2 appended a duplicate on every run. Without an argument kaf 1.0 lists `ccloud|rpk|properties`.", vec![Cmd("config import ccloud"), Test("config_import_ccloud")]),
        // ---- topics ------------------------------------------------------
        row(t, "topics", "topics [--no-headers]", Same, "Adds `-o`, `--internal` and a name filter (glob).", vec![Cmd("topics"), Flags("topics", &["--no-headers"]), Test("topic_lifecycle")]),
        row(t, "topic ls", "topic ls [--no-headers]", Same, "", vec![Cmd("topic ls"), Flags("topic ls", &["--no-headers"]), Test("topic_lifecycle")]),
        row(t, "topic ls", "alias `list`", Same, "", vec![Cmd("topic list")]),
        row(t, "topic describe", "describe TOPIC", Changed, "Adds size, watermarks, record count and consumer groups with lag; `--all-configs` shows defaults too (audit T6).", vec![Cmd("topic describe"), Test("topic_lifecycle")]),
        row(t, "topic create", "create TOPIC -p N -r N", Changed, "`-p`/`-r` default to the broker defaults instead of 1 (works on managed clusters). `--replication-factor` also works.", vec![Flags("topic create", &["-p", "--partitions", "-r", "--replicas"]), Test("topic_lifecycle")]),
        row(t, "topic create", "--compact", Same, "", vec![Flags("topic create", &["--compact"]), Test("topic_lifecycle")]),
        row(t, "topic delete", "delete TOPIC", Changed, "Confirms on a terminal and refuses on a pipe without `-y`/`--yes` (alias `--noconfirm`); accepts several topics and globs with a preview.", vec![Cmd("topic delete"), Accepts(&["topic", "delete", "x", "--noconfirm"]), Test("topic_lifecycle")]),
        row(t, "topic add-config", "add-config TOPIC KEY VALUE", Changed, "IncrementalAlterConfigs SET; 0.2 reset every other config of the topic (audit T1).", vec![Cmd("topic add-config"), Test("topic_lifecycle")]),
        row(t, "topic rm-config", "rm-config TOPIC ATTR1,ATTR2", Changed, "IncrementalAlterConfigs DELETE; 0.2 reset all configs (audit T2).", vec![Cmd("topic rm-config"), Test("topic_lifecycle")]),
        row(t, "topic set-config", "set-config TOPIC \"k=v,k=v\"", Changed, "Values may contain `,` and `=`; also repeatable `k=v` arguments (audit T3).", vec![Cmd("topic set-config"), Test("topic_lifecycle")]),
        row(t, "topic update", "update TOPIC -p N --partition-assignments JSON", Same, "", vec![Flags("topic update", &["-p", "--partitions", "--partition-assignments"]), Test("topic_lifecycle")]),
        row(t, "topic lag", "lag TOPIC", Changed, "Includes groups with committed offsets but no active members; shows state.", vec![Cmd("topic lag"), Test("topic_lifecycle")]),
        // ---- groups ------------------------------------------------------
        row(gr, "groups", "groups [--no-headers]", Changed, "Queries all brokers; column CONSUMERS is now MEMBERS and TYPE was added; `--lag` adds LAG.", vec![Cmd("groups"), Flags("groups", &["--no-headers"]), Test("group_flows")]),
        row(gr, "group ls", "group ls [--no-headers]", Changed, "As `groups`. Alias `list` is new.", vec![Cmd("group ls"), Flags("group ls", &["--no-headers"]), Test("group_flows")]),
        row(gr, "group describe", "describe GROUP [-t TOPIC] [--no-members]", Changed, "An unknown group is an error naming `kaf groups` (0.2 printed an empty group); also describes `consumer` protocol (KIP-848) groups.", vec![Flags("group describe", &["-t", "--topic", "--no-members"]), Test("group_flows")]),
        row(gr, "group delete", "delete [GROUP]", Changed, "The group is required (0.2 sent an empty name without it) and may be repeated; confirms on a terminal; refuses non-empty groups.", vec![Cmd("group delete"), Rejects(&["group", "delete"], &["<GROUP>"]), Test("group_flows")]),
        row(gr, "group delete-offsets", "delete-offsets GROUP -t TOPIC (-p N | --all-partitions | --offset-map JSON)", Same, "A partition selection is required, as in 0.2.", vec![Flags("group delete-offsets", &["-t", "--topic", "-p", "--partition", "--all-partitions", "--offset-map"]), Test("group_flows")]),
        row(gr, "group delete-offsets", "--noconfirm", Same, "Alias of `-y`/`--yes`.", vec![Accepts(&["group", "delete-offsets", "g", "-t", "t", "-p", "0", "--noconfirm"]), Test("group_flows")]),
        row(gr, "group commit", "commit GROUP -t TOPIC --offset X", Changed, "Admin OffsetCommit instead of joining the group; plan preview and `--dry-run`; `--offset` also takes times and `+N`/`-N` shifts; targets outside the log are clamped.", vec![Flags("group commit", &["-t", "--topic", "--offset"]), Test("group_flows")]),
        row(gr, "group commit", "-p N | --all-partitions | --offset-map JSON", Changed, "0.2 defaulted to partition 0 when none was given; kaf 1.0 requires an explicit selection and says so.", vec![Flags("group commit", &["-p", "--partition", "--all-partitions", "--offset-map"]), Rejects(&["group", "commit", "g", "-t", "t", "--offset", "1"], &["--partition", "--all-partitions"]), Test("group_flows")]),
        row(gr, "group commit", "-o OFFSET (short of --offset)", Changed, "kaf 1.0 reserves `-o` for `--output`; on `group commit` a `-o` value that is not an output format is read as the offset, so 0.2 invocations keep working.", vec![Accepts(&["group", "commit", "g", "-t", "t", "-o", "5", "-p", "0", "--dry-run"]), Accepts(&["group", "commit", "g", "-t", "t", "-olatest", "--all-partitions", "--dry-run"]), Test("group_flows")]),
        row(gr, "group commit", "--noconfirm", Same, "Alias of `-y`/`--yes`; without it a pipe is refused, as 0.2's prompt aborted.", vec![Accepts(&["group", "commit", "g", "-t", "t", "--offset", "1", "-p", "0", "--noconfirm"]), Test("group_flows")]),
        row(gr, "group peek", "peek GROUP [-t TOPICS] [-p PARTITIONS] [-B N] [-A N]", Same, "", vec![Flags("group peek", &["-t", "--topics", "-p", "--partitions", "-B", "--before", "-A", "--after"]), Test("group_flows")]),
        // ---- nodes -------------------------------------------------------
        row(n, "nodes", "nodes [--no-headers]", Same, "Adds a RACK column.", vec![Cmd("nodes"), Flags("nodes", &["--no-headers"]), Test("nodes")]),
        row(n, "node ls", "node ls [--no-headers]", Same, "Alias `list` is new.", vec![Cmd("node ls"), Flags("node ls", &["--no-headers"]), Test("nodes")]),
        // ---- consume -----------------------------------------------------
        row(co, "consume", "consume TOPIC", Same, "Reads from the oldest offset and exits at the end unless `-f`.", vec![Cmd("consume"), Test("consume_flags")]),
        row(co, "consume", "--offset oldest|newest|N", Same, "Also earliest/latest, RFC 3339 and relative times. `-1`/`-2` keep meaning newest/oldest (sarama constants).", vec![Flags("consume", &["--offset"]), Test("consume_flags")]),
        row(co, "consume", "--output default|raw|hex|json|json-each-row (--raw)", Same, "`default` is an alias of `pretty`; `--raw` is a hidden alias of `-o raw`. Adds value, jsonl, base64.", vec![Flags("consume", &["-o", "--output"]), Accepts(&["consume", "t", "--raw"]), Test("consume_flags")]),
        row(co, "consume", "-f, --follow", Same, "", vec![Flags("consume", &["-f", "--follow"]), Test("consume_flags")]),
        row(co, "consume", "-n, --tail N", Same, "The last N records per partition (audit C6).", vec![Flags("consume", &["-n", "--tail"]), Test("consume_flags")]),
        row(co, "consume", "--proto-include DIRS --proto-exclude PREFIXES", Same, "Comma separated lists as in 0.2; `--proto-exclude` matches prefixes of file names relative to the include directory, as in 0.2; compiled in-process, protoc is not needed.", vec![Flags("consume", &["--proto-include", "--proto-exclude"]), Test("proto_and_msgpack")]),
        row(co, "consume", "--proto-type T --key-proto-type T", Same, "", vec![Flags("consume", &["--proto-type", "--key-proto-type"]), Test("proto_and_msgpack")]),
        row(co, "consume", "--decode-msgpack", Same, "Alias of `--value-format msgpack`.", vec![Flags("consume", &["--decode-msgpack"]), Test("proto_and_msgpack")]),
        row(co, "consume", "-p, --partitions P,P", Same, "", vec![Flags("consume", &["-p", "--partitions"]), Test("consume_flags")]),
        row(co, "consume", "-l, --limit-messages N", Same, "Per partition, as in 0.2 (`-l 0` is unlimited, the 0.2 default); `--max-messages` caps the total (`--max-messages 0` prints nothing and exits at once).", vec![Flags("consume", &["-l", "--limit-messages"]), Test("consume_flags")]),
        row(co, "consume", "-g, --group G / --commit", Changed, "Without `-f` a group consumer stops at the end of the partitions like a plain one (0.2 never returned).", vec![Flags("consume", &["-g", "--group", "--commit"]), Test("consume_flags")]),
        row(co, "consume", "--header KEY:VALUE[,KEY:VALUE]", Changed, "A record matches when every filter matches one of its headers. 0.2 required every header of the record to be one of the filters, so a record with an extra header never matched. A comma starts a new filter only before `KEY:`, so values may contain commas.", vec![Flags("consume", &["--header"]), Test("consume_flags")]),
        row(co, "consume", "--read-committed", Same, "", vec![Flags("consume", &["--read-committed"]), Test("consume_flags")]),
        // ---- produce -----------------------------------------------------
        row(p, "produce", "produce TOPIC (stdin, one record per line)", Changed, "The `Sent record to partition P at offset O.` line goes to stderr and only on a terminal (stdout is data); on a pipe produce is silent.", vec![Cmd("produce"), Test("produce_flags")]),
        row(p, "produce", "-k, --key K / --raw-key", Changed, "The default is a null key (0.2: the empty string). `--raw-key` accepts padded and unpadded base64.", vec![Flags("produce", &["-k", "--key", "--raw-key"]), Test("produce_flags")]),
        row(p, "produce", "-H, --header K:V", Same, "Repeatable; replaces headers from `--input json-each-row`.", vec![Flags("produce", &["-H", "--header"]), Test("produce_flags")]),
        row(p, "produce", "-n, --repeat N", Same, "", vec![Flags("produce", &["-n", "--repeat"]), Test("produce_flags")]),
        row(p, "produce", "--proto-include/--proto-exclude/--proto-type/--key-proto-type", Same, "", vec![Flags("produce", &["--proto-include", "--proto-exclude", "--proto-type", "--key-proto-type"]), Test("proto_and_msgpack")]),
        row(p, "produce", "--partitioner jvm|rand|rr|hash", Changed, "`jvm`/`rand`/`rr` work; `hash` is the sarama FNV-1a partitioner (also `sarama`). The default is the Java partitioner with a null key (0.2: sarama hash of the empty key, so keyless records all went to one partition, audit P1).", vec![Flags("produce", &["--partitioner"]), Test("produce_flags")]),
        row(p, "produce", "--timestamp T", Changed, "RFC 3339 as in 0.2, also epoch ms and relative times; an unparsable value is an error (0.2 silently used the current time).", vec![Flags("produce", &["--timestamp"]), Test("produce_flags")]),
        row(p, "produce", "-p, --partition N", Same, "", vec![Flags("produce", &["-p", "--partition"]), Test("produce_flags")]),
        row(p, "produce", "--avro-schema-id N / --avro-key-schema-id N", Same, "Equal to `--value-schema id:N` / `--key-schema id:N`.", vec![Flags("produce", &["--avro-schema-id", "--avro-key-schema-id"]), Test("avro_schema_ids")]),
        row(p, "produce", "--input-mode line|full", Same, "", vec![Flags("produce", &["--input-mode"]), Test("produce_flags")]),
        row(p, "produce", "--input default|hex|json-each-row", Same, "`default` and `json-each-row` are aliases of `lines` and `jsonl`; adds base64.", vec![Flags("produce", &["--input"]), Test("produce_flags")]),
        row(p, "produce", "--line-length-limit N", Same, "", vec![Flags("produce", &["--line-length-limit"]), Test("produce_flags")]),
        row(p, "produce", "--template", Changed, "MiniJinja instead of Go text/template + sprig: `{{ i }}` for `{{ .i }}`, `uuid()`, `now()`, `rand_int(a, b)`. A Go-style template fails with a hint naming the replacement.", vec![Flags("produce", &["--template"]), Test("produce_flags")]),
        // ---- query -------------------------------------------------------
        row(q, "query", "query TOPIC -k KEY", Changed, "Reads only the key's partition (`--all-partitions` for 0.2's full scan); `--key` is required (0.2 searched for the empty key without it).", vec![Cmd("query"), Flags("query", &["-k", "--key"]), Rejects(&["query", "t"], &["--key"]), Test("query_flags")]),
        row(q, "query", "--grep REGEX", Same, "", vec![Flags("query", &["--grep"]), Test("query_flags")]),
        row(q, "query", "--proto-include/--proto-exclude/--proto-type/--key-proto-type", Same, "As `consume`.", vec![Flags("query", &["--proto-include", "--proto-exclude", "--proto-type", "--key-proto-type"])]),
        // ---- completion --------------------------------------------------
        row(sh, "completion", "completion bash|zsh|fish|powershell", Same, "Also elvish; completes clusters, topics and groups.", vec![Cmd("completion"), Accepts(&["completion", "bash"]), Accepts(&["completion", "zsh"]), Accepts(&["completion", "fish"]), Accepts(&["completion", "powershell"]), Test("completion_scripts")]),
        // ---- new ---------------------------------------------------------
        row(nw, "doctor", "doctor", New, "Step-by-step connectivity diagnosis (RFC 0002).", vec![Cmd("doctor")]),
        row(nw, "ui", "ui", New, "Terminal UI (RFC 0003).", vec![Cmd("ui")]),
        row(nw, "mcp", "mcp", New, "MCP server for AI agents (RFC 0004).", vec![Cmd("mcp")]),
        row(nw, "k8s", "k8s ls", New, "Kubernetes discovery (RFC 0007).", vec![Cmd("k8s ls")]),
        row(nw, "schemas", "schemas, schema ...", New, "Schema Registry management (RFC 0005).", vec![Cmd("schemas"), Cmd("schema ls")]),
        row(nw, "topic truncate", "topic truncate, partition-for, partition-check", New, "DeleteRecords with a plan; RFC 0006 partition tools.", vec![Cmd("topic truncate"), Cmd("topic partition-for"), Cmd("topic partition-check")]),
        row(nw, "config", "config add, edit, view", New, "Onboarding wizard, editor and redacted view.", vec![Cmd("config add"), Cmd("config edit"), Cmd("config view")]),
        row(nw, "clusters", "clusters [ls], discover, import, add, edit, rename, remove, use, sync", New, "Cluster management (RFC 0011). `clusters add`, `use` and `remove` run the code of `config add`/`add-cluster`, `use-cluster` and `remove-cluster`, which stay.", vec![Cmd("clusters"), Cmd("clusters ls"), Cmd("clusters discover"), Cmd("clusters import"), Cmd("clusters add"), Cmd("clusters edit"), Cmd("clusters rename"), Cmd("clusters remove"), Cmd("clusters use"), Cmd("clusters sync"), Test("clusters_aliases")]),
        row(nw, "provider", "provider ls, add k8s, status, edit, remove", New, "Cluster providers (RFC 0011); a kube context acts as one without setup. `remove` confirms like `remove-cluster`.", vec![Cmd("provider ls"), Cmd("provider add k8s"), Cmd("provider status"), Cmd("provider edit"), Cmd("provider remove")]),
        row(nw, "kaf", "--via, --kube-context, --kube-namespace, --no-headers, --color, -o/--output, -y/--yes", New, "Global flags (RFC 0002); `--no-headers` was per command in 0.2.", vec![Flags("", &["--via", "--kube-context", "--kube-namespace", "--no-headers", "--color", "-o", "-y"])]),
    ]
}

/// The README examples of kaf 0.2, verbatim (topic, group and broker names are
/// replaced by unique ones when run). `needs_yes`: kaf 0.2 prompted for
/// confirmation; without a terminal both versions refuse, so the example is run
/// as written (must refuse and change nothing) and again with `--noconfirm`.
struct Example {
    command: &'static str,
    needs_yes: bool,
}

#[rustfmt::skip]
const README: &[Example] = &[
    Example { command: "kaf --version", needs_yes: false },
    Example { command: "kaf config add-cluster local -b localhost:9092", needs_yes: false },
    Example { command: "kaf config select-cluster", needs_yes: false },
    Example { command: "kaf node ls", needs_yes: false },
    Example { command: "kaf topics", needs_yes: false },
    Example { command: "kaf topic describe mqtt.messages.incoming", needs_yes: false },
    Example { command: "kaf groups", needs_yes: false },
    Example { command: "kaf group describe dispatcher", needs_yes: false },
    Example { command: "echo test | kaf produce mqtt.messages.incoming", needs_yes: false },
    Example { command: "echo {\"data\":1} | kaf produce mqtt.messages.incoming --key 1 --header h1:hv1", needs_yes: false },
    Example { command: "kaf consume mqtt.messages.incoming --output json-each-row", needs_yes: false },
    Example { command: "echo '{\"topic\":\"mqtt.messages.incoming\",\"partition\":0,\"offset\":0,\"timestamp\":\"2025-07-04T12:53:46.841+02:00\",\"headers\":[{\"key\":\"h1\",\"value\":\"hv1\"}],\"key\":\"1\",\"payload\":\"{data:1}\"}' | kaf produce mqtt.messages.incoming --input json-each-row", needs_yes: false },
    Example { command: "kaf consume topic-a --output json-each-row -f | kaf produce topic-b --input json-each-row", needs_yes: false },
    Example { command: "kaf consume mqtt.messages.incoming --header h1:hv1", needs_yes: false },
    Example { command: "kaf group commit dispatcher -t mqtt.messages.incoming --offset latest --all-partitions", needs_yes: true },
    Example { command: "kaf group commit dispatcher -t mqtt.messages.incoming --offset oldest --all-partitions", needs_yes: true },
    Example { command: "kaf group commit dispatcher -t mqtt.messages.incoming --offset 1001 --partition 0", needs_yes: true },
    Example { command: "kaf completion bash", needs_yes: false },
    Example { command: "kaf completion zsh", needs_yes: false },
    Example { command: "kaf completion fish", needs_yes: false },
    Example { command: "kaf completion powershell", needs_yes: false },
];

// ---------------------------------------------------------------------------
// Running the binary
// ---------------------------------------------------------------------------

fn kaf_bin() -> String {
    std::env::var("KAF_TEST_BIN").unwrap_or_else(|_| env!("CARGO_BIN_EXE_kaf").to_string())
}

fn unique(name: &str) -> String {
    let n = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or_default();
    format!("parity-{name}-{n}")
}

struct Run {
    code: Option<i32>,
    out: String,
    err: String,
}

impl Run {
    fn ok(&self) -> bool {
        self.code == Some(0)
    }
}

/// An isolated HOME and config file; optionally a broker.
struct Sandbox {
    dir: tempfile::TempDir,
    brokers: Option<String>,
}

impl Sandbox {
    fn new(brokers: Option<String>) -> Self {
        let dir = tempfile::tempdir().expect("tempdir");
        std::fs::write(dir.path().join("config"), "clusters: []\n").expect("config");
        Self { dir, brokers }
    }

    fn config(&self) -> PathBuf {
        self.dir.path().join("config")
    }

    fn isolate(&self, c: &mut Command) {
        c.env("HOME", self.dir.path())
            .env("XDG_CONFIG_HOME", self.dir.path())
            .env("KAF_CONFIG", self.config())
            .env("NO_COLOR", "1")
            .env("TZ", "UTC")
            .env_remove("KAF_BROKERS")
            .env_remove("KAF_CLUSTER")
            .env_remove("KAF_SCHEMA_REGISTRY")
            .env_remove("KAF_VIA")
            .env_remove("KAF_LOG")
            .env_remove("KAF_TIMEOUT");
    }

    fn command(&self, args: &[&str]) -> Command {
        let mut c = Command::new(kaf_bin());
        c.args(args);
        self.isolate(&mut c);
        c
    }

    /// Runs kaf with `stdin` as input.
    fn run(&self, args: &[&str], stdin: &[u8]) -> Run {
        run_command(self.command(args), stdin)
    }

    /// Runs kaf against the test broker (`-b`).
    fn kaf(&self, args: &[&str], stdin: &[u8]) -> Run {
        let brokers = self.brokers.as_deref().unwrap_or("127.0.0.1:1");
        let mut all = vec!["-b", brokers];
        all.extend_from_slice(args);
        self.run(&all, stdin)
    }

    /// Like [Self::kaf], failing the test unless kaf succeeds.
    fn ok(&self, args: &[&str], stdin: &[u8]) -> String {
        let r = self.kaf(args, stdin);
        assert!(r.ok(), "kaf {args:?} failed ({:?}): {}", r.code, r.err);
        r.out
    }
}

fn run_command(mut c: Command, stdin: &[u8]) -> Run {
    let mut child = c
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn kaf");
    let mut sin = child.stdin.take().expect("stdin");
    let input = stdin.to_vec();
    let writer = std::thread::spawn(move || {
        let _ = sin.write_all(&input);
    });
    let out = child.wait_with_output().expect("wait");
    let _ = writer.join();
    Run {
        code: out.status.code(),
        out: String::from_utf8_lossy(&out.stdout).into_owned(),
        err: String::from_utf8_lossy(&out.stderr).into_owned(),
    }
}

fn broker_env() -> Option<String> {
    match std::env::var("KAF_TEST_BROKERS") {
        Ok(b) if !b.is_empty() => Some(b),
        _ => {
            eprintln!("KAF_TEST_BROKERS not set; skipping broker test");
            None
        }
    }
}

/// Options and aliases listed by `kaf PATH --help`.
fn help_flags(path: &str) -> BTreeSet<String> {
    let sb = Sandbox::new(None);
    let mut args: Vec<&str> = path.split_whitespace().collect();
    args.push("--help");
    let r = sb.run(&args, b"");
    assert!(r.ok(), "kaf {path} --help failed: {}", r.err);
    let mut flags = BTreeSet::new();
    for line in r.out.lines() {
        let t = line.trim_start();
        if line.starts_with(' ') && t.starts_with('-') {
            let first = t.split("  ").next().unwrap_or_default();
            for tok in first.split([' ', ',']) {
                if tok.starts_with('-') {
                    flags.insert(tok.trim_end_matches("...").to_string());
                }
            }
        }
        let mut rest = line;
        while let Some(i) = rest.find("[alias: ") {
            let tail = &rest[i + 8..];
            let end = tail.find(']').unwrap_or(tail.len());
            for tok in tail[..end].split([' ', ',']) {
                if tok.starts_with('-') {
                    flags.insert(tok.to_string());
                }
            }
            rest = &tail[end..];
        }
    }
    flags
}

fn is_usage_error(r: &Run) -> bool {
    r.code == Some(2)
        || r.err.contains("unexpected argument")
        || r.err.contains("unrecognized")
        || r.err.contains("invalid value")
}

fn check(c: &Check) -> Result<(), String> {
    match c {
        Flags(path, flags) => {
            let have = help_flags(path);
            let missing: Vec<&&str> = flags.iter().filter(|f| !have.contains(**f)).collect();
            if missing.is_empty() {
                Ok(())
            } else {
                Err(format!("kaf {path} --help does not list {missing:?}"))
            }
        }
        Cmd(path) => {
            let sb = Sandbox::new(None);
            let mut args: Vec<&str> = path.split_whitespace().collect();
            args.push("--help");
            let r = sb.run(&args, b"");
            if r.ok() && r.out.contains("Usage:") {
                Ok(())
            } else {
                Err(format!("kaf {path} --help failed: {}", r.err))
            }
        }
        Accepts(args) => {
            let sb = Sandbox::new(None);
            let r = if matches!(args[0], "config" | "completion") || args.contains(&"--version") {
                sb.run(args, b"")
            } else {
                sb.kaf(args, b"")
            };
            if is_usage_error(&r) {
                Err(format!("kaf {args:?} is rejected by the parser: {}", r.err))
            } else {
                Ok(())
            }
        }
        Rejects(args, fragments) => {
            let sb = Sandbox::new(None);
            let r = sb.kaf(args, b"");
            if r.ok() {
                return Err(format!("kaf {args:?} should fail"));
            }
            match fragments.iter().find(|f| !r.err.contains(**f)) {
                None => Ok(()),
                Some(f) => Err(format!("kaf {args:?}: stderr lacks {f:?}: {}", r.err)),
            }
        }
        Test(name) => {
            let src = include_str!("compat_0_2.rs");
            if src.contains(&format!("fn {name}(")) {
                Ok(())
            } else {
                Err(format!("no test fn {name} in compat_0_2.rs"))
            }
        }
    }
}

#[test]
fn every_row_is_checked() {
    let mut failures = Vec::new();
    for r in rows() {
        for c in &r.checks {
            if let Err(e) = check(c) {
                failures.push(format!("[{} / {}] {e}", r.cmd, r.item));
            }
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

// ---------------------------------------------------------------------------
// The table is complete and the document is generated from it
// ---------------------------------------------------------------------------

/// Maps the Go variables of fixtures/kaf-0.2-cobra.txt to command paths.
fn go_command(var: &str) -> Option<&'static str> {
    Some(match var {
        "rootCmd" => "",
        "consumeCmd" => "consume",
        "produceCmd" => "produce",
        "queryCmd" => "query",
        "createTopicCmd" => "topic create",
        "lsTopicsCmd" => "topic ls",
        "topicsCmd" => "topics",
        "updateTopicCmd" => "topic update",
        "groupLsCmd" => "group ls",
        "groupsCmd" => "groups",
        "groupPeekCmd" => "group peek",
        "groupDescribeCmd" => "group describe",
        "groupDeleteOffsetsCmd" => "group delete-offsets",
        "res" => "group commit",
        "nodeLsCommand" => "node ls",
        "configLsCmd" => "config get-clusters",
        "configAddEventhub" => "config add-eventhub",
        "configAddClusterCmd" => "config add-cluster",
        _ => return None,
    })
}

#[test]
fn table_covers_the_kaf_0_2_source() {
    let fixture = include_str!("fixtures/kaf-0.2-cobra.txt");
    let re = regex::Regex::new(
        r#"(\w+)\.(?:Persistent)?Flags\(\)\.(\w+)\(&?\w+,\s*"([\w-]+)"(?:,\s*"(\w?)")?"#,
    )
    .expect("regex");
    // (command, flag) pairs that rows exercise, and the words of all commands.
    let mut covered: BTreeSet<(String, String)> = BTreeSet::new();
    let mut words: BTreeSet<String> = BTreeSet::new();
    for r in rows() {
        let path = r.cmd.replace("kaf", "");
        for c in &r.checks {
            match c {
                Flags(path, flags) => {
                    for f in *flags {
                        covered.insert((path.to_string(), f.to_string()));
                    }
                }
                Accepts(args) | Rejects(args, _) => {
                    for a in args.iter().filter(|a| a.starts_with('-')) {
                        covered.insert((path.clone(), a.to_string()));
                        if a.len() > 2 && !a.starts_with("--") {
                            covered.insert((path.clone(), a[..2].to_string()));
                        }
                    }
                }
                Cmd(_) | Test(_) => {}
            }
        }
        words.extend(r.cmd.split_whitespace().map(str::to_string));
    }
    let mut missing = Vec::new();
    for line in fixture.lines().filter(|l| !l.starts_with('#')) {
        if let Some(c) = re.captures(line) {
            let Some(path) = go_command(&c[1]) else {
                missing.push(format!("unmapped Go command variable {}: {line}", &c[1]));
                continue;
            };
            let has = |f: &str| covered.contains(&(path.to_string(), f.to_string()));
            let flag = format!("--{}", &c[3]);
            if !has(&flag) {
                missing.push(format!("kaf {path}: {flag} has no row"));
            }
            if c[2].ends_with("VarP")
                && let Some(short) = c.get(4).map(|m| m.as_str()).filter(|s| !s.is_empty())
            {
                let short = format!("-{short}");
                if !has(&short) {
                    missing.push(format!("kaf {path}: {short} has no row"));
                }
            }
        } else if let Some(i) = line.find("Use:") {
            let word = line[i + 4..]
                .trim()
                .trim_matches(['"', ','])
                .split_whitespace()
                .next()
                .unwrap_or_default();
            if !word.is_empty() && !words.contains(word) {
                missing.push(format!("command {word:?} has no row"));
            }
        }
    }
    assert!(missing.is_empty(), "{}", missing.join("\n"));
}

/// What happens to a README example when kaf 1.0 runs it in a script.
fn example_note(e: &Example) -> &'static str {
    let c = e.command;
    if e.needs_yes {
        "refused (needs confirmation, as 0.2's prompt aborts without a terminal); works with `--noconfirm`"
    } else if c.contains("group describe") {
        "works for an existing group; an unknown group is an error naming `kaf groups`"
    } else if c.contains("--version") {
        "prints `kaf 1.x.y`"
    } else if c.contains("select-cluster") {
        "lists the clusters (a picker on a terminal)"
    } else if c.contains("produce") && !c.contains("-f |") {
        "works; the `Sent record ...` line goes to stderr, on a terminal only"
    } else {
        "works as written"
    }
}

fn render_doc() -> String {
    let mut s = String::new();
    s.push_str(
        "# kaf 0.2 → kaf 1.0 compatibility\n\n\
<!-- Generated by crates/kaf-cli/tests/compat_0_2.rs (test compat_doc_is_current); do not edit. \
Change the table there and run:\n\
KAF_UPDATE_COMPAT_DOC=1 cargo test -p kaf --test compat_0_2 compat_doc_is_current -->\n\n\
Every command, alias, flag and argument form of kaf 0.2 (the Go source at commit fd9c0ca) and what \
it does in kaf 1.0. Each row is checked by the executable suite in \
`crates/kaf-cli/tests/compat_0_2.rs` (RFC 0001 principle 2, RFC 0002 command tree); the suite \
also fails when a flag registered in the 0.2 source has no row.\n\n\
Legend: **=** same behavior, **Δ** intentional change (the reason is in the notes; where kaf 1.0 rejects \
a 0.2 form, the error names the replacement), **+** new in kaf 1.0.\n\n\
Checked by: `help` the flag or command is listed by `--help`; `accepts` the invocation parses; `rejects` it \
fails with the documented message; a test name is a behavior test against a broker (`KAF_TEST_BROKERS`).\n\n\
Dropped without a replacement: sarama logging (`-v` is now kaf's own debug log), the Go `text/template` \
function set of `produce --template` (MiniJinja has its own), `--broker-version` (ignored).\n",
    );
    let mut areas: Vec<&str> = Vec::new();
    let all = rows();
    for r in &all {
        if !areas.contains(&r.area) {
            areas.push(r.area);
        }
    }
    let esc = |t: &str| t.replace('|', "\\|");
    for area in areas {
        s.push_str(&format!(
            "\n## {area}\n\n| Command | kaf 0.2 | | Notes | Checked by |\n|---|---|---|---|---|\n"
        ));
        for r in all.iter().filter(|r| r.area == area) {
            let mut by: Vec<String> = Vec::new();
            for c in &r.checks {
                let t = match c {
                    Flags(..) | Cmd(_) => "help".to_string(),
                    Accepts(_) => "accepts".to_string(),
                    Rejects(..) => "rejects".to_string(),
                    Test(n) => format!("`{n}`"),
                };
                if !by.contains(&t) {
                    by.push(t);
                }
            }
            let item = if r.item.contains('`') {
                r.item.to_string()
            } else {
                format!("`{}`", r.item)
            };
            s.push_str(&format!(
                "| `{}` | {} | {} | {} | {} |\n",
                esc(r.cmd),
                esc(&item),
                r.status.symbol(),
                esc(r.note),
                by.join(", ")
            ));
        }
    }
    s.push_str(
        "\n## README examples of kaf 0.2\n\nRun verbatim by `readme_examples` (topic, group and broker \
names are replaced by unique ones). The `group commit` examples ask for confirmation; as with 0.2's \
prompt, kaf 1.0 refuses without a terminal, so the suite also runs them with `--noconfirm`.\n\n\
| Example | In kaf 1.0, without a terminal |\n|---|---|\n",
    );
    for e in README {
        s.push_str(&format!("| `{}` | {} |\n", esc(e.command), example_note(e)));
    }
    s.push_str(
        "\n## Differences that are not flags\n\n\
- **Output**: table columns are stable (new ones are appended; `groups`: CONSUMERS is now MEMBERS); \
`consume -o json-each-row` keeps the 0.2 schema (RFC 0002, RFC 0009). Diagnostics and the produce summary go to stderr.\n\
- **Exit codes**: exit 0 on success, 1 for general failures, 2 for usage errors, 3 not found, 4 authentication or authorization failure, 5 partial failure (0.2 printed errors to stdout and exited 1 for everything).\n\
- **Confirmations**: destructive commands confirm on a terminal and never run on a pipe without `-y` \
(0.2: `topic delete` and `group delete` never asked).\n\
- **json-each-row**: a record without a key has `\"key\":null` (0.2 wrote `\"\"`); `produce --input json-each-row` reads both.\n\
- **Config**: 0.2 files load unchanged (every `examples/*.yaml` of 0.2 is part of the suite).\n",
    );
    s
}

#[test]
fn compat_doc_is_current() {
    let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/compat-0.2.md");
    let want = render_doc();
    if std::env::var_os("KAF_UPDATE_COMPAT_DOC").is_some() {
        std::fs::write(&path, &want).expect("write tests/fixtures/compat-0.2.md");
        return;
    }
    let have = std::fs::read_to_string(&path).unwrap_or_default();
    assert!(
        have == want,
        "tests/fixtures/compat-0.2.md is out of date; regenerate with \
         KAF_UPDATE_COMPAT_DOC=1 cargo test -p kaf --test compat_0_2 compat_doc_is_current"
    );
}

// ---------------------------------------------------------------------------
// Behavior against a real broker
// ---------------------------------------------------------------------------

fn lines(s: &str) -> Vec<String> {
    s.lines().map(str::to_string).collect()
}

fn json_rows(out: &str) -> Vec<Value> {
    out.lines()
        .map(|l| serde_json::from_str(l).unwrap_or_else(|e| panic!("not JSON ({e}): {l}")))
        .collect()
}

fn s(v: &Value, key: &str) -> String {
    v[key].as_str().unwrap_or_default().to_string()
}

/// Deletes what a test created, also when it panics.
struct Guard<'a> {
    sb: &'a Sandbox,
    topics: Vec<String>,
    groups: Vec<String>,
}

impl<'a> Guard<'a> {
    fn new(sb: &'a Sandbox) -> Self {
        Self {
            sb,
            topics: Vec::new(),
            groups: Vec::new(),
        }
    }

    fn topic(&mut self, name: &str, partitions: u32) -> String {
        let t = unique(name);
        self.sb.ok(
            &[
                "topic",
                "create",
                &t,
                "-p",
                &partitions.to_string(),
                "-r",
                "1",
            ],
            b"",
        );
        self.topics.push(t.clone());
        t
    }

    fn group(&mut self, name: &str) -> String {
        let g = unique(name);
        self.groups.push(g.clone());
        g
    }
}

impl Drop for Guard<'_> {
    fn drop(&mut self) {
        for g in &self.groups {
            let _ = self.sb.kaf(&["group", "delete", g, "-y"], b"");
        }
        for t in &self.topics {
            let _ = self.sb.kaf(&["topic", "delete", t, "-y"], b"");
        }
    }
}

/// Partition count of `topic` from the `topics` table.
fn partitions_of(sb: &Sandbox, topic: &str) -> u32 {
    let out = sb.ok(&["topics", "--no-headers", topic], b"");
    out.lines()
        .find(|l| l.split_whitespace().next() == Some(topic))
        .and_then(|l| l.split_whitespace().nth(1))
        .and_then(|n| n.parse().ok())
        .unwrap_or_else(|| panic!("{topic} not in topics: {out}"))
}

#[test]
fn version_and_help() {
    let sb = Sandbox::new(None);
    assert_eq!(env!("CARGO_PKG_VERSION_MAJOR"), "1");
    for flag in ["--version", "-V"] {
        let v = sb.run(&[flag], b"");
        assert!(v.ok(), "{flag}: {}", v.err);
        assert_eq!(v.out.trim_end(), concat!("kaf ", env!("CARGO_PKG_VERSION")));
    }
    let h = sb.run(&["--help"], b"");
    for c in [
        "config",
        "nodes",
        "topics",
        "groups",
        "consume",
        "produce",
        "query",
        "completion",
    ] {
        assert!(h.out.contains(c), "--help lacks {c}");
    }
}

#[test]
fn brokers_flag_without_config() {
    let Some(b) = broker_env() else { return };
    let sb = Sandbox::new(Some(b.clone()));
    let out = sb.ok(&["topics"], b"");
    assert!(
        out.lines().next().unwrap_or_default().contains("NAME"),
        "{out}"
    );
    // a comma separated list, as kaf 0.2's StringSlice
    let both = format!("{b},{b}");
    let r = sb.run(&["-b", &both, "nodes"], b"");
    assert!(r.ok(), "{}", r.err);
}

#[test]
fn config_lifecycle() {
    let sb = Sandbox::new(None);
    let ok = |args: &[&str]| {
        let r = sb.run(args, b"");
        assert!(r.ok(), "kaf {args:?}: {}", r.err);
        r.out
    };
    ok(&[
        "config",
        "add-cluster",
        "one",
        "-b",
        "one.invalid:9092",
        "--no-check",
    ]);
    ok(&[
        "config",
        "add-cluster",
        "two",
        "-b",
        "two.invalid:9092,two2.invalid:9092",
        "--no-check",
    ]);
    // the first cluster becomes current, a later one only with --use-it (0.2)
    assert_eq!(ok(&["config", "current-context"]).trim(), "one");
    let all = ok(&["config", "get-clusters"]);
    assert!(
        all.lines().next().unwrap_or_default().contains("NAME"),
        "{all}"
    );
    assert!(
        all.contains("one.invalid:9092") && all.contains("two2.invalid:9092"),
        "{all}"
    );
    let nh = ok(&["config", "get-clusters", "--no-headers"]);
    assert!(!nh.contains("NAME") && nh.contains("two"), "{nh}");
    // select-cluster (and its alias ls) lists clusters when not on a terminal
    for sub in ["select-cluster", "ls"] {
        let l = ok(&["config", sub]);
        assert!(l.contains("one") && l.contains("two"), "{sub}: {l}");
    }
    ok(&["config", "use-cluster", "two"]);
    assert_eq!(ok(&["config", "current-context"]).trim(), "two");
    // -c selects another cluster for one invocation; the config is unchanged
    let r = sb.run(&["-c", "one", "topics"], b"");
    assert!(!r.ok() && r.err.contains("one.invalid"), "{}", r.err);
    assert_eq!(ok(&["config", "current-context"]).trim(), "two");
    let r = sb.run(&["-c", "nope", "topics"], b"");
    assert!(
        !r.ok() && r.err.contains("nope") && r.err.contains("config get-clusters"),
        "{}",
        r.err
    );
    // Event Hubs: the broker comes from the connection string
    ok(&[
        "config",
        "add-eventhub",
        "eh",
        "--no-check",
        "--eh-connstring",
        "Endpoint=sb://ns.servicebus.windows.net/;SharedAccessKeyName=k;SharedAccessKey=v",
    ]);
    assert!(ok(&["config", "get-clusters"]).contains("ns.servicebus.windows.net:9093"));
    // Destructive: without a terminal it needs -y (kaf 0.2's --noconfirm is an
    // alias) and changes nothing otherwise.
    let r = sb.run(&["config", "remove-cluster", "one"], b"");
    assert!(!r.ok() && r.err.contains("confirmation"), "{}", r.err);
    assert!(ok(&["config", "get-clusters"]).contains("one.invalid"));
    let r = sb.run(&["config", "remove-cluster", "nope", "-y"], b"");
    assert!(!r.ok() && r.err.contains("nope"), "{}", r.err);
    ok(&["config", "remove-cluster", "--noconfirm", "one"]);
    assert!(!ok(&["config", "get-clusters"]).contains("one.invalid"));
    let r = sb.run(&["config", "use-cluster", "one"], b"");
    assert!(!r.ok() && r.err.contains("one"), "{}", r.err);
}

/// RFC 0011 "Compatibility": the `config` spellings and their `clusters`
/// equivalents produce the same config and the same messages.
#[test]
fn clusters_aliases() {
    let old = Sandbox::new(None);
    let new = Sandbox::new(None);
    let same = |a: &[&str], b: &[&str]| {
        let (ra, rb) = (old.run(a, b""), new.run(b, b""));
        assert_eq!(
            (ra.code, &ra.out, &ra.err),
            (rb.code, &rb.out, &rb.err),
            "{a:?} vs {b:?}"
        );
        let read = |sb: &Sandbox| std::fs::read_to_string(sb.config()).unwrap_or_default();
        assert_eq!(read(&old), read(&new), "{a:?} vs {b:?}");
        ra
    };
    let r = same(
        &[
            "config",
            "add-cluster",
            "one",
            "-b",
            "one.invalid:9092",
            "--no-check",
        ],
        &[
            "clusters",
            "add",
            "one",
            "-b",
            "one.invalid:9092",
            "--no-check",
        ],
    );
    assert!(
        r.ok() && r.err.contains("Added cluster \"one\" and made it current."),
        "{}",
        r.err
    );
    same(
        &[
            "config",
            "add-cluster",
            "two",
            "-b",
            "two.invalid:9092",
            "--no-check",
            "--use-it",
        ],
        &[
            "clusters",
            "add",
            "two",
            "-b",
            "two.invalid:9092",
            "--no-check",
            "--use-it",
        ],
    );
    let r = same(
        &["config", "add-cluster", "two", "-b", "x:1", "--no-check"],
        &["clusters", "add", "two", "-b", "x:1", "--no-check"],
    );
    assert!(!r.ok() && r.err.contains("already exists"), "{}", r.err);
    same(
        &["config", "use-cluster", "one"],
        &["clusters", "use", "one"],
    );
    same(
        &["config", "use-cluster", "nope"],
        &["clusters", "use", "nope"],
    );
    let r = same(
        &["config", "remove-cluster", "two"],
        &["clusters", "remove", "two"],
    );
    assert!(!r.ok() && r.err.contains("confirmation"), "{}", r.err);
    same(
        &["config", "remove-cluster", "two", "--noconfirm"],
        &["clusters", "remove", "two", "-y"],
    );
    same(
        &["config", "remove-cluster", "two", "-y"],
        &["clusters", "rm", "two", "-y"],
    );
    same(
        &["config", "add-cluster", "three", "-b", "x:1", "--no-check"],
        &["clusters", "add", "three", "-b", "x:1", "--no-check"],
    );
    let r = same(
        &["config", "remove-cluster", "three", "-y"],
        &["clusters", "rm", "three", "-y"],
    );
    assert!(
        r.ok() && r.err.contains("Removed cluster \"three\""),
        "{}",
        r.err
    );
    let r = same(&["config", "add"], &["clusters", "add"]);
    assert!(!r.ok() && r.err.contains("needs a terminal"), "{}", r.err);

    let names = |out: &str| -> Vec<String> {
        serde_json::from_str::<Vec<Value>>(out)
            .expect("json")
            .iter()
            .map(|r| s(r, "name"))
            .collect()
    };
    let listed = new.run(&["clusters", "-o", "json"], b"");
    let got = old.run(&["config", "get-clusters", "-o", "json"], b"");
    assert_eq!(names(&listed.out), names(&got.out));
    assert_eq!(new.run(&["clusters", "ls", "-o", "name"], b"").out, "one\n");
    // `config ls` / `select-cluster` list off a terminal, like `clusters`.
    for sub in ["ls", "select-cluster"] {
        let r = old.run(&["config", sub, "-o", "json"], b"");
        assert_eq!(names(&r.out), names(&listed.out), "config {sub}");
    }
    // `config add generic` and `clusters add NAME -b` save the same brokers and auth.
    let g = old.run(
        &[
            "config",
            "add",
            "generic",
            "g",
            "--bootstrap",
            "g:9093",
            "--username",
            "u",
            "--password",
            "p",
            "--no-check",
            "--secret-store",
            "inline",
        ],
        b"",
    );
    let c = new.run(
        &[
            "clusters",
            "add",
            "g",
            "-b",
            "g:9093",
            "--username",
            "u",
            "--password",
            "p",
            "--no-check",
            "--secret-store",
            "inline",
        ],
        b"",
    );
    assert!(g.ok() && c.ok(), "{} / {}", g.err, c.err);
    let entry = |sb: &Sandbox| {
        let v: serde_yaml_ng::Value =
            serde_yaml_ng::from_str(&std::fs::read_to_string(sb.config()).unwrap()).unwrap();
        let g = v["clusters"]
            .as_sequence()
            .unwrap()
            .iter()
            .find(|c| c["name"] == "g")
            .unwrap()
            .clone();
        (
            g["brokers"].clone(),
            g["SASL"].clone(),
            g["security-protocol"].clone(),
        )
    };
    assert_eq!(entry(&old), entry(&new));
    // `k8s ls` / `config add k8s` and `clusters discover` / `import` report the same unreachable context.
    let kube = old.dir.path().join("kubeconfig");
    std::fs::write(&kube, "apiVersion: v1\nkind: Config\nclusters: [{name: d, cluster: {server: 'https://127.0.0.1:1'}}]\nusers: [{name: u, user: {token: x}}]\ncontexts: [{name: dead, context: {cluster: d, user: u, namespace: kafka}}]\ncurrent-context: dead\n").unwrap();
    let with_kube = |args: &[&str]| {
        let mut c = old.command(args);
        c.env("KUBECONFIG", &kube);
        run_command(c, b"")
    };
    for (a, b) in [
        (
            &["k8s", "ls", "-A"][..],
            &["clusters", "discover", "dead"][..],
        ),
        (
            &["config", "add", "k8s", "kafka/x"][..],
            &["clusters", "import", "dead", "kafka/x"][..],
        ),
    ] {
        let (ra, rb) = (with_kube(a), with_kube(b));
        assert!(!ra.ok() && !rb.ok(), "{a:?} / {b:?}");
        for r in [&ra, &rb] {
            assert!(
                r.err.contains("cannot reach the Kubernetes API server"),
                "{}",
                r.err
            );
        }
    }
}

#[test]
fn config_examples_load() {
    // Every examples/*.yaml of kaf 0.2 loads and lists its cluster unchanged.
    let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/kaf-0.2-examples");
    let mut n = 0;
    for e in std::fs::read_dir(&dir).expect("examples") {
        let path = e.expect("entry").path();
        let sb = Sandbox::new(None);
        let r = sb.run(
            &[
                "--config",
                &path.to_string_lossy(),
                "config",
                "get-clusters",
            ],
            b"",
        );
        assert!(r.ok(), "{}: {}", path.display(), r.err);
        assert!(
            r.out.contains("localhost:9092"),
            "{}: {}",
            path.display(),
            r.out
        );
        n += 1;
    }
    assert!(n >= 12, "only {n} example files");
}

#[test]
fn written_config_is_0_2_shaped() {
    // Files written by kaf 1.0 use only keys kaf 0.2 knows.
    let sb = Sandbox::new(None);
    let ok = |args: &[&str]| {
        let r = sb.run(args, b"");
        assert!(r.ok(), "kaf {args:?}: {}", r.err);
    };
    ok(&[
        "config",
        "add-cluster",
        "plain",
        "-b",
        "h.invalid:9092",
        "--no-check",
    ]);
    ok(&[
        "config",
        "add-cluster",
        "sasl",
        "-b",
        "h.invalid:9093",
        "--no-check",
        "--security-protocol",
        "SASL_PLAINTEXT",
        "--sasl-mechanism",
        "PLAIN",
        "--username",
        "u",
        "--password",
        "p",
        "--secret-store",
        "inline",
    ]);
    let text = std::fs::read_to_string(sb.config()).expect("config");
    let doc: serde_yaml_ng::Value = serde_yaml_ng::from_str(&text).expect("yaml");
    let keys = |v: &serde_yaml_ng::Value| -> BTreeSet<String> {
        v.as_mapping()
            .map(|m| {
                m.keys()
                    .filter_map(|k| k.as_str().map(str::to_string))
                    .collect()
            })
            .unwrap_or_default()
    };
    let known_top: BTreeSet<String> = ["current-cluster", "clusters"].map(String::from).into();
    assert!(keys(&doc).is_subset(&known_top), "{text}");
    let known_cluster: BTreeSet<String> = [
        "name",
        "version",
        "brokers",
        "SASL",
        "TLS",
        "security-protocol",
        "schema-registry-url",
        "schema-registry-credentials",
    ]
    .map(String::from)
    .into();
    let known_sasl: BTreeSet<String> = [
        "mechanism",
        "username",
        "password",
        "clientID",
        "clientSecret",
        "tokenURL",
        "scopes",
        "token",
        "version",
    ]
    .map(String::from)
    .into();
    let clusters = doc["clusters"].as_sequence().expect("clusters");
    assert_eq!(clusters.len(), 2, "{text}");
    for c in clusters {
        assert!(keys(c).is_subset(&known_cluster), "{text}");
    }
    assert!(keys(&clusters[1]["SASL"]).is_subset(&known_sasl), "{text}");
    assert_eq!(
        clusters[1]["SASL"]["mechanism"].as_str(),
        Some("PLAIN"),
        "{text}"
    );
}

#[test]
fn sasl_config_of_0_2_connects() {
    let Ok(sasl) = std::env::var("KAF_TEST_SASL_BROKERS") else {
        eprintln!("KAF_TEST_SASL_BROKERS not set; skipping");
        return;
    };
    // A config in the exact shape of kaf 0.2's examples/sasl_plaintext.yaml.
    for mechanism in ["PLAIN", "SCRAM-SHA-256", "SCRAM-SHA-512"] {
        let sb = Sandbox::new(None);
        std::fs::write(
            sb.config(),
            format!(
                "current-cluster: sasl\nclusters:\n- name: sasl\n  brokers:\n  - {sasl}\n  SASL:\n    mechanism: {mechanism}\n    username: kaf\n    password: kaf-secret\n  security-protocol: SASL_PLAINTEXT\n"
            ),
        )
        .expect("config");
        let r = sb.run(&["topics", "--no-headers"], b"");
        assert!(r.ok(), "{mechanism}: {}", r.err);
    }
}

#[test]
fn config_import_ccloud() {
    let sb = Sandbox::new(None);
    let dir = sb.dir.path().join(".ccloud");
    std::fs::create_dir_all(&dir).expect("dir");
    std::fs::write(
        dir.join("config"),
        "bootstrap.servers=pkc-test.example.invalid:9092\nsecurity.protocol=SASL_SSL\nsasl.mechanisms=PLAIN\n\
         sasl.jaas.config=org.apache.kafka.common.security.plain.PlainLoginModule required username=\"KEY\" password=\"SECRET\";\n",
    )
    .expect("ccloud config");
    for _ in 0..2 {
        let r = sb.run(
            &[
                "config",
                "import",
                "ccloud",
                "--no-check",
                "--secret-store",
                "inline",
            ],
            b"",
        );
        assert!(r.ok(), "{}", r.err);
    }
    let out = sb.run(&["config", "get-clusters", "--no-headers"], b"").out;
    assert_eq!(
        out.matches("ccloud").count(),
        1,
        "imports must be idempotent: {out}"
    );
    assert!(out.contains("pkc-test.example.invalid:9092"), "{out}");
}

#[test]
fn nodes() {
    let Some(b) = broker_env() else { return };
    let sb = Sandbox::new(Some(b));
    for args in [&["nodes"][..], &["node", "ls"], &["node", "list"]] {
        let out = sb.ok(args, b"");
        let head = out.lines().next().unwrap_or_default();
        assert!(
            head.contains("ID") && head.contains("ADDRESS"),
            "{args:?}: {out}"
        );
        assert!(out.lines().count() >= 2, "{out}");
    }
    let nh = sb.ok(&["nodes", "--no-headers"], b"");
    assert!(!nh.contains("ADDRESS") && !nh.is_empty(), "{nh}");
    assert!(
        !sb.ok(&["node", "ls", "--no-headers"], b"")
            .contains("ADDRESS")
    );
}

#[test]
fn topic_lifecycle() {
    let Some(b) = broker_env() else { return };
    let sb = Sandbox::new(Some(b));
    let mut g = Guard::new(&sb);
    let t = unique("topic");
    sb.ok(
        &["topic", "create", &t, "-p", "2", "-r", "1", "--compact"],
        b"",
    );
    g.topics.push(t.clone());
    // topics / topic ls / topic list, with and without headers
    // KRaft brokers update their metadata cache asynchronously after
    // CreateTopics: wait (bounded) until the new topic is listed.
    for args in [&["topics"][..], &["topic", "ls"], &["topic", "list"]] {
        let mut out = String::new();
        for _ in 0..50 {
            out = sb.ok(args, b"");
            if out.contains(&t) {
                break;
            }
            std::thread::sleep(std::time::Duration::from_millis(200));
        }
        assert!(
            out.contains(&t) && out.lines().next().unwrap_or_default().contains("NAME"),
            "{args:?}"
        );
    }
    assert!(
        !sb.ok(&["topics", "--no-headers"], b"")
            .contains("PARTITIONS")
    );
    assert_eq!(partitions_of(&sb, &t), 2);
    let d = sb.ok(&["topic", "describe", &t], b"");
    assert!(d.contains(&t) && d.contains("compact"), "{d}");
    // add-config keeps the other configs (audit T1)
    sb.ok(&["topic", "add-config", &t, "retention.ms", "123456"], b"");
    sb.ok(
        &[
            "topic",
            "set-config",
            &t,
            "max.message.bytes=2048,segment.bytes=1048576",
        ],
        b"",
    );
    let d = sb.ok(&["topic", "describe", &t], b"");
    for want in ["compact", "123456", "2048", "1048576"] {
        assert!(d.contains(want), "{want} missing after set-config: {d}");
    }
    // rm-config removes only the named ones (audit T2)
    sb.ok(
        &["topic", "rm-config", &t, "retention.ms,segment.bytes"],
        b"",
    );
    let d = sb.ok(&["topic", "describe", &t], b"");
    assert!(!d.contains("123456") && !d.contains("1048576"), "{d}");
    assert!(d.contains("compact") && d.contains("2048"), "{d}");
    // update: more partitions, with an assignment for the new one
    sb.ok(&["topic", "update", &t, "-p", "3"], b"");
    assert_eq!(partitions_of(&sb, &t), 3);
    let nodes = sb.ok(&["nodes", "--no-headers"], b"");
    let id = nodes.split_whitespace().next().unwrap_or("1").to_string();
    sb.ok(
        &[
            "topic",
            "update",
            &t,
            "-p",
            "4",
            "--partition-assignments",
            &format!("[[{id}]]"),
        ],
        b"",
    );
    assert_eq!(partitions_of(&sb, &t), 4);
    sb.ok(&["topic", "lag", &t], b"");
    // delete: refuses on a pipe without -y, --noconfirm is -y
    let r = sb.kaf(&["topic", "delete", &t], b"");
    assert!(!r.ok() && r.err.contains("-y"), "{}", r.err);
    assert!(sb.ok(&["topics"], b"").contains(&t));
    sb.ok(&["topic", "delete", &t, "--noconfirm"], b"");
    assert!(!sb.ok(&["topics"], b"").contains(&t));
}

#[test]
fn group_flows() {
    let Some(b) = broker_env() else { return };
    let sb = Sandbox::new(Some(b));
    let mut g = Guard::new(&sb);
    let t = g.topic("group", 2);
    let grp = g.group("group");
    sb.ok(&["produce", &t, "-p", "0"], b"a0\na1\na2\n");
    sb.ok(&["produce", &t, "-p", "1"], b"b0\nb1\nb2\n");
    // consume as a group and commit
    let out = sb.ok(&["consume", &t, "-g", &grp, "--commit"], b"");
    assert_eq!(lines(&out).len(), 6, "{out}");
    for args in [&["groups"][..], &["group", "ls"]] {
        let l = sb.ok(args, b"");
        assert!(l.contains(&grp), "{args:?}: {l}");
    }
    assert!(!sb.ok(&["groups", "--no-headers"], b"").contains("STATE"));
    let d = sb.ok(&["group", "describe", &grp], b"");
    assert!(d.contains(&grp) && d.contains(&t), "{d}");
    let d = sb.ok(&["group", "describe", &grp, "-t", &t, "--no-members"], b"");
    assert!(d.contains(&t), "{d}");
    let r = sb.kaf(&["group", "describe", "parity-no-such-group"], b"");
    assert!(!r.ok() && r.err.contains("kaf groups"), "{}", r.err);
    // peek at the committed offsets: before/after
    let p = sb.ok(
        &[
            "group", "peek", &grp, "-t", &t, "-p", "0", "-B", "1", "-A", "1",
        ],
        b"",
    );
    assert!(p.contains("a2"), "{p}");
    // commit: README forms and the 0.2 -o short; a pipe needs --noconfirm
    let r = sb.kaf(
        &[
            "group",
            "commit",
            &grp,
            "-t",
            &t,
            "--offset",
            "oldest",
            "--all-partitions",
        ],
        b"",
    );
    assert!(!r.ok() && r.err.contains("-y"), "{}", r.err);
    sb.ok(
        &[
            "group",
            "commit",
            &grp,
            "-t",
            &t,
            "--offset",
            "oldest",
            "--all-partitions",
            "--noconfirm",
        ],
        b"",
    );
    let after = sb.ok(&["consume", &t, "-g", &grp], b"");
    assert_eq!(lines(&after).len(), 6, "group reset to oldest: {after}");
    sb.ok(
        &[
            "group",
            "commit",
            &grp,
            "-t",
            &t,
            "-o",
            "2",
            "-p",
            "0",
            "--noconfirm",
        ],
        b"",
    );
    sb.ok(
        &[
            "group",
            "commit",
            &grp,
            "-t",
            &t,
            "--offset",
            "latest",
            "--partition",
            "1",
            "--noconfirm",
        ],
        b"",
    );
    let after = sb.ok(&["consume", &t, "-g", &grp], b"");
    assert_eq!(
        lines(&after),
        ["a2"],
        "partition 0 at 2, partition 1 at end"
    );
    sb.ok(
        &[
            "group",
            "commit",
            &grp,
            "-t",
            &t,
            "--offset-map",
            "{\"0\": 1, \"1\": 2}",
            "--noconfirm",
        ],
        b"",
    );
    let after = sb.ok(&["consume", &t, "-g", &grp], b"");
    let mut got = lines(&after);
    got.sort();
    assert_eq!(got, ["a1", "a2", "b2"]);
    // delete-offsets: -t -p, --all-partitions, --offset-map
    sb.ok(
        &[
            "group",
            "delete-offsets",
            &grp,
            "-t",
            &t,
            "-p",
            "0",
            "--noconfirm",
        ],
        b"",
    );
    sb.ok(
        &[
            "group",
            "delete-offsets",
            &grp,
            "-t",
            &t,
            "--offset-map",
            "[\"1\"]",
            "--noconfirm",
        ],
        b"",
    );
    sb.ok(
        &[
            "group",
            "commit",
            &grp,
            "-t",
            &t,
            "--offset",
            "oldest",
            "--all-partitions",
            "--noconfirm",
        ],
        b"",
    );
    let delete_all: [&str; 7] = [
        "group",
        "delete-offsets",
        &grp,
        "-t",
        &t,
        "--all-partitions",
        "--noconfirm",
    ];
    if kaf_testkit::redpanda_23() {
        // Old Redpanda refuses OffsetDelete of an empty admin-only group with
        // GROUP_SUBSCRIBED_TO_TOPIC; the offsets stay and the group is
        // still deletable below.
        let r = sb.kaf(&delete_all, b"");
        assert!(!r.ok(), "{}", r.out);
        for p in 0..2 {
            let line = format!("{t}/{p}: GROUP_SUBSCRIBED_TO_TOPIC");
            assert!(r.err.contains(&line), "{line}: {}", r.err);
        }
        assert!(r.err.contains("2 of 2 partitions failed"), "{}", r.err);
        let d = sb.ok(&["group", "describe", &grp, "-o", "json"], b"");
        let d: serde_json::Value = serde_json::from_str(&d).expect("describe json");
        assert_eq!(d["state"], "Empty", "{d}");
        let committed: Vec<_> = d["offsets"]
            .as_array()
            .expect("offsets")
            .iter()
            .map(|o| (o["partition"].as_i64(), o["committed"].as_i64()))
            .collect();
        assert_eq!(committed, [(Some(0), Some(0)), (Some(1), Some(0))], "{d}");
    } else {
        sb.ok(&delete_all, b"");
    }
    // delete: refuses on a pipe, then deletes. Kafka keeps an empty group
    // without offsets until it expires; Redpanda removes it right away, and
    // deleting a group that doesn't exist is rightly an error.
    if sb.ok(&["groups"], b"").contains(&grp) {
        let r = sb.kaf(&["group", "delete", &grp], b"");
        assert!(!r.ok() && r.err.contains("-y"), "{}", r.err);
        sb.ok(&["group", "delete", &grp, "--noconfirm"], b"");
    } else {
        let r = sb.kaf(&["group", "delete", &grp, "--noconfirm"], b"");
        assert!(!r.ok() && r.err.contains("not found"), "{}", r.err);
    }
    assert!(!sb.ok(&["groups"], b"").contains(&grp));
}

/// Reads lines of a child's stdout on a thread, so a test can wait for them
/// with a timeout.
fn line_reader(child: &mut std::process::Child) -> std::sync::mpsc::Receiver<String> {
    let (tx, rx) = std::sync::mpsc::channel();
    let out = child.stdout.take().expect("stdout");
    std::thread::spawn(move || {
        for l in BufReader::new(out).lines().map_while(Result::ok) {
            if tx.send(l).is_err() {
                break;
            }
        }
    });
    rx
}

#[test]
fn consume_flags() {
    let Some(b) = broker_env() else { return };
    let sb = Sandbox::new(Some(b));
    let mut g = Guard::new(&sb);
    let t = g.topic("consume", 2);
    sb.ok(&["produce", &t, "-p", "0"], b"a0\na1\na2\n");
    sb.ok(
        &["produce", &t, "-p", "1", "-H", "h1:hv1", "-H", "h2:x,y"],
        b"b0\nb1\n",
    );
    let sorted = |args: &[&str]| {
        let mut v = lines(&sb.ok(args, b""));
        v.sort();
        v
    };
    let all = ["a0", "a1", "a2", "b0", "b1"];
    assert_eq!(sorted(&["consume", &t]), all);
    // offsets: -p restricts, oldest/newest/N, 0.2's sarama -1/-2
    assert_eq!(sorted(&["consume", &t, "--offset", "oldest"]), all);
    assert!(sorted(&["consume", &t, "--offset", "newest"]).is_empty());
    assert_eq!(
        sorted(&["consume", &t, "--offset", "1", "-p", "0"]),
        ["a1", "a2"]
    );
    assert!(
        sorted(&["consume", &t, "--offset", "-1"]).is_empty(),
        "-1 is newest"
    );
    assert_eq!(
        sorted(&["consume", &t, "--offset", "-2"]),
        all,
        "-2 is oldest"
    );
    assert_eq!(sorted(&["consume", &t, "-p", "1"]), ["b0", "b1"]);
    assert_eq!(sorted(&["consume", &t, "-p", "0,1"]), all);
    assert_eq!(
        sorted(&["consume", &t, "--partitions", "0"]),
        ["a0", "a1", "a2"]
    );
    // -n: the last N per partition, -l: the first N per partition
    assert_eq!(sorted(&["consume", &t, "-n", "1"]), ["a2", "b1"]);
    assert_eq!(
        sorted(&["consume", &t, "--tail", "2", "-p", "0"]),
        ["a1", "a2"]
    );
    assert_eq!(sorted(&["consume", &t, "-l", "1"]), ["a0", "b0"]);
    assert_eq!(
        sorted(&["consume", &t, "--limit-messages", "2", "-p", "0"]),
        ["a0", "a1"]
    );
    assert_eq!(sorted(&["consume", &t, "--read-committed"]), all);
    // --output: default (pretty, a pipe sees the value), raw, hex, json, json-each-row; --raw
    let def = sorted(&["consume", &t, "--output", "default", "-p", "0"]);
    assert!(def.iter().any(|l| l.contains("a1")), "{def:?}");
    assert_eq!(
        sorted(&["consume", &t, "--output", "raw", "-p", "0"]),
        ["a0", "a1", "a2"]
    );
    assert_eq!(
        sorted(&["consume", &t, "--raw", "-p", "0"]),
        ["a0", "a1", "a2"]
    );
    assert_eq!(
        sorted(&["consume", &t, "--output", "hex", "-p", "0"]),
        ["6130", "6131", "6132"]
    );
    let json = sb.ok(
        &["consume", &t, "--output", "json", "-p", "0", "-l", "1"],
        b"",
    );
    assert!(json.contains("a0"), "{json}");
    let rows = json_rows(&sb.ok(
        &["consume", &t, "--output", "json-each-row", "-p", "1"],
        b"",
    ));
    assert_eq!(rows.len(), 2);
    for (i, r) in rows.iter().enumerate() {
        assert_eq!(s(r, "topic"), t);
        assert_eq!(r["partition"], 1);
        assert_eq!(r["offset"], i as i64);
        assert_eq!(s(r, "payload"), format!("b{i}"));
        assert!(r["timestamp"].is_string() && r["headers"].is_array());
        assert_eq!(
            r["headers"][0],
            serde_json::json!({"key": "h1", "value": "hv1"})
        );
    }
    // --header: filters, all must match; a comma only splits before KEY:
    assert_eq!(sorted(&["consume", &t, "--header", "h1:hv1"]), ["b0", "b1"]);
    assert_eq!(
        sorted(&["consume", &t, "--header", "h1:hv1,h2:x,y"]),
        ["b0", "b1"]
    );
    assert_eq!(
        sorted(&["consume", &t, "--header", "h1:hv1", "--header", "h2:z"]),
        Vec::<String>::new()
    );
    assert!(sorted(&["consume", &t, "--header", "h1:nope"]).is_empty());
    // -g / --commit: the second run sees nothing new
    let grp = g.group("consume");
    assert_eq!(sorted(&["consume", &t, "-g", &grp, "--commit"]), all);
    assert!(sorted(&["consume", &t, "-g", &grp]).is_empty());
    // -f follows: a record produced later arrives, then the process is stopped
    let mut child = sb
        .command(&[
            "-b",
            sb.brokers.as_deref().unwrap_or_default(),
            "consume",
            &t,
            "-f",
            "--offset",
            "newest",
            "-p",
            "0",
        ])
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .expect("spawn");
    let rx = line_reader(&mut child);
    // No readiness signal exists, so keep producing until the follower prints a
    // line: records produced before it resolved "newest" are skipped, later ones arrive.
    let deadline = Instant::now() + Duration::from_secs(30);
    let got = loop {
        sb.ok(&["produce", &t, "-p", "0"], b"followed\n");
        match rx.recv_timeout(Duration::from_secs(1)) {
            Err(std::sync::mpsc::RecvTimeoutError::Timeout) if Instant::now() < deadline => {}
            result => break result,
        }
    };
    let _ = child.kill();
    let _ = child.wait();
    assert_eq!(got.as_deref(), Ok("followed"));
}

#[test]
fn produce_flags() {
    let Some(b) = broker_env() else { return };
    let sb = Sandbox::new(Some(b));
    let mut g = Guard::new(&sb);
    let t = g.topic("produce", 3);
    let rows_of = |args: &[&str]| json_rows(&sb.ok(args, b""));
    let consume = |extra: &[&str]| {
        let mut a = vec!["consume", &t[..], "-o", "json-each-row"];
        a.extend_from_slice(extra);
        rows_of(&a)
    };
    // a pipe is silent on stdout and stderr
    let r = sb.kaf(&["produce", &t, "-p", "0"], b"plain\n");
    assert!(
        r.ok() && r.out.is_empty() && r.err.is_empty(),
        "{} {}",
        r.out,
        r.err
    );
    // -k, -H (repeatable), -n, -p
    sb.ok(
        &[
            "produce", &t, "-k", "key1", "-H", "a:b", "-H", "c:d", "-n", "3", "-p", "1",
        ],
        b"v\n",
    );
    let r = consume(&["-p", "1"]);
    assert_eq!(r.len(), 3);
    assert_eq!(s(&r[0], "key"), "key1");
    assert_eq!(
        r[0]["headers"],
        serde_json::json!([{"key":"a","value":"b"},{"key":"c","value":"d"}])
    );
    // --raw-key: base64 with and without padding
    sb.ok(
        &["produce", &t, "-p", "2", "-k", "YWI=", "--raw-key"],
        b"padded\n",
    );
    sb.ok(
        &["produce", &t, "-p", "2", "-k", "YWI", "--raw-key"],
        b"unpadded\n",
    );
    let r = consume(&["-p", "2"]);
    assert_eq!(
        (s(&r[0], "key"), s(&r[1], "key")),
        ("ab".into(), "ab".into()),
        "{r:?}"
    );
    // partitioners: every 0.2 name is accepted and writes
    for name in ["jvm", "rand", "rr", "hash"] {
        sb.ok(
            &["produce", &t, "-k", "k", "--partitioner", name],
            format!("via-{name}\n").as_bytes(),
        );
    }
    let all = consume(&[]);
    for name in ["jvm", "rand", "rr", "hash"] {
        assert!(
            all.iter().any(|r| s(r, "payload") == format!("via-{name}")),
            "{name}"
        );
    }
    // --timestamp (RFC 3339)
    let t2 = g.topic("produce-ts", 1);
    sb.ok(
        &["produce", &t2, "--timestamp", "2020-01-02T03:04:05Z"],
        b"old\n",
    );
    let r = json_rows(&sb.ok(&["consume", &t2, "-o", "json-each-row"], b""));
    assert!(
        s(&r[0], "timestamp").starts_with("2020-01-02T03:04:05"),
        "{r:?}"
    );
    // --input-mode full: all of stdin is one record
    sb.ok(&["produce", &t2, "--input-mode", "full"], b"line1\nline2\n");
    let r = json_rows(&sb.ok(
        &["consume", &t2, "-o", "json-each-row", "--offset", "1"],
        b"",
    ));
    assert_eq!(r.len(), 1);
    assert!(s(&r[0], "payload").starts_with("line1\nline2"), "{r:?}");
    // --line-length-limit: short lines pass, longer ones fail
    sb.ok(&["produce", &t2, "--line-length-limit", "10"], b"short\n");
    let r = sb.kaf(
        &["produce", &t2, "--line-length-limit", "10"],
        b"this line is far too long\n",
    );
    assert!(!r.ok() && r.err.contains("line"), "{}", r.err);
    // --input hex / default
    sb.ok(&["produce", &t2, "--input", "hex"], b"68656c6c6f\n");
    sb.ok(&["produce", &t2, "--input", "default"], b"dflt\n");
    let r = json_rows(&sb.ok(
        &["consume", &t2, "-o", "json-each-row", "--offset", "3"],
        b"",
    ));
    assert_eq!(
        r.iter().map(|r| s(r, "payload")).collect::<Vec<_>>(),
        ["hello", "dflt"]
    );
    // json-each-row input with kaf 0.2's empty-string key and kaf 1.0's null key
    sb.ok(
        &["produce", &t2, "--input", "json-each-row"],
        b"{\"key\":\"\",\"payload\":\"e\"}\n{\"key\":null,\"payload\":\"n\"}\n",
    );
    // --template: {{ i }} per repeat; a Go template is rejected naming the replacement
    let t3 = g.topic("produce-tpl", 1);
    sb.ok(&["produce", &t3, "--template", "-n", "2"], b"n-{{ i }}\n");
    let r = json_rows(&sb.ok(&["consume", &t3, "-o", "json-each-row"], b""));
    assert_eq!(
        r.iter().map(|r| s(r, "payload")).collect::<Vec<_>>(),
        ["n-0", "n-1"]
    );
    let r = sb.kaf(&["produce", &t3, "--template"], b"n-{{ .i }}\n");
    assert!(
        !r.ok() && r.err.contains("MiniJinja") && r.err.contains("{{ i }}"),
        "{}",
        r.err
    );
}

#[test]
fn query_flags() {
    let Some(b) = broker_env() else { return };
    let sb = Sandbox::new(Some(b));
    let mut g = Guard::new(&sb);
    let t = g.topic("query", 3);
    sb.ok(&["produce", &t, "-k", "q1"], b"first-q1\nsecond-q1\n");
    sb.ok(&["produce", &t, "-k", "q2"], b"only-q2\n");
    let mut got = lines(&sb.ok(&["query", &t, "-k", "q1"], b""));
    got.sort();
    assert_eq!(got, ["first-q1", "second-q1"]);
    assert_eq!(
        lines(&sb.ok(&["query", &t, "--key", "q1", "--grep", "^second"], b"")),
        ["second-q1"]
    );
    assert_eq!(lines(&sb.ok(&["query", &t, "-k", "q2"], b"")), ["only-q2"]);
    assert!(sb.ok(&["query", &t, "-k", "nobody"], b"").is_empty());
}

fn write_proto(dir: &Path) {
    std::fs::create_dir_all(dir).expect("dir");
    std::fs::write(
        dir.join("order.proto"),
        "syntax = \"proto3\";\npackage parity;\nmessage Order { string id = 1; int32 qty = 2; }\n",
    )
    .expect("proto");
}

#[test]
fn proto_and_msgpack() {
    let Some(b) = broker_env() else { return };
    let sb = Sandbox::new(Some(b));
    let mut g = Guard::new(&sb);
    let t = g.topic("proto", 1);
    let protos = sb.dir.path().join("protos");
    write_proto(&protos.join("good"));
    std::fs::create_dir_all(protos.join("bad")).expect("dir");
    std::fs::write(protos.join("bad/broken.proto"), "this is not a proto file").expect("bad");
    let inc = protos.to_string_lossy().into_owned();
    // 0.2 matches prefixes of the file names relative to the include directory
    let exclude = "bad".to_string();
    let flags = |extra: &[&str]| -> Vec<String> {
        let mut v: Vec<String> = [
            "--proto-include",
            &inc,
            "--proto-exclude",
            &exclude,
            "--proto-type",
            "parity.Order",
        ]
        .map(String::from)
        .into();
        v.extend(extra.iter().map(|s| s.to_string()));
        v
    };
    let run = |cmd: &str, extra: &[&str], input: &[u8]| {
        let mut args = vec![cmd, &t[..]];
        let f = flags(extra);
        args.extend(f.iter().map(String::as_str));
        sb.ok(&args, input)
    };
    run("produce", &[], b"{\"id\":\"o-1\",\"qty\":3}\n");
    let out = run("consume", &[], b"");
    assert!(out.contains("o-1") && out.contains('3'), "{out}");
    // the excluded broken file is the only thing that makes this fail
    let r = sb.kaf(
        &[
            "consume",
            &t,
            "--proto-include",
            &inc,
            "--proto-type",
            "parity.Order",
        ],
        b"",
    );
    assert!(
        !r.ok(),
        "the broken .proto must be reported without --proto-exclude"
    );
    // comma separated include lists (0.2 StringSlice)
    let good = protos.join("good").to_string_lossy().into_owned();
    let both = format!("{good},{good}");
    let out = sb.ok(
        &[
            "consume",
            &t,
            "--proto-include",
            &both,
            "--proto-type",
            "parity.Order",
        ],
        b"",
    );
    assert!(out.contains("o-1"), "{out}");
    // msgpack: {"a":1}
    let m = g.topic("msgpack", 1);
    sb.ok(&["produce", &m, "--input", "hex"], b"81a16101\n");
    let out = sb.ok(&["consume", &m, "--decode-msgpack"], b"");
    assert!(out.contains("\"a\"") && out.contains('1'), "{out}");
    let same = sb.ok(&["consume", &m, "--value-format", "msgpack"], b"");
    assert_eq!(out, same);
}

#[test]
fn avro_schema_ids() {
    let Some(b) = broker_env() else { return };
    let Some(url) = std::env::var("KAF_TEST_SCHEMA_REGISTRY")
        .ok()
        .or_else(|| std::env::var("KAF_TEST_REGISTRY_URL").ok())
        .filter(|u| !u.is_empty())
    else {
        eprintln!("KAF_TEST_SCHEMA_REGISTRY not set; skipping avro test");
        return;
    };
    let sb = Sandbox::new(Some(b));
    let mut g = Guard::new(&sb);
    let t = g.topic("avro", 1);
    let subject = unique("avro-value");
    let key_subject = unique("avro-key");
    let register = |subject: &str, schema: &str| -> i64 {
        let file = sb.dir.path().join(format!("{subject}.avsc"));
        std::fs::write(&file, schema).expect("schema");
        let out = sb.ok(
            &[
                "--schema-registry",
                &url,
                "schema",
                "register",
                subject,
                "-f",
                &file.to_string_lossy(),
                "--type",
                "avro",
                "-o",
                "json",
            ],
            b"",
        );
        let v: Value = serde_json::from_str(&out).unwrap_or_else(|e| panic!("{e}: {out}"));
        v["id"].as_i64().unwrap_or_else(|| panic!("no id in {out}"))
    };
    let id = register(
        &subject,
        r#"{"type":"record","name":"P","fields":[{"name":"name","type":"string"}]}"#,
    );
    let key_id = register(&key_subject, r#""string""#);
    let (id_s, key_id_s) = (id.to_string(), key_id.to_string());
    let r = sb.ok(
        &[
            "--schema-registry",
            &url,
            "produce",
            &t,
            "--avro-schema-id",
            &id_s,
            "--avro-key-schema-id",
            &key_id_s,
            "-k",
            "\"kk\"",
        ],
        b"{\"name\":\"x\"}\n",
    );
    assert!(r.is_empty());
    let out = sb.ok(
        &[
            "--schema-registry",
            &url,
            "consume",
            &t,
            "-o",
            "json-each-row",
        ],
        b"",
    );
    let row = &json_rows(&out)[0];
    assert!(s(row, "payload").contains("\"name\""), "{out}");
    assert!(s(row, "payload").contains('x'), "{out}");
    for sub in [&subject, &key_subject] {
        let _ = sb.kaf(
            &[
                "--schema-registry",
                &url,
                "schema",
                "delete",
                sub,
                "--permanent",
                "-y",
            ],
            b"",
        );
    }
}

#[test]
fn completion_scripts() {
    let sb = Sandbox::new(None);
    for shell in ["bash", "zsh", "fish", "powershell"] {
        let r = sb.run(&["completion", shell], b"");
        assert!(
            // kaf 1.0 prints a short registration script that calls back into kaf
            // (dynamic completion of clusters, topics and groups; RFC 0002).
            r.ok() && r.out.contains("kaf") && r.out.contains("COMPLETE"),
            "{shell}: {}",
            r.err
        );
    }
    let r = sb.run(&["completion", "nushell"], b"");
    assert!(!r.ok());
}

// ---------------------------------------------------------------------------
// The README of kaf 0.2, verbatim
// ---------------------------------------------------------------------------

#[test]
fn readme_examples() {
    let Some(brokers) = broker_env() else { return };
    let sb = Sandbox::new(Some(brokers.clone()));
    let bin = sb.dir.path().join("bin");
    std::fs::create_dir_all(&bin).expect("bin");
    std::os::unix::fs::symlink(kaf_bin(), bin.join("kaf")).expect("symlink");
    let path = format!(
        "{}:{}",
        bin.display(),
        std::env::var("PATH").unwrap_or_default()
    );
    let (a, topic_b, topic_c, group) = (
        unique("readme-a"),
        unique("readme-b"),
        unique("readme-c"),
        unique("readme-g"),
    );
    let substitute = |cmd: &str| {
        cmd.replace("mqtt.messages.incoming", &a)
            .replace("topic-a", &topic_b)
            .replace("topic-b", &topic_c)
            .replace("dispatcher", &group)
            .replace("localhost:9092", &brokers)
    };
    let shell = |cmd: &str| -> std::process::Command {
        let mut c = Command::new("sh");
        c.arg("-c").arg(cmd).env("PATH", &path);
        sb.isolate(&mut c);
        c
    };
    let run = |cmd: &str| run_command(shell(cmd), b"");
    let mut g = Guard::new(&sb);
    let ex = |needle: &str| {
        README
            .iter()
            .find(|e| e.command.contains(needle))
            .unwrap_or_else(|| panic!("no README example {needle}"))
    };
    let sub = |needle: &str| substitute(ex(needle).command);

    let r = run(&sub("--version"));
    assert!(r.ok() && r.out.starts_with("kaf "), "{}", r.err);
    let r = run(&sub("add-cluster"));
    assert!(r.ok(), "{}", r.err);
    let r = run(&sub("select-cluster"));
    assert!(r.ok() && r.out.contains("local"), "{}{}", r.out, r.err);
    // topics must exist for the examples that follow (0.2 auto-created them on produce)
    for t in [&a, &topic_b, &topic_c] {
        let r = run(&format!("kaf topic create {t} -p 1 -r 1"));
        assert!(r.ok(), "{}", r.err);
        g.topics.push(t.clone());
    }
    g.groups.push(group.clone());
    let r = run(&sub("node ls"));
    assert!(r.ok() && r.out.contains("ADDRESS"), "{}", r.err);
    let r = run(&sub("kaf topics"));
    assert!(r.ok() && r.out.contains(&a), "{}", r.out);
    let r = run(&sub("topic describe"));
    assert!(r.ok() && r.out.contains(&a), "{}", r.err);
    let r = run(&sub("kaf groups"));
    assert!(r.ok(), "{}", r.err);
    // 0.2 printed an empty group in state Dead; kaf 1.0 says the group is unknown
    let r = run(&sub("group describe"));
    assert!(!r.ok() && r.err.contains("kaf groups"), "{}", r.err);
    let r = run(&sub("echo test"));
    assert!(r.ok() && r.out.is_empty(), "{}", r.err);
    let r = run(&sub("--key 1 --header"));
    assert!(r.ok(), "{}", r.err);
    // README: the shell strips the quotes of echo {"data":1}, hence payload {data:1}
    let r = run(&sub(
        "kaf consume mqtt.messages.incoming --output json-each-row",
    ));
    assert!(r.ok(), "{}", r.err);
    let rows = json_rows(&r.out);
    assert_eq!(rows.len(), 2, "{}", r.out);
    assert_eq!(
        (s(&rows[0], "payload"), rows[0]["key"].clone()),
        ("test".to_string(), Value::Null)
    );
    assert_eq!(s(&rows[1], "payload"), "{data:1}");
    assert_eq!(s(&rows[1], "key"), "1");
    assert_eq!(
        rows[1]["headers"],
        serde_json::json!([{"key":"h1","value":"hv1"}])
    );
    assert_eq!(
        (
            s(&rows[1], "topic"),
            rows[1]["partition"].clone(),
            rows[1]["offset"].clone()
        ),
        (a.clone(), 0.into(), 1.into())
    );
    let r = run(&sub("--input json-each-row"));
    assert!(r.ok(), "{}", r.err);
    let r = run(&sub(
        "kaf consume mqtt.messages.incoming --output json-each-row",
    ));
    let rows = json_rows(&r.out);
    assert_eq!(rows.len(), 3, "{}", r.out);
    assert_eq!(s(&rows[2], "payload"), "{data:1}");
    assert_eq!(s(&rows[2], "key"), "1");
    assert_eq!(
        rows[2]["headers"],
        serde_json::json!([{"key":"h1","value":"hv1"}])
    );
    assert_eq!(rows[2]["offset"], 2);
    // pipe from one topic to another: runs until interrupted
    sb.ok(&["produce", &topic_b], b"piped\n");
    let mut pipe = shell(&sub("-f | kaf produce"));
    pipe.stdout(Stdio::null())
        .stderr(Stdio::null())
        .process_group(0);
    let mut child = pipe.spawn().expect("spawn pipeline");
    let deadline = Instant::now() + Duration::from_secs(45);
    let mut copied = String::new();
    while Instant::now() < deadline {
        std::thread::sleep(Duration::from_secs(1));
        copied = sb.ok(&["consume", &topic_c, "-o", "json-each-row"], b"");
        if !copied.is_empty() {
            break;
        }
    }
    let _ = Command::new("kill")
        .args(["-TERM", "--", &format!("-{}", child.id())])
        .status();
    let _ = child.wait();
    let copied = json_rows(&copied);
    assert_eq!(copied.len(), 1, "record not piped to topic-b");
    assert_eq!(s(&copied[0], "payload"), "piped");
    let r = run(&sub("kaf consume mqtt.messages.incoming --header"));
    assert!(r.ok(), "{}", r.err);
    assert_eq!(lines(&r.out), ["{data:1}", "{data:1}"]);
    // offset reset: as written they need a confirmation, which a pipe cannot give
    for e in README.iter().filter(|e| e.needs_yes) {
        let cmd = substitute(e.command);
        let r = run(&cmd);
        assert!(!r.ok() && r.err.contains("-y"), "{cmd}: {}", r.err);
        let r = run(&format!("{cmd} --noconfirm"));
        assert!(r.ok(), "{cmd}: {}", r.err);
    }
    // the group exists now
    let r = run(&sub("group describe"));
    assert!(r.ok() && r.out.contains(&group), "{}{}", r.out, r.err);
    for shell_name in ["bash", "zsh", "fish", "powershell"] {
        let r = run(&format!("kaf completion {shell_name}"));
        assert!(r.ok() && !r.out.is_empty(), "{shell_name}: {}", r.err);
    }
}
