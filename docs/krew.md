# kubectl plugin and Krew packaging

kaf is also a kubectl plugin: the same binary, invoked as `kubectl-kaf`, runs as
`kubectl kaf ...` (RFC 0007, "kubectl plugin"). With the CLI installed, put a link
named `kubectl-kaf` on your `PATH`. On Linux and macOS the kaf installer can
create it for you with `--kubectl-plugin`.

## Behavior

When `argv[0]` is `kubectl-kaf` (or `kubectl-kaf.exe`, or `KAF_KUBECTL_PLUGIN=1`
is set), kaf

- shows `kubectl kaf` in usage and help;
- accepts kubectl's spelling `--context NAME` and `--namespace NAME` (also `=`
  forms) for where to look, in addition to `--kube-context` / `--kube-namespace`
  (env `KAF_KUBE_CONTEXT`, `KAF_KUBE_NAMESPACE`) that work in every mode.
  One exception: after the `schema` / `schemas` subcommand (and after `--`) the
  arguments are passed to kaf unchanged, because `kaf schema --context` selects a
  Schema Registry context. There, use `--kube-context` / `--kube-namespace`, e.g.
  `kubectl kaf schema ls --kube-namespace kafka`. A topic or cluster that happens to
  be named `schema` is an ordinary argument, so `kubectl kaf consume schema
  --context prod` is translated as usual;
- for every command that talks to a cluster (everything except `config`, `k8s`,
  `completion`, `mcp`) **defaults to the current kube context and namespace**:
  it discovers Kafka clusters there and uses the only one found, through the
  tunnel (internal listener, credentials from the cluster's Secrets):

  ```console
  $ kubectl kaf topics
  kubectl kaf: kafka/my-cluster (strimzi listener plain) in context prod-eu, namespace kafka   # stderr, on a terminal only
  NAME      PARTITIONS   REPLICAS
  orders             12          3
  ```

- selects discovered clusters by `-c NAME` or `-c NAMESPACE/NAME` when they are
  not in the kaf config; a cluster named in the config wins, and `-b` bypasses
  discovery. Discovered entries are never written to the config;
- explains itself when it cannot choose: no cluster in the namespace (try
  `kubectl kaf k8s ls -A` or `--namespace`), several clusters (name one), or
  several users to pick from (save an entry with `kubectl kaf config add k8s
  NS/NAME --user NAME` and use `-c`).

Saved entries (`kubectl kaf config add k8s ...`) work as usual with `-c`.

## Packaging

Each [release](releasing.md) includes `kaf.yaml`, a plugin manifest with the tag,
archive URLs and SHA-256 checksums for that release. The source file
`packaging/krew/kaf.yaml` is a template, not an installable manifest.

For the first submission, the plugin author must open a pull request against
[krew-index](https://github.com/kubernetes-sigs/krew-index) adding the release
asset as `plugins/kaf.yaml`. Follow the [submission guide](https://krew.sigs.k8s.io/docs/developer-guide/release/new-plugin/)
and sign the Kubernetes CLA. Until the plugin is listed, the `krew` job reports
this manual step. For subsequent stable releases, [krew-release-bot](https://github.com/rajatjindal/krew-release-bot)
opens the update pull request using the same template.

The manifest installs these files from the CLI archives:

| Platform | Archive | Contents |
|----------|---------|----------|
| linux amd64 / arm64 | `kaf_<tag>_linux_<arch>.tar.gz` (static musl) | `kaf`, `LICENSE` |
| darwin amd64 / arm64 | `kaf_<tag>_darwin_universal.tar.gz` (one universal binary) | `kaf`, `LICENSE` |
| windows amd64 | `kaf_<tag>_windows_amd64.zip` | `kaf.exe`, `LICENSE` |

Krew links `spec.platforms[].bin` as `kubectl-kaf` in `~/.krew/bin`; because kaf
looks at `argv[0]`, that is all that is needed: no wrapper script, no separate
build. The Krew index requires a license, a homepage, a short description of at
most 80 characters, and archives that are served over HTTPS with a stable
checksum.

## Test a published manifest

Use a temporary Krew installation to try a release before the index lists it.
This needs kubectl, Krew and the GitHub CLI. Run it in a shell where
`kubectl krew version` works.

```sh
(
  set -e
  work=$(mktemp -d)
  trap 'rm -rf "$work"' EXIT
  export KREW_ROOT="$work/krew"
  export PATH="$KREW_ROOT/bin:$PATH"
  gh release download v1.0.0 --repo birdayz/kaf --pattern kaf.yaml --dir "$work"
  kubectl krew install --manifest="$work/kaf.yaml"
  kubectl kaf --help
)
```
