# kubectl plugin and Krew packaging

kaf is also a kubectl plugin: the same binary, invoked as `kubectl-kaf`, runs as
`kubectl kaf ...` (RFC 0007, "kubectl plugin"). The release workflow (docs/releasing.md) builds these archives and the `krew` job of
`publish.yml` runs the krew-release-bot on the manifest once a release is published.
Nothing is published yet; this describes how the plugin behaves and how to package and test it.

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

`packaging/krew/kaf.yaml` is the plugin manifest in the format of the
[krew-release-bot](https://github.com/rajatjindal/krew-release-bot): on each GitHub
release it substitutes the version, archive URLs and checksums and opens a pull
request against [krew-index](https://github.com/kubernetes-sigs/krew-index).
Requirements for the release archives:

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

## Testing a build locally (nothing is published)

```sh
cargo build --release -p kaf
tar -czf /tmp/kaf.tar.gz -C target/release kaf -C ../.. LICENSE
sha256sum /tmp/kaf.tar.gz

# A manifest for this archive: the template with the placeholders filled in.
sed -e 's/{{ .TagName }}/v2.0.0-local/' packaging/krew/kaf.yaml >/tmp/kaf-krew.yaml
# (replace the {{addURIAndSha ...}} lines by `uri: file:///tmp/kaf.tar.gz` and `sha256: <sum>`,
#  and keep only your platform)
kubectl krew install --manifest=/tmp/kaf-krew.yaml --archive=/tmp/kaf.tar.gz
kubectl kaf --help
kubectl krew uninstall kaf
```

Without Krew, any executable called `kubectl-kaf` on the `PATH` works:
`ln -s "$(command -v kaf)" ~/bin/kubectl-kaf`.
