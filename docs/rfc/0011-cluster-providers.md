# RFC 0011: Cluster providers

- Status: Accepted (partially implemented)
- Created: 2026-12-14
- Depends on: RFC 0002, RFC 0003, RFC 0007
- Amends: RFC 0002 (cluster commands, open question 1), RFC 0003 (cluster management in the TUI and desktop app), RFC 0007 (Kubernetes as a provider, open question 2)

Sources for the Redpanda Cloud parts are public: the rpk source in
github.com/redpanda-data/redpanda (`src/go/rpk/pkg`, dev @ `d9944871`). rpk is
BSL-licensed: kaf reimplements against the public API and copies no code.

## Summary

- Two nouns, no top-level command per platform:
  - `kaf provider` sets up providers: add, log in, status, remove.
  - `kaf clusters` manages clusters: list, discover, import from a provider, add by hand,
    edit, remove, sync.
- A **provider** is a configured, named *instance* of a provider *type*. It knows about
  clusters: it can log in, discover clusters, build config entries, resolve credentials,
  supply a network route and refresh saved entries.
- Instance granularity follows the platform's identity boundary:
  - **redpanda-cloud:** one provider per Redpanda Cloud **organization**. Login tokens are
    org-scoped.
  - **k8s:** one per kube context.
  - **msk:** one per AWS account (profile) plus its regions.
- Kubernetes already is a provider in all but name. It gets ported with no behavior change.
- Kafka auth on Redpanda Cloud:
  - **Serverless:** OAUTHBEARER with the org's Cloud token. No user to create. This is
    what the redpanda-cloud provider covers.
  - **Dedicated and BYOC:** not discovered. Their Kafka listeners reject the Cloud token,
    and kaf stays read-only against Redpanda Cloud, so it creates no SCRAM users either.
    They are added by hand with `kaf config add redpanda`.
- TUI and desktop get the same two things: a provider setup screen and cluster management.
  Both need the onboarding code moved from `kaf-cli` into `kaf-core` first.
- Two small bugs to fix before any of this:
  - `config import rpk` broke serverless profiles (fixed, see "Bug: serverless rpk profiles").
  - OAUTHBEARER can't send an `audience`.

## Concepts

### Provider type and provider instance

| | Provider **type** (built in) | Provider **instance** (configured) |
|---|---|---|
| What | Code that speaks one platform | One identity on that platform |
| Examples | `redpanda-cloud`, `k8s`, `msk`, later `confluent`, `eventhubs` | `acme` (Redpanda org "Acme"), `prod-eu` (kube context), `aws-prod` (AWS profile `prod`, eu-west-1 + us-east-1) |
| Lives in | a crate behind a Cargo feature | `providers:` in the config |
| Managed by | kaf releases | `kaf provider` |

Type IDs follow the existing `config add` subcommands (`k8s`, `msk`, `confluent`,
`eventhubs`), except `redpanda-cloud`: plain `redpanda` would be ambiguous with the Redpanda
Operator, which is a kind of the k8s provider. The cluster entry field `provider:` is a
platform hint for doctor and console links and keeps its existing values (`redpanda` for
Redpanda Cloud entries).

### What a provider can do

All optional; `kaf provider ls` shows which a type supports.

| Capability | k8s (exists) | redpanda-cloud | msk | confluent (later) |
|---|---|---|---|---|
| login | kubeconfig (delegated) | rpk's login (delegated, `rpk cloud auth token`) | AWS credential chain (delegated) | Cloud API key / SSO |
| discover | Strimzi, Redpanda Operator, CFK, Services | serverless clusters across resource groups | `ListClustersV2` per region | environments, clusters |
| entry | listener + KafkaUser → entry | seed brokers, SR, Cloud token | `GetBootstrapBrokers` for IAM/SCRAM/TLS | bootstrap + API key |
| credentials | `k8s-secret:` | `provider:<name>` token | IAM (exists) | API key in keyring |
| create user | (not planned) | (no: read-only) | (no) | API key create |
| route | `k8s://ctx/ns` port-forward | none | none | none |
| refresh | by `ns/name` | by cluster ID | by ARN | by cluster ID |

Routing stays orthogonal. `via` schemes are transports (`kaf_tunnel::Dialer`). A provider may
contribute one (k8s does) and pick the default route for clusters it discovers. `ssh://` and
`socks5://` belong to no provider, so a private Redpanda Cloud or MSK cluster can still go
through an SSH bastion.

### Kubernetes is the provider; operators are kinds

Strimzi, the Redpanda Operator, Confluent for Kubernetes and plain Services are **not**
separate providers. They are *kinds* that the k8s provider discovers, shown in the
`KIND` column and stored in `source.kind`.

A provider is drawn at the boundary of identity, reachability and credentials. For every
operator those are the same thing:

| | k8s (context) | Strimzi | Redpanda Operator | CFK | plain Service |
|---|---|---|---|---|---|
| identity | kubeconfig context | same | same | same | same |
| route | `k8s://ctx/ns` | same | same | same | same |
| credentials | `k8s-secret:` | same (KafkaUser secrets) | same (User secrets) | same | same |
| discovery | | CRDs | CRDs | CRDs | Services |

Splitting them would cost us:

- **One login, configured N times.** A context with Strimzi and Redpanda would need two
  providers that hold the same context, namespaces and route, and drift apart.
- **Double discovery.** The discovery code already folds a cluster's Services into its CR
  (`kaf-k8s/src/discover/services.rs`). Two providers would report the same cluster
  twice, or need to coordinate.
- **Homeless clusters.** A plain StatefulSet behind a Service belongs to no operator but
  still needs a provider.

Operators are therefore a discovery plugin inside the k8s provider (`kaf_k8s::Source`
today). The k8s provider takes an optional filter:

```yaml
providers:
  - name: prod-eu
    type: k8s
    context: prod-eu
    namespaces: [kafka]
    kinds: [strimzi, redpanda]     # redpanda = the Redpanda Operator; default: all; plain Services are kind "service"
```

`kaf clusters discover prod-eu --kind strimzi` filters per call.

The rule for new providers: **a platform with its own API and identity is a provider, even
if it runs on Kubernetes.** For example, Redpanda Cloud BYOC runs on Kubernetes in the
customer's account, but kaf reaches it through the Cloud API and Cloud credentials, so it is
`redpanda-cloud`, not `k8s`. An operator that only adds CRDs to a cluster is a kind.

## Config

```yaml
providers:
  - name: acme                     # default: slug of the org name
    type: redpanda-cloud
    org-id: 7f3c…                  # identity; checked against every token
    org-name: Acme
    login: rpk                     # the only login (sso later)
  - name: prod-eu
    type: k8s
    context: prod-eu
    namespaces: [kafka]            # empty = all namespaces
  - name: aws-prod
    type: msk
    profile: prod
    regions: [eu-west-1, us-east-1]

clusters:
  - name: acme/default/sandbox
    provider: redpanda             # existing platform hint, values unchanged (doctor, links)
    source: {provider: acme, id: <cluster-id>, kind: serverless, network: public}
    brokers: [….serverless….:9092]
    security-protocol: SASL_SSL
    SASL: {mechanism: OAUTHBEARER, token: provider:acme}
    schema-registry-url: https://…
    schema-registry: {auth: bearer, token: provider:acme}
  - name: k8s/kafka/my-cluster     # existing entries keep working unchanged
    provider: k8s
    source: {provider: prod-eu, id: kafka/my-cluster, kind: strimzi}
    via: k8s://prod-eu/kafka
    …
```

- **Providers hold identities, never tokens.** Tokens stay in memory or the OS keychain.
  A `kaf config view` of the file is safe to share.
- **`source:` links an entry to its provider.** It makes the entry refreshable (`clusters
  sync`) and groups it in the UIs. Hand-written entries have none and behave as today.
- **`provider:<name>` is a generic credential reference**, next to `env:`, `cmd:`,
  `keyring:` and `k8s-secret:`. It is resolved per new Kafka connection and SR request,
  and refreshed before expiry (audit S4). For redpanda-cloud it yields the org's Cloud token.
- **Entries are self-contained**: brokers, TLS and SASL are written out. An entry keeps
  working if the Cloud API is down. Only token-backed auth needs the provider at connect
  time.
- **Names default to `<provider-name>/<path>`**, e.g. `acme/<rg>/<cluster>` or
  `aws-prod/<region>/<cluster>`. k8s keeps `k8s/<ns>/<name>` for compatibility. `--name`
  overrides.

### Redpanda: one provider per org

- A Cloud token is minted for one organization (rpk keys `cloud_auth` entries by org ID
  plus login kind, and swaps profiles when the browser login lands in another org).
- On `provider add`, kaf calls `GET /v1/organizations/current` and stores
  `org-id` and `org-name`. On every token use it checks the token is still for that
  org. A login that lands in another org fails with "logged in to org X, provider acme is
  org Y". kaf never silently re-points the provider.
- `login: rpk` asks rpk for the token: `rpk cloud auth token` (`KAF_RPK` overrides the
  binary; argv, no shell; the token is never logged). The command is rpk's public interface,
  so kaf keeps working when `rpk.yaml`'s format changes. kaf checks `exp` and `aud`
  locally, then the org (one call per token). Only when rpk's current login is another org
  (or expired) does kaf read that org's `cloud_auth` entry from `rpk.yaml`, by org ID, so
  several orgs work at once without switching rpk. If neither gives a valid token, the error
  names both ways out: `rpk cloud login` or `rpk cloud auth use <org>`.
- Without rpk on `PATH` (desktop apps started from a launcher often lack the user's `PATH`),
  kaf uses `rpk.yaml`'s saved login for the org; if that is missing or expired too, the error
  names `rpk cloud login` and `KAF_RPK`.
- Listing orgs (`provider add`, suggestions) reads identities from `rpk.yaml` (name,
  `org_id`, kind), never tokens.
- No service-account login: humans log in with rpk, and kaf makes no auth-server calls.

## CLI

### `kaf provider`: setting up providers

```sh
kaf provider ls                                   # name, type, identity, login state, cluster count
kaf provider add redpanda-cloud [NAME] [--org ID|NAME]
                                                  # rpk's login for the org, reads it, saves; NAME defaults to org slug
kaf provider add k8s [NAME] [--context C] [-n NS ... | -A]
kaf provider add msk [NAME] [--profile P] --region R ...
kaf provider login NAME                           # re-authenticate (sso, later)
kaf provider status [NAME]                        # identity, token expiry, API reachable; never a token
kaf provider edit NAME [--rename N] [...]         # change settings; renaming rewrites source.provider
kaf provider remove NAME [--with-clusters]        # confirms; by default entries stay and lose source:
```

- Without `--org` on a terminal, `provider add redpanda-cloud` picks among rpk's orgs;
  off a terminal it takes rpk's current login (or the only one).
- `provider remove` is destructive, so it follows the usual rules: it confirms on a TTY,
  `-y` skips the prompt, and it refuses off a TTY without `-y`. It also deletes keychain
  secrets the provider stored.

### `kaf clusters`: managing clusters

```sh
kaf clusters                                      # = ls: configured clusters, grouped by provider
kaf clusters discover [PROVIDER] [-o …]           # what providers see, with an ADDED column
kaf clusters import PROVIDER [CLUSTER ...] [--all] [--name N]
      [--user U --password P] [--network public|private] [--listener L]
kaf clusters add                                  # wizard: from a provider or by hand
kaf clusters add NAME -b HOST:PORT [auth flags]   # manual, = config add-cluster
kaf clusters edit NAME | rename OLD NEW | remove NAME | use NAME
kaf clusters sync [NAME | --provider P]           # refresh entries from their source; flag deleted clusters
```

`clusters discover` uses the same table for every provider (`Table`/`Out::list`; the name
column is the would-be entry):

```
PROVIDER  PATH                 KIND        STATE  NETWORK  AUTH         BOOTSTRAP                  ADDED
acme      default/sandbox      serverless  ready  public   cloud-login  ….serverless….:9092        acme/default/sandbox
acme      prod/events          serverless  ready  private  cloud-login  ….serverless….:9092        -
prod-eu   kafka/my-cluster     strimzi     ready  cluster  scram        my-cluster-kafka-bootstrap…  k8s/kafka/my-cluster

Import one with: kaf clusters import acme prod/events
```

- **Serverless imports need no flags**, so `kaf clusters import acme --all` is one command.
  `--user/--password` are refused for them: the Cloud login is the Kafka login.
- **Dedicated and BYOC** clusters are not listed; `clusters discover` says how to add them
  by hand (`kaf config add redpanda NAME --bootstrap … --user … --password …`).

### Compatibility (kaf 0.2 and current 1.0 commands)

Everything keeps working as an alias; help text points to the new spelling.

| Existing | New |
|---|---|
| `config get-clusters`, `config ls`/`select-cluster` | `clusters` (picker on TTY stays on `select-cluster`) |
| `config use-cluster` | `clusters use` |
| `config add-cluster`, `config add generic` | `clusters add NAME -b …` |
| `config add` (wizard) | `clusters add` |
| `config add redpanda NAME --bootstrap …` | `clusters add` (manual); the Cloud path is `clusters import <provider>` |
| `config add k8s [NS/]NAME` | `clusters import <k8s-provider> NS/NAME`; works without a configured provider (current context) |
| `config remove-cluster` | `clusters remove` |
| `config import rpk/ccloud/properties` | stays; file imports aren't providers |
| `kaf k8s ls` | `clusters discover` on an implicit k8s provider for the current context |

A k8s provider is implicit: while no provider of type `k8s` is configured, every kube
context acts as one, named after the context (configuring a `redpanda-cloud` provider does
not take this away). The current context is the default for discovery, so today's zero-config
`kubectl kaf` behavior stays. An entry whose `source.provider` names a context stays
refreshable after a context switch, and matches the entry's `via: k8s://<context>/…`.

## Code shape

- `kaf-core/src/provider.rs`: the trait, `Discovered`, `EntryChoice`, the instance config
  and the type registry. It does no printing or prompting.

```rust
pub trait ProviderType: Send + Sync {
    fn id(&self) -> &'static str;                          // "redpanda-cloud"
    fn caps(&self) -> Caps;                                // LOGIN | DISCOVER | ROUTE | CREATE_USER
    fn open(&self, cfg: &ProviderConfig) -> Result<Box<dyn Provider>>;
    fn setup(&self, how: SetupInput) -> Result<Box<dyn LoginFlow>>; // provider add / login
}

pub trait Provider: Send + Sync {
    async fn status(&self) -> Result<Status>;              // identity, expiry; never a token
    async fn discover(&self) -> Result<Discovery>;         // clusters + warnings
    fn entry(&self, d: &Discovered, c: &EntryChoice) -> Result<Entry>; // entry + notes
    async fn refresh(&self, saved: &Cluster) -> Result<Refresh>;       // Unchanged | Changed(diff) | Gone
    fn credentials(&self) -> Option<Arc<dyn TokenSource>>; // for provider:<name> references
}
```

- **`LoginFlow` is non-blocking.** `start()` returns `{verification_url, user_code}` or
  `Done`, then `poll()`. The CLI prints it, the TUI shows an OSC 8 link and the desktop
  opens the browser. Delegated logins (k8s, AWS) return `Done` or an error naming the
  command to run.
- **Crates per type**, behind features: `kaf-k8s` (exists), `kaf-redpanda-cloud`, `kaf-aws` (the
  AWS SDK that RFC 0002 already plans for MSK).
- **Ported code:** `kaf_k8s::DiscoveredCluster` and `kaf-core/src/k8s.rs` become the k8s
  type, with the same output.
- **Token sources:** `SaslSpec::OAuthBearerProvider` in `kaf-client` over krafka's
  `sasl_oauthbearer_provider`, and a provider-backed `RegistryAuth` in `kaf-codec`.

## TUI and desktop

Before this RFC both only read the config ("Add clusters with `kaf config add` in the CLI", RFC 0003). The TUI and the desktop app implement the steps below.

1. **Onboarding moves into `kaf-core`.** `kaf-cli/src/cmd/config/add.rs::add` (validate →
   detect registry → store secrets → upsert → save → check) prints with `eprintln!`. It
   becomes a core API returning notes, warnings and check results. `kaf provider`,
   `kaf clusters`, the TUI and the desktop app all call it.
2. **Config writes** are atomic replaces that keep unknown keys. Front ends reload when the
   file changes underneath them.
3. **Provider discovery and import:**
   - **Local identities.** Detection reads local files only. The TUI offers individual
     kube contexts and rpk organizations as one-action suggestions. The desktop sidebar
     shows no suggestions. Only **+ → From a provider** requests local identities, grouped
     by provider type. Choosing a type opens discovery in the main pane without contacting
     a service. **Test and discover** checks the selected identity and lists its clusters.
     **Add provider** saves the tested settings and makes those results available for import.
   - **Discovery runs on its own.** Opening the cluster list discovers every configured
     provider in the background (cached, no UI-thread I/O, no spinner under 150 ms per
     RFC 0003). Results appear in place as dimmed rows under their provider.
   - **Import is one action.** Enter or click imports a cluster; multi-select or "Import
     all" imports many. Serverless and k8s clusters with discoverable users need no
     questions; otherwise the UI asks inline for a user and password, then runs the check.
   - **Failures explain themselves in place:** expired login (with a re-login action),
     forbidden namespaces, a private network that needs a `via`.
4. **Providers screen** (TUI; in the desktop app the provider heading's menu carries the
   same actions, and "+" adds providers):
   - lists instances with their login state;
   - "add provider" runs the `LoginFlow`;
   - re-login, edit and remove.
5. **Clusters screen:**
   - grouped by provider (k8s per context, Redpanda per org, MSK per account), with
     hand-written entries under "Configured";
   - discovered but not imported clusters show as dimmed rows; enter imports one;
   - add by hand, edit, rename, remove (type the name), read-only, color, sync.

   This finishes RFC 0007's "TUI grouping by source" and item 1 of RFC 0003's desktop scope.

TUI keys (implemented):

| View | Keys |
|---|---|
| Clusters (`5`) | `enter` switch to a cluster, import a dimmed one, add a suggestion or discover a provider again; `space` mark; `i` import the marked (or selected); `I` import everything the provider under the cursor found; `a` add by hand; `e` edit; `R` rename; `d` remove (type the name); `w` toggle read-only; `S` sync the cluster or provider under the cursor; `P` Providers; `r` refresh and discover again |
| Providers (`P`) | `enter` add a suggestion or show the provider's clusters; `a` add k8s; `e` edit; `d` remove (type the name; "Remove all" unticked by default); `L` log in; `r` refresh; `esc` back |

Implementation notes (TUI):

- Suggestions for provider types this build doesn't have are hidden, not shown as "coming".
- `read-only` protects a cluster's data, not its config entry: toggling it, editing and
  removing the entry still work.
- Discovery results are cached for five minutes; a refresh keeps the last result on screen.
- Every change re-reads the config and saves only if the file is unchanged since that read;
  the file is watched and reloaded, and an invalid file keeps the last good config.
- Keychain writes record what each entry held, so a failed or refused save restores it.

Desktop actions (implemented):

| Action | Desktop input |
|---|---|
| Import | click or Enter on a dimmed row |
| Mark | Ctrl/Cmd-click, Shift-click or Space |
| Import marked | `i` |
| Import all | Shift-I or **Import all** |
| Add provider or cluster | **+** or `a`, then **By hand** (default) or **From a provider** |
| Test before adding | **Test** or Enter in a text field |
| Discover again | `r` |
| Menu | right-click or Shift-F10 |
| Focus sidebar | Ctrl/Cmd+0 |

Implementation notes (both):

- The manager (discovery, imports, provider and cluster changes) lives in `kaf_core::manage`;
  front ends supply their wording and connectivity check.
- The desktop app discovers only configured providers at startup and every five minutes.
  A local context alone is not consent to run its authentication plugin or contact its API.
  This does not change implicit contexts in the CLI or TUI.
- Desktop **Test** checks broker metadata and topic access for a cluster, or runs discovery
  for a provider. Neither writes the kaf config or stores credentials. Edits invalidate the
  result, including a check still in flight. A provider preview is not an import source until
  the user adds it. A manual entry can still be saved without a successful check.
- A desktop cluster slot's entry never changes: an edited entry gets a new slot, so late
  answers can't reach it. Rows follow config order.
- Adding a provider other than k8s works through suggestions only for now.

## Later: live providers

A provider can be marked live (`live: true`). Its discovered clusters then join the cluster
list without an import, from an on-disk cache refreshed in the background with no UI-thread
I/O. `-c acme/default/sandbox` resolves through the cache. Serverless clusters work as is;
clusters that need a user ask for credentials on first use, which makes them real entries. This settles
RFC 0007 open question 2 for every provider. It is deferred because it changes name
resolution and offline behavior for every command.

## Redpanda Cloud: findings

### What exists in kaf

- `config add redpanda NAME --bootstrap --user --password`: SASL_SSL, SCRAM-SHA-256, SR
  reuses the Kafka creds (`kaf-core/src/onboarding.rs::redpanda`).
- `config import rpk [PROFILE]` reads `rpk.yaml` (`onboarding.rs::import_rpk`).
- OAUTHBEARER static token and client credentials (`kaf-client/src/auth.rs`); SR bearer auth
  (`kaf-codec` `RegistryAuth::Bearer`, static).
- Doctor hints and console links already detect `*.cloud.redpanda.com`.
- This answers RFC 0002 open question 1 ("Cloud API logins … 1.0 or 1.1?").

### Bug: serverless rpk profiles

rpk writes serverless profiles with `kafka_api.sasl.mechanism: CLOUD-OIDC` and no user
(`cli/profile/create.go::fromVirtualCluster`). It sends the org's Cloud token as OAUTHBEARER
to Kafka (`kafka/client_franz.go`) and as a Bearer token to SR and the Admin API.

`import_rpk` drops SASL when `user` is empty and writes `security-protocol: SSL`, an entry
that can never authenticate. Its warning also asks for a SCRAM user, which is wrong for
serverless. Fixed: a serverless `CLOUD-OIDC` profile gets OAUTHBEARER with
`token: provider:<name>` when a redpanda-cloud provider for its org exists; otherwise the
stopgap `token: cmd:rpk cloud auth token` (rpk's current login, which expires and may be
for another org; the import warns and, with the redpanda-cloud feature, suggests
`kaf provider add redpanda-cloud`). Either way the registry gets the token over HTTPS only.

### Gap: OAuth `audience`

The Cloud client credentials grant needs `audience=cloudv2-production.redpanda.cloud`
(`oauth/providers/auth0/api.go`). Add `audience` (or generic extra token parameters) to
`SASL`. krafka already has `form_parameter`.

### How rpk does it

**Login** (`cli/cloud/login.go`, `oauth/`):
- SSO: a device-code flow against `cloud-api.prd.cloud.redpanda.com` (`/oauth/device/code`,
  then poll `/oauth/token`), using rpk's own public client ID.
- Client credentials: `auth.prd.cloud.redpanda.com/oauth/token` with the audience above.
  Inputs come from flags, `RPK_CLOUD_CLIENT_ID/SECRET` or `rpk.yaml`.
- Tokens are JWTs. rpk checks `exp`, `aud` and `azp` locally. Device-flow tokens aren't
  refreshed (re-login). Client credentials are refreshed only if the secret is saved.

**Storage** (`config/rpk_yaml.go`):
- `cloud_auth[]`: `name, organization, org_id, kind, auth_token, client_id, client_secret`
  (kaf reads the identities, and `auth_token` only as the other-org fallback).
- The current login is `current_cloud_auth_org_id/kind`.
- Cloud profiles carry `from_cloud` and `cloud_cluster` with `resource_group, cluster_id,
  cluster_name, auth_org_id, auth_kind, cluster_type, cluster_url`.

**Control Plane API** (`publicapi/`):
- ConnectRPC at `api.redpanda.com` with a Bearer token. kaf does not use it: the Connect paths
  answer 404 in production, only the REST gateway under `/v1` works.
- `controlplane.v1` `ClusterService`, `ServerlessClusterService` and `ResourceGroupService`,
  plus `iam.v1` `OrganizationService.GetCurrentOrganization`.
- Lists are paginated. The schema is public on BSR (`buf.build/redpandadata/cloud`).

**Cluster → profile** (`cli/profile/create.go`):
- **Dedicated/BYOC:** `kafka_api.seed_brokers`, `kafka_api.mtls.enabled`,
  `schema_registry.url` and `dataplane_api.url`. There is no Kafka auth: the user creates a
  SASL user.
- **Serverless:** `seed_brokers` or `private_seed_brokers` by
  `networking_config.public/private` (prompt if both), TLS, `CLOUD-OIDC`.

### The redpanda-cloud provider type

kaf is **read-only against Redpanda Cloud** and uses the smallest API surface that gets it
into a cluster. The client can only issue `GET`, on these paths of the REST gateway (the
Connect paths answer 404 in production):

- `/v1/organizations/current` (the org check),
- `/v1/resource-groups` (resource group names for entry paths),
- `/v1/serverless/clusters` and `/v1/serverless/clusters/{id}` (discover, refresh, doctor).

Nothing else: no Data Plane, no dedicated cluster listing, no auth-server request. A test
server that refuses every other request drives provider add, status, discover, import and
sync.

- **setup:** rpk's login for the org (`--org ID|NAME`, else rpk's current login); `--sso`
  waits for a kaf OAuth client ID, borrowing rpk's is off the table.
- **discover:** the org's serverless clusters across resource groups, with hand-written serde
  types for the few fields needed. Hidden env overrides for the API URL and the token
  audience (`KAF_REDPANDA_API_URL`, `KAF_REDPANDA_AUDIENCE`) point kaf at a mock server or
  another Cloud environment.
- **entry:** SASL_SSL OAUTHBEARER with `provider:<name>` for Kafka and bearer
  `provider:<name>` for SR. Public `seed_brokers` by default; a cluster with only private
  networking (`networking_config.public` disabled) uses `private_seed_brokers` with a `via`
  hint; with both, `--network private` picks the private one.
- **doctor:** before the Kafka steps, check the provider (org, login, token expiry), then that
  the cluster exists and is ready, then the network type. A rejected token gets a
  "token expired / wrong org" hint.

### Dedicated and BYOC clusters

Out of scope for the provider. Their Kafka listeners reject the Cloud token: SASL
OAUTHBEARER fails with `UNSUPPORTED_SASL_MECHANISM`, and `GET /v1/clusters/{id}` shows
`kafka_api.sasl.enabled` with SASL (SCRAM) as the listener's auth mode. They need SCRAM
users, and creating one is a write to Redpanda Cloud (Data Plane users and ACLs), which kaf
doesn't do. They are added by hand with a user made in the Redpanda Cloud console or with rpk:
`kaf config add redpanda NAME --bootstrap HOST:PORT --user USER --password PASSWORD`. The
discover output, the TUI and the desktop app say so.

### Live findings

Checked against production with an rpk login, Kafka Metadata only:

- Serverless: SASL_SSL with OAUTHBEARER and the rpk Cloud token returns the brokers.
- Dedicated and BYOC: the same token fails with `UNSUPPORTED_SASL_MECHANISM`.
- The Control Plane answers on the REST gateway only; cluster listings omit
  `dataplane_api` and `redpanda_console`, `GetCluster` has them.
- rpk writes its logins under `cloud_auth` in `rpk.yaml`; kaf also accepts `cloud_auths`.

## MSK fit check

MSK needs no new concept:
- one provider per AWS profile plus regions;
- login is the AWS credential chain (delegated);
- discover is `ListClustersV2` per region;
- entry is `GetBootstrapBrokers` for the chosen auth (IAM exists; SCRAM; TLS);
- refresh is by ARN.

Private VPC brokers use `via: ssh://` (exists). RFC 0002's planned `config add msk
--cluster-arn` becomes `clusters import aws-prod <ARN|REGION/NAME>`.

## Tests

- **Unit, per type:**
  - fixtures → `Discovered` → entry;
  - refresh diffs;
  - the org check (a token for another org is rejected);
  - the rpk token source (a fake rpk: valid, expired, another org with and without the
    rpk.yaml fallback, rpk missing or failing) and the rpk.yaml reader;
  - the read-only surface: a test server that refuses anything but the allowed `GET`s;
  - the `CLOUD-OIDC` import fix;
  - the login state machine against a local mock server;
  - redaction: no token in `Debug`, errors, `config view` or `-o json`.
- **Shared:** a fake provider type drives `kaf provider` / `kaf clusters` end to end and the
  TUI and desktop flows headless.
- **Compatibility:** every alias in the table above is covered by the `compat_0_2.rs` test.
- **Live**, nightly:
  - Redpanda Cloud with the developer's rpk login, gated on `KAF_TEST_REDPANDA_CLOUD_RPK=1`
    (optional `KAF_TEST_REDPANDA_CLOUD_ORG`, `KAF_TEST_REDPANDA_CLOUD_SERVERLESS_CLUSTER`).
    Read-only: provider add, status, discover, import, Kafka Metadata and SR `GET /subjects`;
  - MSK, gated on an AWS profile;
  - both skipped when unset.

## Phases

0. **Bugs:** add OAUTHBEARER `audience`, and import `CLOUD-OIDC` (stopgap `cmd:` token).
1. **Core:**
   - `providers:`, `source:` and the `provider:<name>` reference;
   - the trait and registry, with k8s ported (implicit current-context provider, no behavior
     change);
   - onboarding moved into `kaf-core`;
   - `kaf provider` and `kaf clusters` with all compatibility aliases.
2. **redpanda-cloud type:**
   - rpk-backed setup;
   - serverless discover and import, read-only against Redpanda Cloud;
   - token source for Kafka and SR;
   - sync and doctor.
3. **TUI and desktop:** the providers screen and cluster management. Done for the TUI and the
   desktop app.
4. **More types and features:** msk, and SSO once kaf has a client ID.
5. **Live providers.**

This RFC answers RFC 0002 open question 1 (Cloud API logins are in scope, as providers)
and RFC 0007 open question 2 (discovered clusters appear without an import once providers
are live, phase 5).

## Open questions

1. **Singular or plural:** kaf pairs plural list commands with singular management
   commands (`topics`/`topic`, `groups`/`group`, `nodes`/`node`). Should these be
   `clusters` (list) + `cluster add|import|…`, and `providers` + `provider add|…`, to match?
   This proposal uses `kaf clusters <verb>` and `kaf provider <verb>` as asked, with the
   other spelling as an alias.
2. **`provider remove` default:** keep the imported entries (proposed), or remove them with
   the provider?
3. **SSO:** can a public OAuth client ID be registered for kaf (device flow or PKCE
   loopback)? Until then, SSO users go through `rpk cloud login`, which kaf reuses per org.
4. **Dedicated/BYOC and Cloud tokens:** do these Kafka listeners accept Cloud OIDC tokens?
   Answered: no (see "Live findings"). The provider covers serverless clusters; dedicated and
   BYOC stay manual.
5. **Live providers:** default on for new providers, or opt-in?
