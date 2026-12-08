# Agent Knowledge

Agent Knowledge is a centralized, file-based knowledge store for coding agents
running on multiple machines. Markdown and ordinary attachments are the source
of truth; clients use a restricted SSH interface and never synchronize the Git
repository directly.

The initial implementation is complete. It provides durable request intake, a
single repository writer, optimistic locking, Git history and replication,
Quartz releases, committed reads and search, systemd packaging, and a
single-replica Kubernetes deployment.

## Install

The complete server and administrative CLI is distributed as a tagged Nix
flake for `x86_64-linux` and `aarch64-linux`:

```sh
nix profile install \
  github:neodymium6/agent-knowledge/v0.7.1#agent-knowledge
agent-knowledge --version
```

On Apple silicon, the flake provides a native client package. From a checkout
that includes Darwin support, run `nix build .#agent-knowledge-client`. Home
Manager configurations can add the flake input’s
`packages.aarch64-darwin.agent-knowledge-client` to `home.packages`.

A static client-only binary is attached to each GitHub Release. Select the
archive for `x86_64-unknown-linux-musl` or
`aarch64-unknown-linux-musl`, then verify it with the published
`SHA256SUMS` file. The client requires a system OpenSSH `ssh` executable.

Server containers are published to GHCR for `linux/amd64` and `linux/arm64`:

```text
ghcr.io/neodymium6/agent-knowledge-worker:0.7.1
ghcr.io/neodymium6/agent-knowledge-queue-ingress:0.7.1
ghcr.io/neodymium6/agent-knowledge-gateway:0.7.1
ghcr.io/neodymium6/agent-knowledge-openssh-gateway:0.7.1
ghcr.io/neodymium6/agent-knowledge-storage-bootstrap:0.7.1
ghcr.io/neodymium6/agent-knowledge-client-mcp:0.7.1
```

Images contain no deployment configuration, SSH keys, Git credentials, or
Quartz content. Quartz remains an external, immutable deployment input.

## Architecture

```text
Coding agent
    │ restricted SSH
    ▼
Gateway ── Unix socket ── Queue Ingress ── durable queue
                                               │
                                               ▼
                                      Repository Worker
                                      ├─ Git history/remote
                                      ├─ canonical content
                                      ├─ search indexes
                                      └─ Quartz releases
```

The Gateway cannot write content or open the durable queue. Queue Ingress can
write the queue but cannot read repository content. Only the Worker changes the
canonical content, Git repository, and release store. One request either
commits completely or has no content effect.

See [DESIGN.md](DESIGN.md) for protocols, schemas, storage invariants, recovery,
and the complete security model.

## Client

The full package uses the `agent-knowledge client` namespace. The downloadable
client-only binary exposes the same operations directly as
`agent-knowledge-client`.

```sh
# Full package
agent-knowledge client submit \
  --destination fictional-knowledge \
  --package-root ./fictional-request

# Client-only release binary
agent-knowledge-client status \
  --destination fictional-knowledge \
  --request-id 01K00000000000000000000000

agent-knowledge-client search \
  --destination fictional-knowledge \
  --query "fictional restart" \
  --project fictional-project

agent-knowledge-client get \
  --destination fictional-knowledge \
  --document-id 01K00000000000000000000001

agent-knowledge-client export \
  --destination fictional-knowledge \
  --document-id 01K00000000000000000000001 \
  >bundle.tar
```

Search uses the Worker-published Tantivy index when it matches the committed
revision, returning BM25-ranked results. A configured index that is absent,
stale, or unreadable is a retryable failure. Deployments that omit
`search_index_root` retain the bounded Markdown scan backend.
Indexed titles, bodies, and tags support Japanese word search with embedded
Lindera/IPADIC analysis and width normalization, while excerpts preserve the
original text. See [Japanese search](docs/read-operations.md#japanese-search) for
query behavior and the Worker/Gateway upgrade requirement.

Project discovery lists project summaries or ranks projects by matching document
counts. Add `--hits-per-project 3` in documents mode to include ranked matching
documents and source excerpts with each project. `search`, `search-excerpts`,
`list`, and `recent` accept repeated `--project` flags to select a union of
projects. `context` remains scoped to one project.

Additional read tools provide search excerpts, bounded project context, and
commit-based document history:

```sh
agent-knowledge-client projects --destination fictional-knowledge
agent-knowledge-client projects --destination fictional-knowledge \
  --query backup --search-in documents
agent-knowledge-client search-excerpts --destination fictional-knowledge \
  --project fictional-project --query "fictional restart"
agent-knowledge-client context --destination fictional-knowledge \
  --project fictional-project --maximum-characters 20000
agent-knowledge-client history --destination fictional-knowledge \
  --document-id 01K00000000000000000000001
```

The corresponding MCP tools are `knowledge_projects`, `knowledge_search_excerpts`,
`knowledge_context`, `knowledge_history`, `knowledge_get_at`, and
`knowledge_diff`. See [read operations](docs/read-operations.md) for selection
rules, historical reads, differences, pagination, bounds, and compatibility.

SSH host aliases, identities, host-key policy, and proxies belong in the
client's OpenSSH configuration. The client disables interactive prompts, TTYs,
and forwarding and enforces bounded request, response, and transfer sizes.

The same binary can run as a local STDIO MCP server. It keeps the SSH
configuration and private key on the coding-agent node and exposes committed
list, recent, search, get, request-status, structured create and archive, and
package-submit tools:

```sh
codex mcp add agent-knowledge -- \
  agent-knowledge-client mcp --destination fictional-knowledge
codex mcp list
```

`knowledge_create_document` accepts Markdown and metadata directly, while
`knowledge_archive_document` archives an active mutable document by ID and
revision. Both work over HTTP without a shared filesystem.
`knowledge_submit_package` remains the low-level interface for advanced callers
that already have a complete package directory local to the MCP process. Restart
the MCP client after changing its configuration. Attachment export remains a CLI
operation.

For a same-Pod sidecar, listen only on Pod loopback. MCP is served at `/mcp`
and readiness at `/healthz`; the listener has no authentication and must not be
exposed through a Service or Ingress:

```sh
agent-knowledge-client mcp \
  --destination fictional-knowledge \
  --listen 127.0.0.1:8090
```

Only low-level package submission paths are local to the MCP process. Structured
document creation, archival, and read tools require no shared volume.

A minimal sidecar container is:

```yaml
- name: agent-knowledge-mcp
  image: ghcr.io/neodymium6/agent-knowledge-client-mcp:0.7.1
  args:
    - --destination
    - fictional-knowledge
    - --listen
    - 127.0.0.1:8090
  volumeMounts:
    - name: agent-knowledge-ssh
      mountPath: /var/lib/agent-knowledge-client/.ssh
      readOnly: true
```

Provision that volume with SSH configuration, a private key, and `known_hosts`
readable by image UID/GID `10005:10005`, and mount it only in this sidecar. The
agent container connects to `http://127.0.0.1:8090/mcp` and can check
`/healthz`; do not create a Service or Ingress for this listener.

Request packages contain `request.json` and a `payload/` tree. Their exact
format and path rules are defined in [DESIGN.md](DESIGN.md#14-change-requests).

Server installation, client installation, and client usage skills are bundled
in the skills-only plugin at
[`plugins/agent-knowledge/`](plugins/agent-knowledge/). Resolve the desired
release tag to its exact approved commit, then install that immutable Git
revision through the repository marketplace:

```sh
codex plugin marketplace add neodymium6/agent-knowledge \
  --ref 0123456789abcdef0123456789abcdef01234567
codex plugin add agent-knowledge@agent-knowledge
```

Replace the fictional SHA with a release commit that contains the plugin. A
semantic tag selects a version but is not itself an immutable pin.
The plugin is included from release `v0.1.1`.

## SSH client registry

The server CLI maintains SSH client enrollment in a separate durable registry.
It accepts Ed25519 public keys, retains disabled clients and prior immutable
generations, and rejects duplicate keys. It never stores private keys.

```sh
sudo agent-knowledge admin clients add \
  --registry-root /var/lib/agent-knowledge-access \
  --client-id fictional-node-a \
  --public-key-file ./fictional-node-a.pub

sudo agent-knowledge admin clients list \
  --registry-root /var/lib/agent-knowledge-access
```

The same namespace provides `disable`, `enable`, and optimistic `rotate-key`
operations. `import-authorized-keys` migrates either restricted form described
in `DESIGN.md` as one atomic generation. Registry storage must be owned by the
administrative UID running the command, and its parent path must not be
writable by untrusted users. Create that parent before the first command. The
current OpenSSH deployment continues to use its static root-controlled file
until the registry lookup adapter is configured; registry changes alone do not
change accepted SSH keys.

An optional server-rendered administration UI provides the same add, disable,
enable, and rotate operations without JavaScript:

```sh
agent-knowledge admin clients serve \
  --registry-root /srv/fictional-agent-knowledge-access \
  --socket-path /run/fictional-agent-knowledge-admin/admin.sock
```

The UI is off unless this command runs and does not open a TCP listener. Its
pre-created socket directory must be owned by the process identity and not
writable by group or other users; the socket itself is mode `0660`. It has CSRF
protection but no authentication or TLS. Run a persistent instance as the
dedicated non-root owner of its registry, then grant only the authenticated
same-host reverse proxy access through the socket group. Do not run a
persistent UI as root.

The read-only `access authorized-keys` command is intended for a
root-controlled OpenSSH `AuthorizedKeysCommand`. It validates the configured
registry owner, emits only active keys, and returns no keys unless the requested
login user matches the configured Gateway user. Deployment integration remains
opt-in. The systemd package creates a non-login `agent-knowledge-access` reader
and a root-owned `/var/lib/agent-knowledge-access` registry directory. Enable
lookup only after enrolling a key. OpenSSH requires its command and every
parent directory to be root-owned and not writable by group or other users, so
install a copy outside the Nix store:

```sh
sudo install -d -o root -g root -m 0755 \
  /usr/local/libexec/agent-knowledge
sudo install -o root -g root -m 0555 \
  /nix/var/nix/profiles/agent-knowledge/bin/agent-knowledge \
  /usr/local/libexec/agent-knowledge/authorized-keys-command
```

Repeat the second command after upgrading the package. Then add this to the
existing hardened OpenSSH configuration, using the deployment's actual
Gateway account:

```text
Match User fictional-agent-knowledge-gateway
    AuthorizedKeysFile none
    AuthorizedKeysCommand /usr/local/libexec/agent-knowledge/authorized-keys-command access authorized-keys --registry-root /var/lib/agent-knowledge-access --gateway-config /etc/agent-knowledge/gateway.yaml --trusted-owner-uid 0 --gateway-user fictional-agent-knowledge-gateway --requested-user %u
    AuthorizedKeysCommandUser agent-knowledge-access
```

Validate the complete configuration with `sshd -t` before reloading OpenSSH.
Without this explicit configuration, the static file remains the authentication
source.

## Linux systemd deployment

The Nix package contains hardened Worker and socket-activated Queue Ingress
units plus `sysusers.d` and `tmpfiles.d` definitions. A normal deployment:

1. installs the release's exact commit into a stable system profile;
2. creates the packaged Worker and Queue Ingress accounts;
3. provisions one dedicated forced-command Gateway account;
4. installs root-controlled Worker and Gateway configuration;
5. runs `admin bootstrap-storage` once as root;
6. links the packaged units and tmpfiles definition; and
7. enables the socket and Worker service.

The example Kubernetes configuration files are also valid schema references
for a conventional host. Replace their fictional identities and paths before
installing them:

```text
deploy/kubernetes/config/worker.yaml
deploy/kubernetes/config/gateway.yaml
```

The Gateway account must use `agent-knowledge-gateway` as its primary group,
`agent-knowledge-ingress` as its only supplementary group, and
`agent-knowledge-ssh-shell` as its login shell. Keep password authentication
disabled and attach a forced command to every authorized key:

```text
restrict,command="akg-v1 /etc/agent-knowledge/gateway.yaml fictional-node-a" ssh-ed25519 <public-key>
```

Initialize and start the default storage layout with:

```sh
sudo agent-knowledge admin bootstrap-storage \
  --config /etc/agent-knowledge/worker.yaml \
  --gateway-owner fictional-agent-knowledge-gateway
sudo systemctl enable --now agent-knowledge-queue-ingress.socket
sudo systemctl enable --now agent-knowledge-worker.service
```

Deploy the configured Quartz launcher before starting the Worker. Sites using
paths outside `/var/lib/agent-knowledge` must provide matching systemd
drop-ins. Never use the Worker or Queue Ingress accounts for SSH.

## Kubernetes deployment

`deploy/kubernetes` is a security-hardened, single-Pod StatefulSet base. It is
not directly deployable because it intentionally omits site-specific storage,
Quartz content, SSH keys, host keys, and credentials.

Create an overlay that supplies:

- a `ReadWriteOncePod` volume with the required POSIX, rename, sync, inode, and
  `flock` semantics;
- immutable Quartz and SSH resources;
- the Gateway's forced-command authorized keys;
- required scheduling/cgroup isolation; and
- deployment-specific configuration and credentials.

Review the rendered overlay before applying it:

```sh
kubectl kustomize deploy/kubernetes
kubectl apply -k /path/to/reviewed-overlay
```

The supported Kubernetes baseline is 1.33 or newer with
`supplementalGroupsPolicy`. Horizontal scaling and multiple Repository Workers
are not supported.

## Operations

Inspect a deployment without changing it:

```sh
agent-knowledge admin status \
  --config /etc/agent-knowledge/worker.yaml \
  --maximum-queue-entries 100000 \
  --timeout-seconds 30
```

Preview and prune inactive derived releases:

```sh
agent-knowledge admin prune-releases \
  --config /etc/agent-knowledge/worker.yaml \
  --dry-run
agent-knowledge admin prune-releases \
  --config /etc/agent-knowledge/worker.yaml
```

Cold backups must be taken while the Worker, Queue Ingress socket, and existing
Gateway sessions are stopped. Back up all five durable sibling roots together
and preserve owners, modes, and links. A restored copy has new filesystem
identities and must be validated and rebound before services restart:

```sh
sudo agent-knowledge admin rebind-restored-storage \
  --config /etc/agent-knowledge/worker.yaml \
  --gateway-owner fictional-agent-knowledge-gateway
```

Configuration, Quartz, SSH material, and Git credentials are separate backup
inputs. Detailed migration and recovery rules are in
[DESIGN.md](DESIGN.md#16-durable-queue).

## Development

Enter the pinned environment and install repository hooks:

```sh
direnv allow
just init
```

Common checks:

```sh
just check                 # source, package, and image checks
just test-systemd-e2e      # NixOS VM and reboot
just test-kubernetes-e2e   # disposable kind cluster
just test-recovery-e2e     # cold backup and restore
```

The CI matrix covers native `x86_64-linux` and `aarch64-linux` packages,
restricted OpenSSH, privilege separation, real Quartz, systemd, Kubernetes,
and cold recovery.

## Release process

Releases use semantic tags such as `v0.1.0`. The tag must match the workspace
version and point to a commit on `main`. Tag CI rebuilds the client archives and
server images, verifies checksums and both architectures, publishes versioned
GHCR manifests, and prepares a draft GitHub Release. The draft is published
only after every tag check succeeds.

New GHCR packages start private. Set each package to public once before
publishing the first release; subsequent versioned images retain that setting.

Pre-1.0 releases may change command and configuration interfaces. Durable
format changes remain explicit and fail closed; release notes identify any
required migration. Downgrades are unsupported unless a release says
otherwise.

Changes are recorded in [CHANGELOG.md](CHANGELOG.md). Security reports follow
[SECURITY.md](.github/SECURITY.md).

## License

Licensed under the [Apache License 2.0](LICENSE).

See [client and Gateway versions](docs/versions-and-updates.md) for version,
capability, and stable release reporting through CLI and MCP.
