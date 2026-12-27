# GitLab merge requests

The session pull request panel shows GitLab merge requests using `glab` or a
GitLab token on the execution host. To use an existing CLI login:

```sh
glab auth login --hostname gitlab.com
glab auth status --hostname gitlab.com
```

Omnigent uses the CLI's existing credentials. It does not require a GitLab OAuth
connection in Omnigent. Install and authenticate `glab` inside a sandbox when
that sandbox runs the session.

The GitHub CLI (`gh`) is not required.

## Private instances and remotes

Sign in to each private GitLab instance with `glab` on the execution host:

```sh
glab auth login --hostname git.example.com
```

Omnigent discovers hosts from the CLI's config file. No Omnigent host
setting or OAuth connection is needed. It follows `GLAB_CONFIG_DIR`, the legacy
`~/.config/glab-cli` directory, and glab's platform-specific XDG config search
order. Host changes take effect without restarting the runner. After logout,
the host stays recognizable so existing MRs can still be selected or removed;
API reads show the sign-in hint until credentials are restored.
GitHub, GitLab, and Azure DevOps remotes can coexist in one checkout.

For a web origin with a nondefault HTTPS port, include that port when signing in:

```sh
GITLAB_HOST=git.example.com:8443 glab auth login --api-host git.example.com:8443
```

The host selection above applies only to the login command. `glab` saves the
authority including its port; Omnigent reads it on subsequent requests. A
separate `api_host` remains glab's API routing setting, not an additional web
origin. GitLab.com is supported by default. Nested groups and project-local MR
numbers are preserved:

```text
https://git.example.com:8443/company/team/project.git
git@git.example.com:company/team/project.git
https://git.example.com:8443/company/team/project/-/merge_requests/42
```

An SSH remote maps to the discovered HTTPS authority for its hostname. Its SSH
port does not become the API port. When two allowed authorities share a hostname,
use an HTTPS remote to select the intended one.

Existing `OMNIGENT_GIT_PROVIDER_GITLAB_HOSTS`, `GITLAB_HOST`, and `GLAB_HOST`
overrides remain supported when explicit instance configuration is useful.
`GITLAB_HOST` and `GLAB_HOST` are forwarded to background hosts, runners, and
agent tools. Restart the host after changing these environment variables.

## Token authentication without a CLI

If `glab` is not installed, the panel can read GitLab directly using an exported
`GITLAB_TOKEN` with API read access. For a private instance, select its HTTPS
host explicitly. When Omnigent launches a background host and runner, opt in to
forwarding that credential:

```sh
export GITLAB_HOST=git.example.com
export OMNIGENT_RUNNER_ENV_PASSTHROUGH=GITLAB_TOKEN
```

Keep any existing passthrough names in the comma-separated list. `GLAB_HOST`
and `GLAB_TOKEN` are also supported; name `GLAB_TOKEN` in the passthrough list
when using it. Restart the host and reconnect the session after setting these
variables. Agent tools still need their own explicitly granted token access.

The token is used only for the selected host, including its HTTPS port;
without a host selector it applies to GitLab.com. Other instances use their
saved `glab` login. When `glab` is installed, its configuration continues to
control API routing. SSH keys authenticate git fetch/push, but cannot read MR
details from the GitLab API.

## Panel and tracking

Open the Pull Requests tab in the session's Workspace sidepanel, or click the
MR number beside its composer. The current branch's merge request is inferred from its upstream
remote, then `origin`, then other GitLab remotes and the fork's parent project.
The source project comes from `branch.<name>.pushRemote`, then `remote.pushDefault`,
then the branch's tracking remote, `origin`, or another GitLab remote. An explicit
`git push <remote>` does not change that configuration. Discovery requires both
the source project ID and the current branch to match. Paste an MR URL into the panel
to attach another accessible merge request. Removing it prevents automatic
tracking from adding it again; attaching it manually restores it.

The panel shows the title, description, state, draft status, comments, pipeline
jobs and downstream jobs, changed files, and diff. Expanded text-file context
reads the target project at the MR's merge-base and the source project at its
head revision, including fork merge requests. Refresh after the MR changes
before expanding context again.

Successful `glab mr` mutations and `glab api` MR writes are tracked from their
explicit target or result. Supported GitLab MCP mutation tools are tracked too.
GitLab push options such as `git push -o merge_request.create` or
`-o merge_request.title=...` track the MR reported in GitLab's successful push
output, including banners delivered separately on stderr. Dry runs, failed
pushes, and ordinary pushes do not create associations.
These agent operations work from another repository or worktree; branch discovery
only covers the session workspace. Native agents retain the host's `GLAB_CONFIG_DIR`
(and GitHub's `GH_CONFIG_DIR`) so their CLI tools use the same login.
Read commands, comments, failed commands, and URLs quoted inside descriptions
do not create associations. For MCP fork creation, supply `target_project_id`
when the tool supports it; ambiguous source-project paths may require linking
the resulting MR manually. Silent CLI commands should use a full MR or repository
URL, or an inline `GITLAB_HOST` assignment. Tracking does not guess configured
CLI or MCP hosts: without an explicit host, it needs the returned MR identity
or manual linking. Tracking does not make API calls.

## Limits and verification

Each panel request has an eight-second CLI budget. Lists are limited to 500
items. The panel marks incomplete comments, checks, and file lists. Files without
a text patch (including empty, binary, metadata-only, or omitted large files)
show a per-file notice while readable diffs remain visible. Truncated file lists
still direct you to GitLab for the full diff. A failed content read is an error
rather than an apparent file deletion.

Account selection remains in `glab`; the panel has no GitLab account or base
remote switcher. Repository picking, webhook events, and managed sandbox
credential provisioning are separate features.

To verify manually:

1. Sign in with `glab auth login`, then start a session in a GitLab checkout with
   an open MR without setting Omnigent provider hosts. Open
   its Pull Requests tab. Confirm the `!` number, description, comments, and pipeline
   results match GitLab.
2. Open a changed file, then expand context. For a fork MR, check a renamed file
   against the target merge-base and source head in GitLab.
3. Attach a second MR URL, select it, remove it, and refresh. Confirm it remains
   removed, then attach it again. Remove the final association too: no removed
   MR link or load error should remain, including after refresh.
4. Repeat through the compact composer control and at mobile width. Without
   `glab` authentication, confirm the panel keeps the checkout context and shows
   an actionable sign-in or access hint.
5. In a real native agent session, create MRs in another worktree using both
   `glab mr create` and `git push -o merge_request.create`. Confirm they appear
   automatically as created associations, survive refresh, and stay removed
   after unlinking. A manual hook invocation does not cover native launch.

## Factory channel OAuth (service owner setup)

Factory GitLab subgroups connect best with one deployment-level OAuth
application, so an admin can connect a subgroup and factory users can
link their GitLab identity without a maintainer token:

1. Set the Factory address GitLab calls back. When `OMNIGENT_DOMAIN` is
   set (same as OIDC and GitHub App), Omnigent derives
   `https://<OMNIGENT_DOMAIN>` automatically; set
   `OMNIGENT_FACTORY_BASE_URL` when overriding for local HTTP, custom
   ports, or subpaths. Webhook receivers and the OAuth redirect derive
   from it; setup never guesses it from a browser request:

   ```sh
   OMNIGENT_DOMAIN=factory.example.com
   # Or explicit override (wins over OMNIGENT_DOMAIN):
   # OMNIGENT_FACTORY_BASE_URL=https://factory.example.com
   ```

   Required for GitLab channel setup (fail closed when both are unset or
   invalid). With GitLab.com it must be public HTTPS — GitLab.com cannot
   deliver to a private/local Factory address. Self-managed GitLab on
   the same network may use a private address. IP whitelisting is
   hosting/network configuration, not application code; signed webhooks
   still verify.
2. In GitLab, register an application (Admin or group **Settings →
   Applications**) with scope `api` and redirect URI
   `https://factory.example.com/v1/gitlab/oauth/callback`
   (`<https://<OMNIGENT_DOMAIN> or OMNIGENT_FACTORY_BASE_URL>/v1/gitlab/oauth/callback`).
3. Set on the Omnigent server (secret store, never the UI):

   ```sh
   OMNIGENT_GITLAB_INSTANCE=https://gitlab.example.com
   OMNIGENT_GITLAB_OAUTH_CLIENT_ID=...
   OMNIGENT_GITLAB_OAUTH_CLIENT_SECRET=...
   ```

4. Restart the server. In **Settings → Admin → Channels**, the subgroup
   Owner consents in GitLab; Omnigent mints the subgroup `factory-bot`
   token and signed group webhook, and the Owner OAuth token is
   discarded. Factory users then **Add repo → Connect GitLab** for a
   short-lived identity proof. A single repo outside a connected
   subgroup uses a one-time maintainer token instead; there is no
   per-project OAuth application or callback.

All three variables are required: the instance pins the app so the
client secret is only ever sent to that GitLab; without it the env
app is ignored (fail closed). For a subgroup, a group-owned app pasted
by the admin wins, then the env app, then token paste. Without either
app the server logs one startup warning; paste setup keeps working. Stored GitLab secrets (bot tokens, signing
secrets, group app secrets, identity proofs) live encrypted in the
connections table (`provider=factory_gitlab`, `secret_enc` via the credential
cipher); channel documents carry only a reference. Configure
`OMNIGENT_CREDENTIAL_CIPHER` (`kms` or `vault`) and its key — without a
cipher, storing a secret is refused (fail closed, nothing plaintext).
Legacy plaintext documents migrate into the credential store on first
read. Channel health and Repair in the Channels
tab check the bot token, webhook triggers/signing and recent
deliveries, and recreate or fix the webhook idempotently; a dead repo bot
token needs a one-time maintainer token or paste, since minting one
needs Maintainer access.

## Factory channels operator runbook

**Stop the worker.** Set
`OMNIGENT_FEATURES=factory,-factory_channel_intake` on the server to
stop channel draining. `factory_channel_intake` follows `factory` by
default and is read at worker start and every tick. Webhook intake
still verifies and queues durably, so deliveries are not lost; they
drain when the flag is re-enabled. Use this first if a rule is
misbehaving fleet-wide.

**Roll back a rule.** Intake saves keep the previous YAML. The Channels
tab rollback (or `POST /v1/projects/{id}/factory/channels/intake/rollback`)
restores it as a new version, through the same small-batch guard and
audit as a save. To stop acting immediately without a rollback, flip
the rule to `mode: observe`: queued live work rechecks the current
config before acting and drops as `suppressed_by_mode`. Observe
evidence is bound to the exact rule (event, name, `when`, `do`, batch),
so editing a rule resets its proof and it must be observed again before
going live.

**`outcome_unknown`.** A row or batch stamped `action_failed` /
`outcome_unknown` means the worker may have acted (Lead wake or ticket)
before dying, so it is never retried automatically: re-acting could
double-wake the Lead. Check the Lead session / mapped ticket for the
entity, then let the next real GitLab event drive fresh work. Known
not-acted failures retry with backoff instead and do not need this.

**Daily wake budget.** `budget: {wakes_per_day: N}` in intake YAML caps
Lead wakes per project per UTC day. The reservation is atomic and
fail-closed: a crash after reserving loses that wake rather than
overrunning, and known-not-acted retries refund. When spent, events
drop as `budget_exceeded` with a needs-you escalation in the stream;
raising the cap takes effect on the next event, no restart.

**Eviction at cap.** Channel documents stop at 40k of the project's
50k document cap, reserving board headroom. When a cap refuses a new
event, the oldest terminal rows (observed/dropped/coalesced, same
binding first) are evicted and audited as `channel_evicted`; pending,
batched, routed and escalated rows never evict, and business claims
survive so dedupe holds. A project evicting steadily is receiving more
than its 30-day dedupe/observe window holds: check for a noisy webhook
before raising caps.

## Factory subgroup onboarding (A + C)

Admin setup and factory selection are separate:

1. Register a GitLab OAuth application (group-owned, or the env app
   above) with redirect URI `<OMNIGENT_FACTORY_BASE_URL>/v1/gitlab/oauth/callback`.
   Select scopes `api`, `read_api` and `read_user`: admin subgroup
   consent uses `api`; factory-user identity linking uses only
   `read_api read_user`. The env app applies only to its pinned
   instance; other instances need a group-owned app.
2. Omnigent admin opens **Settings → Admin → Channels**, enters the
   subgroup, and clicks **Setup GitLab app** (paste a
   group-owned app client id/secret, or use the env app). Owner consent
   auto-creates the one subgroup bot (group access token, Developer)
   and the signed group webhook; the owner OAuth token is discarded.
   **Paste token instead** (service-account token + optional signing
   secret) remains the fallback. The admin sets the minimum access to select a repo:
   Developer, Maintainer (default), or Owner.
3. Factory owner opens **Channels → Add repo → Connect GitLab**.
   The resulting short-lived identity proof (encrypted, bound to that
   user + subgroup, no refresh token stored) lists eligible repos via
   Bearer auth automatically — no maintainer token. Paste maintainer
   token remains the fallback. Channels start in observe mode.
4. Single-repo fallback (A) still works for repos outside a connected
   subgroup. One repo has one active ingress: selecting a repo through
   a subgroup (C) disables its per-repo webhook first, and deliveries
   to the wrong ingress are ignored.

Non-admins cannot connect subgroups; Channels shows a copyable admin
request. Expired subgroup tokens and missing group webhooks show
`needs_repair` and block selection until an admin reconnects
(**Reconnect** on the subgroup card; a still-valid bot is reused). Use
**Recheck access** in the picker after access changes: repos below
the subgroup floor are disabled and their deliveries ignored.

**Tracer MVP.** The supported path is subgroup OAuth → Connect GitLab → select eligible
repo → observe stream → flip `pipeline_failed` live → Lead envelope.
Channels UI keeps only Stream and Intake rules; health/repair, mapper
preset, rollback and outbox are deferred (APIs remain, UI returns on
evidence). Safety gates stay: signed webhook, access floor, observe
default, one ingress, budget, confidential blanking.

## Permanent surfaces (channel intake)

These names are stored outside Omnigent or in user config, so changing
them later needs an alias or migration, not a rename:

- Webhook receivers: `/v1/projects/{id}/gitlab/webhooks/{binding}` and
  `/v1/gitlab/subgroups/{id}/webhooks` (saved in GitLab). Source-explicit
  `gitlab` paths stay; a generic channel path, if added, aliases these.
- OAuth redirect: `/v1/gitlab/oauth/callback` (registered in GitLab
  group/env apps; admin subgroup and identity flows only).
- Intake YAML `version: 1`, `intake.gitlab.<event>` with
  `name/mode/when/do/batch/max_attempts`, plus `budget.wakes_per_day`.
  `do:` is the instruction to Lead; a v2 schema migrates, never
  reinterprets v1. CEL variables are Factory names only.
- Stored codes: doc kinds 122, 124, 126-129, 134, 136-137 and
  audit streams 105-106. Codes 123, 125, 130-132, 135 are retired
  prototype codes and are never reused. Secret values live in the
  connections table under `provider=factory_gitlab`; documents carry
  references only.
- Env: `OMNIGENT_DOMAIN` / `OMNIGENT_FACTORY_BASE_URL` (GitLab callback
  address; derives `https://<OMNIGENT_DOMAIN>` by default, with
  `OMNIGENT_FACTORY_BASE_URL` overriding it; webhook + OAuth redirect
  derive from it, never the browser request),
  `OMNIGENT_GITLAB_INSTANCE`,
  `OMNIGENT_GITLAB_OAUTH_CLIENT_ID`,
  `OMNIGENT_GITLAB_OAUTH_CLIENT_SECRET`. Worker kill switch is the
  standard `factory_channel_intake` feature flag (follows `factory`;
  `-factory_channel_intake` in `OMNIGENT_FEATURES` stops draining).
- Bot token name `factory-bot` (Developer) and ticket label key
  `gitlab-author` are visible in GitLab/tickets; keep the namespace.
- Secret ownership stays with a human (`linked_by` / `connected_by`):
  repair, rotation, reconnect or edit by another human re-stores every
  secret under them and deletes the previous owner's credential rows.
  Unlink (repo) and disconnect (subgroup) purge every secret row —
  signing secret, bot token, group OAuth client secret — while the
  binding/subgroup metadata and audit history stay; audit streams
  retain 90 days.
- A `whsec_` signing secret never downgrades to plain-token webhook
  auth. Only an explicitly pasted non-`whsec_` secret uses GitLab's
  legacy plain token field.
