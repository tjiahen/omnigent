// Admin setup for GitLab subgroups: connect once, factory users pick repos.
import { useEffect, useRef, useState } from "react";
import { Button } from "@/components/ui/button";
import { Input } from "@/components/ui/input";
import {
  GitLabInstancePicker,
  PUBLIC_GITLAB_URL,
  gitLabInstanceKindForUrl,
  type GitLabInstanceKind,
} from "@/components/GitLabInstancePicker";
import {
  connectGitLabSubgroup,
  disconnectGitLabSubgroup,
  listGitLabSubgroupsAdmin,
  startGitLabSubgroupOAuth,
  updateGitLabSubgroup,
  writeErrorMessage,
  type GitLabSubgroup,
  type GitLabSubgroups,
} from "@/lib/factoryApi";
import { getCurrentIsAdmin } from "@/lib/identity";

function instanceLabel(instanceUrl: string): string {
  try {
    const host = new URL(instanceUrl).host;
    return host === "gitlab.com" ? "GitLab.com" : host;
  } catch {
    return instanceUrl;
  }
}

export function GitLabSubgroupsSettings() {
  const [data, setData] = useState<GitLabSubgroups | null>(null);
  const [loadError, setLoadError] = useState<string | null>(null);
  const [notice, setNotice] = useState<string | null>(null);
  const [setupOpen, setSetupOpen] = useState(false);
  const [pasteOpen, setPasteOpen] = useState(false);
  const [instanceKind, setInstanceKind] = useState<GitLabInstanceKind>("public");
  const [selfManagedUrl, setSelfManagedUrl] = useState("");
  const instanceTouched = useRef(false);
  const [groupPath, setGroupPath] = useState("");
  const [token, setToken] = useState("");
  const [oauthClientId, setOauthClientId] = useState("");
  const [oauthClientSecret, setOauthClientSecret] = useState("");
  const [webhookSecret, setWebhookSecret] = useState("");
  const [expiresAt, setExpiresAt] = useState("");
  const [allowPrivate, setAllowPrivate] = useState(false);
  const [minAccessLevel, setMinAccessLevel] = useState<30 | 40 | 50>(40);
  const [busy, setBusy] = useState(false);
  const [editing, setEditing] = useState<GitLabSubgroup | null>(null);
  const [editKind, setEditKind] = useState<GitLabInstanceKind>("public");
  const [editUrl, setEditUrl] = useState("");
  const [editPrivate, setEditPrivate] = useState(false);
  const [editPath, setEditPath] = useState("");
  const [editFloor, setEditFloor] = useState<30 | 40 | 50>(40);
  const [editToken, setEditToken] = useState("");
  const [editSecret, setEditSecret] = useState("");
  const [editExpiry, setEditExpiry] = useState("");
  const [editInitialExpiry, setEditInitialExpiry] = useState("");
  const isAdmin = getCurrentIsAdmin();

  const refresh = async () => {
    try {
      const result = await listGitLabSubgroupsAdmin();
      setData(result);
      if (result.data.length === 0) setSetupOpen(true);
      const fallback = result.env.default_instance_url;
      if (fallback && !instanceTouched.current) {
        setInstanceKind(gitLabInstanceKindForUrl(fallback));
        if (gitLabInstanceKindForUrl(fallback) === "self-managed") setSelfManagedUrl(fallback);
      }
    } catch (error) {
      setLoadError(writeErrorMessage(error));
    }
  };
  useEffect(() => {
    const params = new URLSearchParams(window.location.search);
    const message = params.get("gitlab_oauth_message");
    if (message) {
      setNotice(message);
      // Consent cancel/failure lands back on the setup form, not a bare list.
      if (params.get("gitlab_oauth") === "error") setSetupOpen(true);
      params.delete("gitlab_oauth");
      params.delete("gitlab_oauth_message");
      const query = params.toString();
      window.history.replaceState(
        null,
        "",
        `${window.location.pathname}${query ? `?${query}` : ""}`,
      );
    }
    try {
      const draft = JSON.parse(
        window.sessionStorage.getItem("gitlab-subgroup-setup") ?? "null",
      ) as {
        instanceKind?: GitLabInstanceKind;
        selfManagedUrl?: string;
        groupPath?: string;
        minAccessLevel?: 30 | 40 | 50;
        allowPrivate?: boolean;
      } | null;
      if (draft) {
        instanceTouched.current = true;
        if (draft.instanceKind) setInstanceKind(draft.instanceKind);
        if (draft.selfManagedUrl) setSelfManagedUrl(draft.selfManagedUrl);
        if (draft.groupPath) setGroupPath(draft.groupPath);
        if (draft.minAccessLevel) setMinAccessLevel(draft.minAccessLevel);
        if (draft.allowPrivate) setAllowPrivate(true);
      }
    } catch {
      // A stale draft must never block setup.
    }
    if (isAdmin) void refresh();
  }, [isAdmin]);

  if (!isAdmin) {
    return (
      <div className="text-sm">
        <p className="font-medium">GitLab subgroups</p>
        <p className="text-muted-foreground mt-1">
          Ask an admin to connect the subgroup here. Then pick your repo in Channels.
        </p>
      </div>
    );
  }

  const body = () => ({
    instance_url: instanceKind === "public" ? PUBLIC_GITLAB_URL : selfManagedUrl.trim(),
    group_path: groupPath.trim(),
    min_access_level: minAccessLevel,
    ...(instanceKind === "self-managed" && allowPrivate ? { allow_private_instance: true } : {}),
  });
  const run = async (action: () => Promise<void>) => {
    setBusy(true);
    setNotice(null);
    try {
      await action();
    } catch (error) {
      setNotice(writeErrorMessage(error));
    } finally {
      setBusy(false);
    }
  };
  const subgroupReady =
    Boolean(groupPath.trim()) &&
    (instanceKind !== "self-managed" || Boolean(selfManagedUrl.trim()));
  const redirectUri =
    data?.env.factory_redirect_uri ??
    "Set OMNIGENT_DOMAIN or OMNIGENT_FACTORY_BASE_URL, restart, then reload";
  const factoryBaseUrlError = data?.env.factory_base_url_error;
  const selectedInstanceUrl =
    instanceKind === "public" ? PUBLIC_GITLAB_URL : selfManagedUrl.trim().replace(/\/$/, "");
  // The env app is pinned to one instance; it does not apply elsewhere.
  const envApplies = Boolean(
    data?.env.configured &&
    data.env.instance_url &&
    data.env.instance_url.replace(/\/$/, "") === selectedInstanceUrl,
  );
  const normalizedPath = groupPath
    .trim()
    .replace(/^\/+|\/+$/g, "")
    .toLowerCase();
  const duplicate =
    normalizedPath === ""
      ? undefined
      : (data?.data ?? []).find(
          (item) =>
            item.instance_url.replace(/\/$/, "") === selectedInstanceUrl &&
            item.group_path.toLowerCase() === normalizedPath,
        );

  return (
    <div className="flex max-w-xl flex-col gap-4 text-base [&_label]:font-medium">
      {notice && <p role="status">{notice}</p>}
      {factoryBaseUrlError && (
        <p role="alert" className="text-sm">
          {factoryBaseUrlError}
        </p>
      )}
      {data === null && !loadError && (
        <p className="text-muted-foreground text-sm">Loading connected subgroups…</p>
      )}
      {loadError && (
        <div className="flex flex-col gap-2">
          <p role="alert" className="text-sm">
            Could not load connected subgroups: {loadError}
          </p>
          <Button
            size="sm"
            variant="outline"
            className="self-start"
            onClick={() => {
              setLoadError(null);
              void refresh();
            }}
          >
            Retry
          </Button>
        </div>
      )}
      <ul className="flex flex-col gap-3">
        {(data?.data ?? []).map((subgroup) => (
          <li key={subgroup.id} className="border-border rounded-xl border p-4">
            <div className="flex flex-wrap items-center gap-2">
              <span className="font-semibold">{subgroup.group_path}</span>
              <span
                className={subgroup.state === "connected" ? "text-emerald-600" : "text-amber-600"}
                title={`Connected means GitLab events can reach Factory. ${subgroup.group_path} is the GitLab subgroup path.`}
              >
                ● {subgroup.state === "connected" ? "Connected" : subgroup.state.replace("_", " ")}
              </span>
            </div>
            <p className="text-muted-foreground mt-1 text-sm">
              {instanceLabel(subgroup.instance_url)} · {subgroup.min_access_label ?? "Maintainer"}+
              {subgroup.bot_username ? ` · bot ${subgroup.bot_username}` : ""}
              {subgroup.expires_at
                ? ` · token expires ${new Date(subgroup.expires_at * 1000).toLocaleDateString()}`
                : ""}
            </p>
            {subgroup.detail && <p className="mt-1 text-sm">{subgroup.detail}</p>}
            <div className="mt-3 flex gap-2">
              <Button
                size="sm"
                variant="outline"
                aria-label="Edit connection"
                disabled={busy}
                onClick={() => {
                  setEditing(subgroup);
                  setEditKind(gitLabInstanceKindForUrl(subgroup.instance_url));
                  setEditUrl(
                    gitLabInstanceKindForUrl(subgroup.instance_url) === "self-managed"
                      ? subgroup.instance_url
                      : "",
                  );
                  setEditPrivate(Boolean(subgroup.allow_private_instance));
                  setEditPath(subgroup.group_path);
                  setEditFloor(subgroup.min_access_level ?? 40);
                  setEditToken("");
                  setEditSecret("");
                  const expiry = subgroup.expires_at
                    ? new Date(subgroup.expires_at * 1000).toISOString().slice(0, 10)
                    : "";
                  setEditExpiry(expiry);
                  setEditInitialExpiry(expiry);
                }}
              >
                Edit
              </Button>
              {subgroup.state !== "connected" && (
                <Button
                  size="sm"
                  disabled={busy}
                  onClick={() => {
                    instanceTouched.current = true;
                    setInstanceKind(gitLabInstanceKindForUrl(subgroup.instance_url));
                    setSelfManagedUrl(
                      gitLabInstanceKindForUrl(subgroup.instance_url) === "self-managed"
                        ? subgroup.instance_url
                        : "",
                    );
                    setAllowPrivate(Boolean(subgroup.allow_private_instance));
                    setGroupPath(subgroup.group_path);
                    setMinAccessLevel(subgroup.min_access_level ?? 40);
                    setSetupOpen(true);
                  }}
                >
                  Reconnect
                </Button>
              )}
              {subgroup.state !== "disconnected" && (
                <Button
                  size="sm"
                  variant="ghost"
                  className="text-destructive"
                  disabled={busy}
                  onClick={() =>
                    void run(async () => {
                      if (
                        !window.confirm(
                          `Disconnect ${subgroup.group_path}? Selected repo channels will be disabled.`,
                        )
                      )
                        return;
                      await disconnectGitLabSubgroup(subgroup.id);
                      setNotice(
                        "Subgroup disconnected. Selected repo channels are disabled until reconnected.",
                      );
                      await refresh();
                    })
                  }
                >
                  Disconnect
                </Button>
              )}
            </div>
          </li>
        ))}
      </ul>
      {editing && (
        <div className="border-border flex flex-col gap-3 rounded-xl border p-4">
          <p className="font-semibold">Edit · {editing.group_path}</p>
          <p className="text-muted-foreground text-sm">
            Save checks the subgroup, token and webhook in GitLab. Leave token or secret blank to
            keep the current value.
          </p>
          <GitLabInstancePicker
            name="edit-subgroup-instance-kind"
            kind={editKind}
            onKindChange={setEditKind}
            selfManagedUrl={editUrl}
            onSelfManagedUrlChange={setEditUrl}
            allowPrivate={editPrivate}
            onAllowPrivateChange={setEditPrivate}
            urlLabel="Edit subgroup instance URL"
            privateLabel="Edit allow private GitLab instance"
          />
          <label className="flex flex-col gap-1">
            Subgroup
            <Input
              aria-label="Edit subgroup path"
              value={editPath}
              onChange={(e) => setEditPath(e.target.value)}
            />
          </label>
          <label className="flex flex-col gap-1">
            Minimum access to select a repo
            <select
              aria-label="Edit minimum access"
              className="border-border bg-background rounded-md border px-2 py-1.5"
              value={editFloor}
              onChange={(e) => setEditFloor(Number(e.target.value) as 30 | 40 | 50)}
            >
              <option value={30}>Developer</option>
              <option value={40}>Maintainer</option>
              <option value={50}>Owner</option>
            </select>
          </label>
          <label className="flex flex-col gap-1">
            Rotate service-account token (optional)
            <Input
              aria-label="Rotate subgroup service-account token"
              type="password"
              value={editToken}
              onChange={(e) => setEditToken(e.target.value)}
              placeholder={
                editing.state === "disconnected"
                  ? "Paste a token to reconnect"
                  : "Leave blank to keep current token"
              }
            />
          </label>
          <label className="flex flex-col gap-1">
            Signing secret (optional)
            <Input
              aria-label="Edit subgroup webhook signing secret"
              type="password"
              value={editSecret}
              onChange={(e) => setEditSecret(e.target.value)}
              placeholder="Leave blank to keep current secret"
            />
          </label>
          <label className="flex flex-col gap-1">
            Token expiry (optional)
            <Input
              aria-label="Edit subgroup token expiry"
              type="date"
              value={editExpiry}
              onChange={(e) => setEditExpiry(e.target.value)}
            />
          </label>
          <div className="flex gap-2">
            <Button
              size="sm"
              disabled={busy || !editPath || (editKind === "self-managed" && !editUrl.trim())}
              onClick={() =>
                void run(async () => {
                  const result = await updateGitLabSubgroup(editing.id, {
                    instance_url: editKind === "public" ? PUBLIC_GITLAB_URL : editUrl.trim(),
                    group_path: editPath.trim(),
                    min_access_level: editFloor,
                    allow_private_instance: editKind === "self-managed" && editPrivate,
                    ...(editToken.trim() ? { token: editToken.trim() } : {}),
                    ...(editSecret.trim() ? { webhook_secret: editSecret.trim() } : {}),
                    ...(editExpiry
                      ? {
                          expires_at: Math.floor(
                            new Date(`${editExpiry}T23:59:59`).getTime() / 1000,
                          ),
                        }
                      : editInitialExpiry
                        ? { clear_expires_at: true }
                        : {}),
                  });
                  setEditing(null);
                  setNotice(
                    result.state === "connected"
                      ? `Connected · ${result.group_path}. Webhook revalidated.`
                      : (result.detail ?? "Subgroup needs repair."),
                  );
                  await refresh();
                })
              }
            >
              Save
            </Button>
            <Button size="sm" variant="ghost" disabled={busy} onClick={() => setEditing(null)}>
              Cancel
            </Button>
          </div>
        </div>
      )}
      {data === null ? null : !setupOpen ? (
        <Button className="w-full" disabled={busy} onClick={() => setSetupOpen(true)}>
          Connect subgroup with GitLab
        </Button>
      ) : (
        <div className="border-border flex flex-col gap-4 rounded-xl border p-4">
          <p className="text-muted-foreground text-sm">
            <span className="text-foreground font-semibold">1 Setup GitLab app</span> → 2 Connected
          </p>
          <GitLabInstancePicker
            name="subgroup-instance-kind"
            kind={instanceKind}
            onKindChange={(kind) => {
              instanceTouched.current = true;
              setInstanceKind(kind);
            }}
            selfManagedUrl={selfManagedUrl}
            onSelfManagedUrlChange={(url) => {
              instanceTouched.current = true;
              setSelfManagedUrl(url);
            }}
            allowPrivate={allowPrivate}
            onAllowPrivateChange={setAllowPrivate}
            urlLabel="Subgroup instance URL"
            privateLabel="Allow private GitLab instance"
          />
          <label className="flex flex-col gap-1">
            Subgroup
            <Input
              aria-label="Subgroup path"
              value={groupPath}
              onChange={(event) => setGroupPath(event.target.value)}
              placeholder="innersource"
            />
          </label>
          <label className="flex flex-col gap-1">
            Minimum access to select a repo
            <select
              aria-label="Minimum access to select a repo"
              className="border-border bg-background rounded-md border px-2 py-1.5"
              value={minAccessLevel}
              onChange={(event) => setMinAccessLevel(Number(event.target.value) as 30 | 40 | 50)}
            >
              <option value={30}>Developer</option>
              <option value={40}>Maintainer (default)</option>
              <option value={50}>Owner</option>
            </select>
          </label>
          {duplicate && (
            <p className="text-muted-foreground text-sm" role="status">
              {duplicate.group_path} is already{" "}
              {duplicate.state === "connected" ? "connected" : duplicate.state.replace("_", " ")}.
              Continuing reconnects it; selected repos stay selected.
            </p>
          )}
          {envApplies ? (
            <p className="text-muted-foreground text-sm">
              Using the deployment GitLab app for {instanceLabel(selectedInstanceUrl)}.
            </p>
          ) : (
            <>
              <p className="text-muted-foreground text-sm">
                {data?.env.configured
                  ? `The deployment GitLab app is for ${instanceLabel(data.env.instance_url ?? "")}, not this instance. `
                  : ""}
                As subgroup Owner, in GitLab group → Settings → Applications create an app: scopes{" "}
                <code>api</code>, <code>read_api</code>, <code>read_user</code>, redirect URI:
              </p>
              <code className="bg-muted overflow-x-auto rounded-lg px-3 py-2 text-sm">
                {redirectUri}
              </code>
              <label className="flex flex-col gap-1">
                Client ID
                <Input
                  aria-label="Group OAuth client ID"
                  value={oauthClientId}
                  onChange={(e) => setOauthClientId(e.target.value)}
                />
              </label>
              <label className="flex flex-col gap-1">
                Client secret
                <Input
                  aria-label="Group OAuth client secret"
                  type="password"
                  value={oauthClientSecret}
                  onChange={(e) => setOauthClientSecret(e.target.value)}
                />
              </label>
            </>
          )}
          <Button
            className="w-full"
            disabled={
              busy ||
              Boolean(factoryBaseUrlError) ||
              !subgroupReady ||
              (!envApplies && (!oauthClientId.trim() || !oauthClientSecret.trim()))
            }
            onClick={() =>
              void run(async () => {
                // Non-secret draft survives the GitLab consent redirect.
                window.sessionStorage.setItem(
                  "gitlab-subgroup-setup",
                  JSON.stringify({
                    instanceKind,
                    selfManagedUrl,
                    groupPath,
                    minAccessLevel,
                    allowPrivate,
                  }),
                );
                const result = await startGitLabSubgroupOAuth({
                  ...body(),
                  ...(oauthClientId.trim()
                    ? {
                        oauth_client_id: oauthClientId.trim(),
                        oauth_client_secret: oauthClientSecret.trim(),
                      }
                    : {}),
                });
                window.location.assign(result.authorize_url);
              })
            }
          >
            {duplicate ? "Reconnect subgroup" : "Setup GitLab app"}
          </Button>
          <p className="text-muted-foreground text-sm">
            Redirects to GitLab consent, then bot + webhook auto-created.
          </p>
          <Button
            variant="ghost"
            className="text-primary w-full"
            disabled={busy}
            onClick={() => setPasteOpen((open) => !open)}
          >
            Paste token instead
          </Button>
          {pasteOpen && (
            <div className="flex flex-col gap-4">
              <p className="text-muted-foreground text-sm">
                Paste a service-account token with Owner access to the subgroup. We create the group
                webhook with it.
              </p>
              <label className="flex flex-col gap-1">
                Service-account token
                <Input
                  aria-label="Subgroup service-account token"
                  type="password"
                  value={token}
                  onChange={(event) => setToken(event.target.value)}
                />
              </label>
              <label className="flex flex-col gap-1">
                Signing secret (optional)
                <Input
                  aria-label="Subgroup webhook signing secret"
                  type="password"
                  value={webhookSecret}
                  onChange={(event) => setWebhookSecret(event.target.value)}
                  placeholder="whsec_…"
                />
                <span className="text-muted-foreground text-xs">
                  Signing secret: leave blank — we create the webhook. Paste only if an existing
                  GitLab webhook already uses this secret.
                </span>
              </label>
              <label className="flex flex-col gap-1">
                Token expiry (optional)
                <Input
                  aria-label="Subgroup token expiry"
                  type="date"
                  value={expiresAt}
                  onChange={(event) => setExpiresAt(event.target.value)}
                />
              </label>
              <Button
                variant="outline"
                className="w-full"
                disabled={busy || Boolean(factoryBaseUrlError) || !subgroupReady || !token}
                onClick={() =>
                  void run(async () => {
                    const result = await connectGitLabSubgroup({
                      ...body(),
                      token: token.trim(),
                      ...(webhookSecret.trim() ? { webhook_secret: webhookSecret.trim() } : {}),
                      ...(expiresAt
                        ? {
                            expires_at: Math.floor(
                              new Date(`${expiresAt}T23:59:59`).getTime() / 1000,
                            ),
                          }
                        : {}),
                    });
                    setToken("");
                    setWebhookSecret("");
                    setPasteOpen(false);
                    setSetupOpen(false);
                    setNotice(
                      result.state === "connected"
                        ? `Connected · ${result.group_path}. Factory users can now pick ${result.min_access_label ?? "Maintainer"} repos.`
                        : (result.detail ?? "Subgroup needs repair."),
                    );
                    await refresh();
                  })
                }
              >
                {duplicate ? "Reconnect subgroup" : "Connect subgroup"}
              </Button>
            </div>
          )}
          {(data?.data.length ?? 0) > 0 && (
            <Button
              variant="ghost"
              className="w-full"
              disabled={busy}
              onClick={() => {
                setSetupOpen(false);
                setPasteOpen(false);
                setToken("");
                setWebhookSecret("");
                setOauthClientSecret("");
              }}
            >
              Cancel
            </Button>
          )}
        </div>
      )}
    </div>
  );
}
