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

export function GitLabSubgroupsSettings() {
  const [data, setData] = useState<GitLabSubgroups | null>(null);
  const [notice, setNotice] = useState<string | null>(null);
  const [instanceKind, setInstanceKind] = useState<GitLabInstanceKind>("public");
  const [selfManagedUrl, setSelfManagedUrl] = useState("");
  const instanceTouched = useRef(false);
  const [groupId, setGroupId] = useState("");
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
  const [editGroupId, setEditGroupId] = useState("");
  const [editFloor, setEditFloor] = useState<30 | 40 | 50>(40);
  const [editToken, setEditToken] = useState("");
  const [editSecret, setEditSecret] = useState("");
  const [editExpiry, setEditExpiry] = useState("");
  const isAdmin = getCurrentIsAdmin();

  const refresh = async () => {
    try {
      const result = await listGitLabSubgroupsAdmin();
      setData(result);
      const fallback = result.env.default_instance_url;
      if (fallback && !instanceTouched.current) {
        setInstanceKind(gitLabInstanceKindForUrl(fallback));
        if (gitLabInstanceKindForUrl(fallback) === "self-managed") setSelfManagedUrl(fallback);
      }
    } catch (error) {
      setNotice(writeErrorMessage(error));
    }
  };
  useEffect(() => {
    const params = new URLSearchParams(window.location.search);
    const message = params.get("gitlab_oauth_message");
    if (message) setNotice(message);
    if (isAdmin) void refresh();
    // eslint-disable-next-line react-hooks/exhaustive-deps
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
    group_id: Number(groupId),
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

  return (
    <div className="flex max-w-2xl flex-col gap-5 text-base [&_label]:font-medium">
      <div>
        <p className="text-lg font-semibold">GitLab subgroups</p>
        <p className="text-muted-foreground mt-1">
          Connect a subgroup once with GitLab OAuth. Bot and signed webhook are created
          automatically.
          <br />
          Factory users connect GitLab, then pick repos — no maintainer token.
        </p>
      </div>
      {notice && <p role="status">{notice}</p>}
      <ul className="flex flex-col gap-2">
        {(data?.data ?? []).map((subgroup) => (
          <li
            key={subgroup.id}
            className="border-border flex flex-wrap items-center gap-2 rounded-lg border p-3"
          >
            <span
              aria-hidden
              className={`size-2 rounded-full ${
                subgroup.state === "connected" ? "bg-emerald-500" : "bg-amber-500"
              }`}
            />
            <span
              className="font-medium"
              title={`Connected means GitLab events can reach Factory. ${subgroup.group_path} is the GitLab subgroup path.`}
            >
              {subgroup.state === "connected" ? "Connected" : subgroup.state.replace("_", " ")} ·{" "}
              {subgroup.group_path}
            </span>
            <span className="text-muted-foreground w-full text-sm">
              {subgroup.state === "connected"
                ? "Connected = GitLab events can reach Factory. "
                : "Not connected yet. "}
              {subgroup.group_path} is the GitLab subgroup path.
            </span>
            <span className="text-muted-foreground">
              Bot {subgroup.bot_username ?? "not named"} · Webhook{" "}
              {subgroup.webhook_configured ? "ready" : "missing"} · Repo access:{" "}
              {subgroup.min_access_label ?? "Maintainer"}+
              {subgroup.expires_at
                ? ` · token expires ${new Date(subgroup.expires_at * 1000).toLocaleDateString()}`
                : ""}
            </span>
            {subgroup.detail && <span className="w-full">{subgroup.detail}</span>}
            <span className="flex-1" />
            <Button
              size="sm"
              variant="outline"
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
                setEditGroupId(String(subgroup.group_id));
                setEditFloor(subgroup.min_access_level ?? 40);
                setEditToken("");
                setEditSecret("");
                setEditExpiry(
                  subgroup.expires_at
                    ? new Date(subgroup.expires_at * 1000).toISOString().slice(0, 10)
                    : "",
                );
              }}
            >
              Edit connection
            </Button>
            {subgroup.state !== "disconnected" && (
              <Button
                size="sm"
                variant="ghost"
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
          </li>
        ))}
        {data && data.data.length === 0 && (
          <li className="text-muted-foreground">No subgroup connected yet.</li>
        )}
      </ul>
      {editing && (
        <div className="border-border flex flex-col gap-3 rounded-lg border p-3">
          <p className="font-medium">Edit connection · {editing.group_path}</p>
          <p className="text-muted-foreground">
            Save checks the subgroup, token and webhook in GitLab.
            <br />
            Leave token or secret blank to keep the current value.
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
          <div className="flex flex-col gap-4">
            <label className="flex flex-col gap-1">
              Subgroup path
              <Input
                aria-label="Edit subgroup path"
                value={editPath}
                onChange={(e) => setEditPath(e.target.value)}
              />
            </label>
            <label className="flex flex-col gap-1">
              Subgroup ID
              <Input
                aria-label="Edit subgroup ID"
                inputMode="numeric"
                value={editGroupId}
                onChange={(e) => setEditGroupId(e.target.value)}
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
                placeholder="Leave blank to keep current token"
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
          </div>
          <div className="flex gap-2">
            <Button
              size="sm"
              disabled={
                busy ||
                !editPath ||
                !editGroupId ||
                (editKind === "self-managed" && !editUrl.trim())
              }
              onClick={() =>
                void run(async () => {
                  const result = await updateGitLabSubgroup(editing.id, {
                    instance_url: editKind === "public" ? PUBLIC_GITLAB_URL : editUrl.trim(),
                    group_id: Number(editGroupId),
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
                      : { clear_expires_at: true }),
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
              Save connection
            </Button>
            <Button size="sm" variant="ghost" disabled={busy} onClick={() => setEditing(null)}>
              Cancel
            </Button>
          </div>
        </div>
      )}
      <div className="flex flex-col gap-4">
        <label className="flex flex-col gap-1">
          Subgroup path
          <Input
            aria-label="Subgroup path"
            value={groupPath}
            onChange={(event) => setGroupPath(event.target.value)}
            placeholder="innersource"
          />
        </label>
        <label className="flex flex-col gap-1">
          Subgroup ID
          <Input
            aria-label="Subgroup ID"
            inputMode="numeric"
            value={groupId}
            onChange={(event) => setGroupId(event.target.value)}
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
      </div>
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
      <div className="border-border flex flex-col gap-3 rounded-lg border p-3">
        <p className="font-medium">Connect with GitLab OAuth</p>
        <p className="text-muted-foreground">
          Owner consent creates the subgroup bot and signed group webhook automatically.
          {data?.env.configured
            ? " Using the env OAuth app."
            : " Paste a group-owned OAuth app client id/secret, or use token paste below."}
        </p>
        {!data?.env.configured && (
          <>
            <label className="flex flex-col gap-1">
              Group OAuth client ID
              <Input
                aria-label="Group OAuth client ID"
                value={oauthClientId}
                onChange={(e) => setOauthClientId(e.target.value)}
              />
            </label>
            <label className="flex flex-col gap-1">
              Group OAuth client secret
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
          size="sm"
          disabled={
            busy ||
            !groupId ||
            !groupPath ||
            (instanceKind === "self-managed" && !selfManagedUrl.trim()) ||
            (!data?.env.configured && (!oauthClientId.trim() || !oauthClientSecret.trim()))
          }
          onClick={() =>
            void run(async () => {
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
          Connect subgroup with GitLab
        </Button>
      </div>
      <details>
        <summary className="cursor-pointer font-medium">
          Paste service-account token instead
        </summary>
        <div className="mt-3 flex flex-col gap-4">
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
              Signing secret: leave blank — we create the webhook. Paste only if an existing GitLab
              webhook already uses this secret.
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
            size="sm"
            variant="outline"
            disabled={
              busy ||
              !groupId ||
              !groupPath ||
              !token ||
              (instanceKind === "self-managed" && !selfManagedUrl.trim())
            }
            onClick={() =>
              void run(async () => {
                const result = await connectGitLabSubgroup({
                  ...body(),
                  token: token.trim(),
                  ...(webhookSecret.trim() ? { webhook_secret: webhookSecret.trim() } : {}),
                  ...(expiresAt
                    ? { expires_at: Math.floor(new Date(`${expiresAt}T23:59:59`).getTime() / 1000) }
                    : {}),
                });
                setToken("");
                setWebhookSecret("");
                setNotice(
                  result.state === "connected"
                    ? `Connected ${result.group_path}. Factory users can now pick ${result.min_access_label ?? "Maintainer"} repos.`
                    : (result.detail ?? "Subgroup needs repair."),
                );
                await refresh();
              })
            }
          >
            Connect subgroup
          </Button>
        </div>
      </details>
    </div>
  );
}
