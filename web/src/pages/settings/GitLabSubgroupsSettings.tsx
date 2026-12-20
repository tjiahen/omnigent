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
  updateGitLabSubgroup,
  writeErrorMessage,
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
  const [webhookSecret, setWebhookSecret] = useState("");
  const [expiresAt, setExpiresAt] = useState("");
  const [allowPrivate, setAllowPrivate] = useState(false);
  const [minAccessLevel, setMinAccessLevel] = useState<30 | 40 | 50>(40);
  const [busy, setBusy] = useState(false);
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
    if (isAdmin) void refresh();
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [isAdmin]);

  if (!isAdmin) {
    return (
      <div className="text-sm">
        <p className="font-medium">GitLab subgroups</p>
        <p className="text-muted-foreground mt-1">
          Only an Omnigent admin can connect a subgroup. Ask an admin to connect it here; then
          factory users pick repos at the admin-set access level in Channels. Single-repo fallback
          still works.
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
    <div className="flex flex-col gap-4 text-sm">
      <div>
        <p className="font-medium">GitLab subgroups (admin)</p>
        <p className="text-muted-foreground mt-1">
          Connect each root subgroup once by pasting its service-account token. No GitLab OAuth app
          is needed for subgroups. Factory installs the signed group webhook for the one subgroup
          bot, shared by every factory and repo. Factory users then select repos at the minimum
          access you set. Multiple subgroups are allowed.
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
            <span className="font-medium">{subgroup.group_path}</span>
            <span className="text-muted-foreground">
              {subgroup.state.replace("_", " ")} · one subgroup bot{" "}
              {subgroup.bot_username ?? "not named"} · webhook{" "}
              {subgroup.webhook_configured ? "signed" : "missing"} · select repos:{" "}
              {subgroup.min_access_label ?? "Maintainer"}+
              {subgroup.expires_at
                ? ` · token expires ${new Date(subgroup.expires_at * 1000).toLocaleDateString()}`
                : ""}
            </span>
            {subgroup.detail && <span className="w-full">{subgroup.detail}</span>}
            <span className="flex-1" />
            <label className="flex items-center gap-1">
              Minimum access
              <select
                aria-label={`Minimum access for ${subgroup.group_path}`}
                className="border-border bg-background rounded-md border px-2 py-1"
                value={subgroup.min_access_level ?? 40}
                disabled={busy}
                onChange={(event) =>
                  void run(async () => {
                    const level = Number(event.target.value) as 30 | 40 | 50;
                    await updateGitLabSubgroup(subgroup.id, level);
                    setNotice(
                      `Factory users now need ${level === 30 ? "Developer" : level === 50 ? "Owner" : "Maintainer"} access to select repos in ${subgroup.group_path}.`,
                    );
                    await refresh();
                  })
                }
              >
                <option value={30}>Developer</option>
                <option value={40}>Maintainer</option>
                <option value={50}>Owner</option>
              </select>
            </label>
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
      <div className="grid gap-2 sm:grid-cols-2">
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
      <div className="flex flex-wrap items-end gap-2">
        <label className="flex min-w-64 flex-1 flex-col gap-1">
          Service-account token
          <Input
            aria-label="Subgroup service-account token"
            type="password"
            value={token}
            onChange={(event) => setToken(event.target.value)}
          />
        </label>
        <label className="flex min-w-64 flex-1 flex-col gap-1">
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
    </div>
  );
}
