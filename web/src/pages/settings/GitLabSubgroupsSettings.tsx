// Admin setup for GitLab subgroups: connect once, factory users pick repos.
import { useEffect, useState } from "react";
import { Button } from "@/components/ui/button";
import { Checkbox } from "@/components/ui/checkbox";
import { Input } from "@/components/ui/input";
import {
  connectGitLabSubgroup,
  disconnectGitLabSubgroup,
  listGitLabSubgroupsAdmin,
  startGitLabSubgroupOAuth,
  writeErrorMessage,
  type GitLabSubgroups,
} from "@/lib/factoryApi";
import { getCurrentIsAdmin } from "@/lib/identity";

export function GitLabSubgroupsSettings() {
  const [data, setData] = useState<GitLabSubgroups | null>(null);
  const [notice, setNotice] = useState<string | null>(null);
  const [instanceUrl, setInstanceUrl] = useState("");
  const [groupId, setGroupId] = useState("");
  const [groupPath, setGroupPath] = useState("");
  const [token, setToken] = useState("");
  const [allowPrivate, setAllowPrivate] = useState(false);
  const [busy, setBusy] = useState(false);
  const isAdmin = getCurrentIsAdmin();

  const refresh = async () => {
    try {
      const result = await listGitLabSubgroupsAdmin();
      setData(result);
      if (!instanceUrl && result.env.default_instance_url) {
        setInstanceUrl(result.env.default_instance_url);
      }
    } catch (error) {
      setNotice(writeErrorMessage(error));
    }
  };
  useEffect(() => {
    if (isAdmin) void refresh();
    const params = new URLSearchParams(window.location.search);
    const message = params.get("gitlab_subgroup_message");
    if (message) setNotice(message);
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [isAdmin]);

  if (!isAdmin) {
    return (
      <div className="text-sm">
        <p className="font-medium">GitLab subgroups</p>
        <p className="text-muted-foreground mt-1">
          Only an Omnigent admin can connect a subgroup. Ask an admin to connect it here; then
          factory users pick repos they maintain in Channels. Per-repo setup still works.
        </p>
      </div>
    );
  }

  const body = () => ({
    instance_url: instanceUrl.trim(),
    group_id: Number(groupId),
    group_path: groupPath.trim(),
    ...(allowPrivate ? { allow_private_instance: true } : {}),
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
          Connect each root subgroup once. Factory installs a signed group webhook and service
          account bot; factory users then select repos they maintain. Multiple subgroups are
          allowed.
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
              {subgroup.state.replace("_", " ")} · bot {subgroup.bot_username ?? "not named"} ·
              webhook {subgroup.webhook_configured ? "signed" : "missing"}
              {subgroup.expires_at
                ? ` · token expires ${new Date(subgroup.expires_at * 1000).toLocaleDateString()}`
                : ""}
            </span>
            {subgroup.detail && <span className="w-full">{subgroup.detail}</span>}
            <span className="flex-1" />
            {subgroup.state !== "disconnected" && (
              <Button
                size="sm"
                variant="ghost"
                disabled={busy}
                onClick={() =>
                  void run(async () => {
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
          Instance URL
          <Input
            aria-label="Subgroup instance URL"
            value={instanceUrl}
            onChange={(event) => setInstanceUrl(event.target.value)}
            placeholder="https://gitlab.example.com"
          />
        </label>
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
        <label className="flex items-center gap-2 pt-6">
          <Checkbox
            aria-label="Allow private GitLab instance"
            checked={allowPrivate}
            onCheckedChange={(checked) => setAllowPrivate(checked === true)}
          />
          Private/self-hosted instance
        </label>
      </div>
      {data?.env.configured ? (
        <div className="flex flex-wrap items-center gap-2">
          <Button
            size="sm"
            disabled={busy || !groupId || !groupPath}
            onClick={() =>
              void run(async () => {
                const result = await startGitLabSubgroupOAuth(body());
                window.location.assign(result.authorize_url);
              })
            }
          >
            Connect subgroup with GitLab
          </Button>
          <span className="text-muted-foreground">
            OAuth app is configured by the service owner in env.
          </span>
        </div>
      ) : (
        <p className="text-muted-foreground">
          No GitLab OAuth app in env. Paste a group/service token below, or ask the service owner to
          set OMNIGENT_GITLAB_INSTANCE and OMNIGENT_GITLAB_OAUTH_*.
        </p>
      )}
      <div className="flex flex-wrap items-end gap-2">
        <label className="flex min-w-64 flex-1 flex-col gap-1">
          Group/service token (fallback)
          <Input
            aria-label="Subgroup token"
            type="password"
            value={token}
            onChange={(event) => setToken(event.target.value)}
          />
        </label>
        <Button
          size="sm"
          variant="outline"
          disabled={busy || !groupId || !groupPath || !token}
          onClick={() =>
            void run(async () => {
              const result = await connectGitLabSubgroup({ ...body(), token });
              setToken("");
              setNotice(
                result.state === "connected"
                  ? `Connected ${result.group_path}. Factory users can now pick Maintainer repos.`
                  : (result.detail ?? "Subgroup needs repair."),
              );
              await refresh();
            })
          }
        >
          Connect with token
        </Button>
      </div>
    </div>
  );
}
