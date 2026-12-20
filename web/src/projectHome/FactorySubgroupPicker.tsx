// Pick eligible repos: connected subgroup, or single-repo fallback.
import { useEffect, useRef, useState } from "react";
import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { Button } from "@/components/ui/button";
import { Checkbox } from "@/components/ui/checkbox";
import { Input } from "@/components/ui/input";
import {
  factoryKeys,
  listMaintainerRepos,
  listProjectGitLabSubgroups,
  recheckMaintainerRepos,
  selectSubgroupRepos,
  writeErrorMessage,
  type MaintainerRepo,
} from "@/lib/factoryApi";

export function FactorySubgroupPicker({
  projectId,
  active,
  onCreated,
  onInstanceSetup,
}: {
  projectId: string;
  active: boolean;
  onCreated?: (linkId: string) => void;
  onInstanceSetup?: () => void;
}) {
  const queryClient = useQueryClient();
  const [subgroupId, setSubgroupId] = useState("");
  const [token, setToken] = useState("");
  const [repos, setRepos] = useState<MaintainerRepo[]>([]);
  const [emptyDetail, setEmptyDetail] = useState<string | null>(null);
  const [checked, setChecked] = useState<Set<number>>(new Set());
  const [notice, setNotice] = useState<string | null>(null);
  const [source, setSource] = useState<"subgroup" | "instance">("subgroup");
  const subgroups = useQuery({
    queryKey: [...factoryKeys.channels(projectId), "subgroups"],
    queryFn: () => listProjectGitLabSubgroups(projectId),
    enabled: active,
    retry: false,
  });
  const connected = (subgroups.data?.data ?? []).filter((item) => item.state === "connected");
  const selectedSubgroup = connected.find((item) => item.id === subgroupId) ?? connected[0];
  const accessLabel = selectedSubgroup?.min_access_label ?? "Maintainer";
  const listedFor = useRef("");

  const list = useMutation({
    mutationFn: () => listMaintainerRepos(projectId, selectedSubgroup?.id ?? "", token),
    onSuccess: (result) => {
      setRepos(result.data);
      setEmptyDetail(result.empty_detail);
      setChecked(
        new Set(result.data.filter((repo) => repo.selected).map((repo) => repo.gitlab_project_id)),
      );
      setNotice(
        result.data.length
          ? `Only repos where you are ${accessLabel} or above are listed. Your token is not stored.`
          : null,
      );
    },
    onError: (error) => setNotice(writeErrorMessage(error)),
  });
  useEffect(() => {
    const subgroupId = selectedSubgroup?.id;
    const entered = token.trim();
    if (source !== "subgroup" || !subgroupId || entered.length < 8) return;
    const key = `${subgroupId}:${entered}`;
    if (listedFor.current === key) return;
    const timer = setTimeout(() => {
      listedFor.current = key;
      list.mutate();
    }, 600);
    return () => clearTimeout(timer);
    // list identity changes each render; key guards repeat calls.
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [source, selectedSubgroup?.id, token]);
  const recheck = useMutation({
    mutationFn: () => recheckMaintainerRepos(projectId, selectedSubgroup?.id ?? "", token),
    onSuccess: (result) => {
      setNotice(
        result.data.length
          ? `Disabled ${result.data.length} channel(s): required access was revoked.`
          : `${accessLabel} access still valid for selected repos.`,
      );
      void queryClient.invalidateQueries({ queryKey: factoryKeys.gitlabLinks(projectId) });
    },
    onError: (error) => setNotice(writeErrorMessage(error)),
  });
  const select = useMutation({
    mutationFn: () =>
      selectSubgroupRepos(projectId, selectedSubgroup?.id ?? "", token, [...checked]),
    onSuccess: (result) => {
      setToken("");
      setNotice(
        `Selected ${result.data.length} repo channel(s) in observe mode. One repo has one ingress; any per-repo webhook was disabled.`,
      );
      if (result.data[0]) onCreated?.(result.data[0].id);
      void queryClient.invalidateQueries({ queryKey: factoryKeys.gitlabLinks(projectId) });
      void queryClient.invalidateQueries({ queryKey: factoryKeys.channels(projectId) });
    },
    onError: (error) => setNotice(writeErrorMessage(error)),
  });

  const breadcrumb =
    subgroups.data?.admin_breadcrumb ??
    "Ask an Omnigent admin to connect the GitLab subgroup in Settings → Administration → GitLab subgroups.";

  return (
    <div className="border-border mt-4 flex flex-col gap-3 rounded-lg border p-4 text-sm">
      <div>
        <p className="font-medium">Add repos</p>
        <p className="text-muted-foreground mt-0.5">
          Pick repos from a connected subgroup, or add one repo directly. Channels start in
          observe mode.
        </p>
        <div className="mt-2 flex flex-wrap gap-2" role="radiogroup" aria-label="Repo source">
          <Button
            size="sm"
            variant={source === "subgroup" ? "default" : "outline"}
            aria-pressed={source === "subgroup"}
            onClick={() => setSource("subgroup")}
          >
            Connected subgroup (recommended)
          </Button>
          <Button
            size="sm"
            variant={source === "instance" ? "default" : "outline"}
            aria-pressed={source === "instance"}
            onClick={() => setSource("instance")}
          >
            Single repo fallback
          </Button>
        </div>
      </div>
      {notice && <p role="status">{notice}</p>}
      {source === "instance" ? (
        <div className="flex flex-col items-start gap-2">
          <p className="text-muted-foreground">
            Add one repo directly — for repos outside a connected subgroup, or a subgroup an
            admin has not connected yet.
          </p>
          <Button size="sm" onClick={() => onInstanceSetup?.()}>
            Add single repo
          </Button>
        </div>
      ) : connected.length === 0 ? (
        <div className="flex flex-col items-start gap-2">
          <p>{breadcrumb}</p>
          <Button
            size="sm"
            variant="outline"
            onClick={() => {
              void navigator.clipboard?.writeText(breadcrumb);
              setNotice("Copied admin request.");
            }}
          >
            Copy admin request
          </Button>
          {(subgroups.data?.data ?? []).some((item) => item.state === "needs_repair") && (
            <p className="text-muted-foreground">
              A connected subgroup needs repair (token expired or webhook missing). Ask an admin to
              reconnect it.
            </p>
          )}
        </div>
      ) : (
        <>
          <label className="flex flex-col gap-1">
            Subgroup
            <select
              aria-label="Connected subgroup"
              className="border-border bg-background rounded-md border px-2 py-1.5"
              value={selectedSubgroup?.id ?? ""}
              onChange={(event) => {
                setSubgroupId(event.target.value);
                setRepos([]);
                setChecked(new Set());
              }}
            >
              {connected.map((subgroup) => (
                <option key={subgroup.id} value={subgroup.id}>
                  {subgroup.group_path} · {subgroup.min_access_label ?? "Maintainer"}+
                </option>
              ))}
            </select>
          </label>
          <p className="text-muted-foreground">
            Setup detail: one bot ({selectedSubgroup?.bot_username ?? "subgroup bot"}) is shared
            by this subgroup. Enter your token and your repos load automatically.
          </p>
          <div className="flex flex-wrap items-end gap-2">
            <label className="flex min-w-64 flex-1 flex-col gap-1">
              Your {accessLabel} token (checked once, not stored)
              <Input
                aria-label={`${accessLabel} token for subgroup repos`}
                type="password"
                value={token}
                onChange={(event) => setToken(event.target.value)}
              />
            </label>
            <Button
              size="sm"
              variant="ghost"
              disabled={!token || recheck.isPending}
              onClick={() => recheck.mutate()}
            >
              Recheck access
            </Button>
          </div>
          {list.isPending && <p role="status">Loading your {accessLabel} repos…</p>}
          {list.isError && <p role="alert">{writeErrorMessage(list.error)}</p>}
          {emptyDetail && <p>{emptyDetail}</p>}
          {repos.length > 0 && (
            <>
              <ul className="flex flex-col gap-1" aria-label="Eligible repos">
                {repos.map((repo) => (
                  <li key={repo.gitlab_project_id}>
                    <label className="hover:bg-muted flex items-center gap-2 rounded-md px-2 py-1.5">
                      <Checkbox
                        aria-label={`Select ${repo.project_path}`}
                        checked={checked.has(repo.gitlab_project_id)}
                        onCheckedChange={(value) =>
                          setChecked((current) => {
                            const next = new Set(current);
                            if (value === true) next.add(repo.gitlab_project_id);
                            else next.delete(repo.gitlab_project_id);
                            return next;
                          })
                        }
                      />
                      <span className="font-medium">{repo.project_path}</span>
                      <span className="text-muted-foreground">
                        {repo.access_level >= 50
                          ? "Owner"
                          : repo.access_level >= 40
                            ? "Maintainer"
                            : "Developer"}
                        {repo.selected ? " · already selected" : ""}
                      </span>
                    </label>
                  </li>
                ))}
              </ul>
              <div>
                <Button
                  size="sm"
                  disabled={checked.size === 0 || select.isPending}
                  onClick={() => select.mutate()}
                >
                  Select repos (observe)
                </Button>
              </div>
            </>
          )}
        </>
      )}
    </div>
  );
}
