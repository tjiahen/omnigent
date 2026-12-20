// Pick Maintainer repos from an admin-connected GitLab subgroup.
import { useState } from "react";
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
}: {
  projectId: string;
  active: boolean;
  onCreated?: (linkId: string) => void;
}) {
  const queryClient = useQueryClient();
  const [subgroupId, setSubgroupId] = useState("");
  const [token, setToken] = useState("");
  const [repos, setRepos] = useState<MaintainerRepo[]>([]);
  const [emptyDetail, setEmptyDetail] = useState<string | null>(null);
  const [checked, setChecked] = useState<Set<number>>(new Set());
  const [notice, setNotice] = useState<string | null>(null);
  const subgroups = useQuery({
    queryKey: [...factoryKeys.channels(projectId), "subgroups"],
    queryFn: () => listProjectGitLabSubgroups(projectId),
    enabled: active,
    retry: false,
  });
  const connected = (subgroups.data?.data ?? []).filter((item) => item.state === "connected");
  const selectedSubgroup = connected.find((item) => item.id === subgroupId) ?? connected[0];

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
          ? "Only repos where you are Maintainer are listed. Your token is not stored."
          : null,
      );
    },
    onError: (error) => setNotice(writeErrorMessage(error)),
  });
  const recheck = useMutation({
    mutationFn: () => recheckMaintainerRepos(projectId, selectedSubgroup?.id ?? "", token),
    onSuccess: (result) => {
      setNotice(
        result.data.length
          ? `Disabled ${result.data.length} channel(s): Maintainer access was revoked.`
          : "Maintainer access still valid for selected repos.",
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
    "Ask an Omnigent admin to connect the GitLab subgroup in Settings → Connections → GitLab subgroups.";

  return (
    <div className="border-border mt-4 flex flex-col gap-3 rounded-lg border p-4 text-sm">
      <div>
        <p className="font-medium">Add repos from a connected subgroup</p>
        <p className="text-muted-foreground mt-0.5">
          Admin connects the subgroup once. You select repos you maintain; channels start in observe
          mode.
        </p>
      </div>
      {notice && <p role="status">{notice}</p>}
      {connected.length === 0 ? (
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
                  {subgroup.group_path} · connected
                </option>
              ))}
            </select>
          </label>
          <div className="flex flex-wrap items-end gap-2">
            <label className="flex min-w-64 flex-1 flex-col gap-1">
              Your Maintainer token (checked once, not stored)
              <Input
                aria-label="Maintainer token for subgroup repos"
                type="password"
                value={token}
                onChange={(event) => setToken(event.target.value)}
              />
            </label>
            <Button
              size="sm"
              variant="outline"
              disabled={!token || list.isPending}
              onClick={() => list.mutate()}
            >
              List my Maintainer repos
            </Button>
            <Button
              size="sm"
              variant="ghost"
              disabled={!token || recheck.isPending}
              onClick={() => recheck.mutate()}
            >
              Recheck access
            </Button>
          </div>
          {emptyDetail && <p>{emptyDetail}</p>}
          {repos.length > 0 && (
            <>
              <ul className="flex flex-col gap-1" aria-label="Maintainer repos">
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
                        Maintainer{repo.selected ? " · already selected" : ""}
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
