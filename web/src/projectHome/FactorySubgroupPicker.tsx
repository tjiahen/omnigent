// Add repo: search eligible subgroup repos, or single-repo fallback.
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
  startGitLabIdentityOAuth,
  writeErrorMessage,
  type MaintainerRepo,
} from "@/lib/factoryApi";

export function FactorySubgroupPicker({
  projectId,
  active,
  onAdded,
  onSingleRepo,
}: {
  projectId: string;
  active: boolean;
  onAdded?: (linkId: string) => void;
  onSingleRepo?: () => void;
}) {
  const queryClient = useQueryClient();
  const [subgroupId, setSubgroupId] = useState("");
  const [token, setToken] = useState("");
  const [repos, setRepos] = useState<MaintainerRepo[]>([]);
  const [emptyDetail, setEmptyDetail] = useState<string | null>(null);
  const [checked, setChecked] = useState<Set<number>>(new Set());
  const [notice, setNotice] = useState<string | null>(null);
  const [search, setSearch] = useState("");
  const [tokenOpen, setTokenOpen] = useState(false);
  const subgroups = useQuery({
    queryKey: factoryKeys.gitlabSubgroups(projectId),
    queryFn: () => listProjectGitLabSubgroups(projectId),
    enabled: active,
    retry: false,
  });
  const connected = (subgroups.data?.data ?? []).filter((item) => item.state === "connected");
  const selectedSubgroup = subgroupId
    ? connected.find((item) => item.id === subgroupId)
    : connected[0];
  const accessLabel = selectedSubgroup?.min_access_label ?? "Maintainer";
  const listedFor = useRef("");
  const listSeq = useRef(0);

  const list = useMutation({
    mutationFn: (vars: { subgroupId: string; token: string; seq: number }) =>
      listMaintainerRepos(projectId, vars.subgroupId, vars.token),
    onSuccess: (result, vars) => {
      if (vars.seq !== listSeq.current) return;
      setRepos(result.data);
      setEmptyDetail(result.empty_detail);
      setChecked(
        new Set(result.data.filter((repo) => repo.selected).map((repo) => repo.gitlab_project_id)),
      );
      setNotice(
        result.data.length ? `Only repos where you are ${accessLabel} or above are listed.` : null,
      );
    },
    onError: (error, vars) => {
      if (vars.seq !== listSeq.current) return;
      listedFor.current = "";
      setRepos([]);
      setChecked(new Set());
      setNotice(writeErrorMessage(error));
    },
  });
  useEffect(() => {
    const selectedId = selectedSubgroup?.id;
    const entered = token.trim();
    if (!selectedId || (entered.length < 8 && !selectedSubgroup?.identity_linked)) return;
    const key = `${selectedId}:${entered || "identity"}`;
    if (listedFor.current === key) return;
    const timer = setTimeout(() => {
      listedFor.current = key;
      listSeq.current += 1;
      list.mutate({ subgroupId: selectedId, token: entered, seq: listSeq.current });
    }, 600);
    return () => clearTimeout(timer);
    // list identity changes each render; key guards repeat calls.
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [selectedSubgroup?.id, selectedSubgroup?.identity_linked, token]);
  const recheck = useMutation({
    mutationFn: () => recheckMaintainerRepos(projectId, selectedSubgroup?.id ?? "", token.trim()),
    onSuccess: (result) => {
      setNotice(
        result.data.length
          ? `Disabled ${result.data.length} channel(s): required access was revoked.`
          : `${accessLabel} access still valid for selected repos.`,
      );
      void queryClient.invalidateQueries({ queryKey: factoryKeys.gitlabLinks(projectId) });
      void queryClient.invalidateQueries({ queryKey: factoryKeys.channels(projectId) });
    },
    onError: (error) => setNotice(writeErrorMessage(error)),
  });
  const select = useMutation({
    mutationFn: () =>
      selectSubgroupRepos(projectId, selectedSubgroup?.id ?? "", token.trim(), [...checked]),
    onSuccess: (result) => {
      setToken("");
      setRepos([]);
      setChecked(new Set());
      setEmptyDetail(null);
      listedFor.current = "";
      listSeq.current += 1;
      setNotice(`Selected ${result.data.length} repo(s).`);
      if (result.data[0]) onAdded?.(result.data[0].id);
      void queryClient.invalidateQueries({ queryKey: factoryKeys.gitlabLinks(projectId) });
      void queryClient.invalidateQueries({ queryKey: factoryKeys.channels(projectId) });
    },
    onError: (error) => {
      setNotice(writeErrorMessage(error));
      void queryClient.invalidateQueries({ queryKey: factoryKeys.gitlabLinks(projectId) });
      void queryClient.invalidateQueries({ queryKey: factoryKeys.channels(projectId) });
    },
  });

  const breadcrumb =
    subgroups.data?.admin_breadcrumb ??
    "Ask an Omnigent admin to connect the GitLab subgroup in Settings → Admin → Channels.";

  const visibleRepos = repos.filter((repo) =>
    repo.project_path.toLowerCase().includes(search.trim().toLowerCase()),
  );
  const singleRepoButton = (
    <button
      type="button"
      className="text-primary self-start text-sm font-medium hover:underline"
      onClick={() => onSingleRepo?.()}
    >
      Connect a single repo →
    </button>
  );

  return (
    <div className="flex flex-col gap-3 text-sm">
      <p className="text-muted-foreground">
        Observe first. Nothing acts until you flip a rule live.
      </p>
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
              A connected subgroup needs repair. Ask an admin to reconnect it.
            </p>
          )}
          {singleRepoButton}
        </div>
      ) : (
        <>
          {connected.length > 1 ? (
            <label className="flex flex-col gap-1">
              Subgroup
              <select
                aria-label="Subgroup"
                className="border-border bg-background rounded-md border px-2 py-1.5"
                value={selectedSubgroup?.id ?? ""}
                onChange={(event) => {
                  setSubgroupId(event.target.value);
                  setRepos([]);
                  setChecked(new Set());
                  setEmptyDetail(null);
                  setToken("");
                  setTokenOpen(false);
                  setSearch("");
                  listedFor.current = "";
                  listSeq.current += 1;
                }}
              >
                {connected.map((subgroup) => (
                  <option key={subgroup.id} value={subgroup.id}>
                    {subgroup.group_path} · {subgroup.min_access_label ?? "Maintainer"}+
                  </option>
                ))}
              </select>
            </label>
          ) : (
            <p className="text-muted-foreground">
              Connected · {selectedSubgroup?.group_path} · {accessLabel}+
            </p>
          )}
          {!selectedSubgroup?.identity_linked && (
            <>
              <Button
                onClick={() => {
                  if (!selectedSubgroup) return;
                  if (!selectedSubgroup.oauth_available) {
                    setNotice(
                      "Ask an admin to setup the GitLab app for this subgroup, or use a maintainer token instead.",
                    );
                    return;
                  }
                  void startGitLabIdentityOAuth(projectId, selectedSubgroup.id)
                    .then((result) => window.location.assign(result.authorize_url))
                    .catch((error) => setNotice(writeErrorMessage(error)));
                }}
              >
                Connect GitLab
              </Button>
              {!selectedSubgroup?.oauth_available && (
                <p className="text-muted-foreground">
                  No GitLab app is setup for this subgroup yet.
                </p>
              )}
            </>
          )}
          {selectedSubgroup?.identity_linked && (
            <p className="text-muted-foreground">
              GitLab connected
              {selectedSubgroup.identity_username
                ? ` as ${selectedSubgroup.identity_username}`
                : ""}
              . Your repos load automatically.
            </p>
          )}
          {!tokenOpen ? (
            <button
              type="button"
              className="text-primary self-start text-sm font-medium hover:underline"
              onClick={() => setTokenOpen(true)}
            >
              Use a maintainer token instead
            </button>
          ) : (
            <div className="flex flex-wrap items-end gap-2">
              <label className="flex min-w-64 flex-1 flex-col gap-1">
                Your {accessLabel} token (checked once, not stored)
                <Input
                  aria-label={`${accessLabel} token for subgroup repos`}
                  type="password"
                  value={token}
                  onChange={(event) => {
                    setToken(event.target.value);
                    setRepos([]);
                    setChecked(new Set());
                    setEmptyDetail(null);
                    listedFor.current = "";
                    listSeq.current += 1;
                  }}
                />
              </label>
            </div>
          )}
          {(selectedSubgroup?.identity_linked || tokenOpen) && (
            <div>
              <Button
                size="sm"
                variant="ghost"
                disabled={
                  (!selectedSubgroup?.identity_linked && !token.trim()) || recheck.isPending
                }
                onClick={() => {
                  if (
                    window.confirm(
                      "Recheck access? Channels you selected whose access was revoked will be disabled.",
                    )
                  )
                    recheck.mutate();
                }}
              >
                Recheck access
              </Button>
            </div>
          )}
          {(selectedSubgroup?.identity_linked || tokenOpen) && (
            <label className="flex flex-col gap-1">
              <span className="sr-only">Search repos you maintain</span>
              <Input
                aria-label="Search repos you maintain"
                placeholder="Search repos you maintain"
                value={search}
                onChange={(event) => setSearch(event.target.value)}
              />
            </label>
          )}
          {list.isPending && <p role="status">Loading your {accessLabel} repos…</p>}
          {list.isError && (
            <p role="alert">
              {writeErrorMessage(list.error)}{" "}
              <Button
                size="sm"
                variant="outline"
                onClick={() => {
                  listedFor.current = "";
                  listSeq.current += 1;
                  if (selectedSubgroup)
                    list.mutate({
                      subgroupId: selectedSubgroup.id,
                      token: token.trim(),
                      seq: listSeq.current,
                    });
                }}
              >
                Retry
              </Button>
            </p>
          )}
          {emptyDetail && <p>{emptyDetail}</p>}
          {repos.length > 0 && visibleRepos.length === 0 && (
            <p className="text-muted-foreground">No repos match your search.</p>
          )}
          {visibleRepos.length > 0 && (
            <ul className="flex flex-col gap-1" aria-label="Eligible repos">
              {visibleRepos.map((repo) => (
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
          )}
          <Button
            disabled={checked.size === 0 || select.isPending || list.isPending}
            onClick={() => select.mutate()}
          >
            Add selected
          </Button>
          {singleRepoButton}
        </>
      )}
    </div>
  );
}
