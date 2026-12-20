// Channels: the intake event stream and YAML editor. Observe rules only
// record decisions; live rules act once (Lead forward, ticket, ignore),
// optionally batched per rule + entity, and suppress legacy forwarding.

import { useEffect, useState } from "react";
import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { Button } from "@/components/ui/button";
import {
  Dialog,
  DialogContent,
  DialogDescription,
  DialogFooter,
  DialogHeader,
  DialogTitle,
} from "@/components/ui/dialog";
import { Spinner } from "@/components/ui/spinner";
import { Textarea } from "@/components/ui/textarea";
import {
  checkGitLabChannelHealth,
  factoryKeys,
  getChannelIntake,
  listChannelEvents,
  listGitLabLinks,
  repairGitLabChannel,
  putChannelIntake,
  rollbackChannelIntake,
  testChannelIntake,
  writeErrorMessage,
  type GitLabChannelHealth,
} from "@/lib/factoryApi";
import { relativeTime } from "@/lib/relativeTime";
import { FactoryNewChannelWizard } from "./FactoryNewChannelWizard";

const DECISIONS = [
  "all",
  "pending",
  "retrying",
  "routed",
  "batched",
  "would_route",
  "would_batch",
  "action_failed",
  "escalated",
  "dropped",
  "coalesced",
] as const;

const DECISION_TONE: Record<string, string> = {
  routed: "bg-emerald-500/10 text-emerald-700 dark:text-emerald-300",
  would_route: "bg-sky-500/10 text-sky-700 dark:text-sky-300",
  would_batch: "bg-sky-500/10 text-sky-700 dark:text-sky-300",
  batched: "bg-violet-500/10 text-violet-700 dark:text-violet-300",
  pending: "bg-amber-500/10 text-amber-700 dark:text-amber-300",
  retrying: "bg-amber-500/10 text-amber-700 dark:text-amber-300",
  action_failed: "bg-destructive/10 text-destructive",
  escalated: "bg-destructive/10 text-destructive",
  dropped: "bg-muted text-muted-foreground",
  coalesced: "bg-muted text-muted-foreground",
};

export function FactoryProjectChannels({
  projectId,
  active,
  canManage = false,
}: {
  projectId: string;
  active: boolean;
  canManage?: boolean;
}) {
  const queryClient = useQueryClient();
  const [decision, setDecision] = useState<(typeof DECISIONS)[number]>("all");
  const [editorOpen, setEditorOpen] = useState(false);
  const [yaml, setYaml] = useState("");
  const [notice, setNotice] = useState<string | null>(null);
  const [confirmSave, setConfirmSave] = useState(false);
  const [wizardOpen, setWizardOpen] = useState(false);
  const [selectedChannel, setSelectedChannel] = useState<string | null>(() =>
    new URLSearchParams(window.location.search).get("channel"),
  );
  const [health, setHealth] = useState<Record<string, GitLabChannelHealth>>({});

  const events = useQuery({
    queryKey: [...factoryKeys.channels(projectId), decision],
    queryFn: () => listChannelEvents(projectId, decision === "all" ? null : decision),
    enabled: active,
    refetchInterval: active ? 5_000 : false,
  });
  const links = useQuery({
    queryKey: factoryKeys.gitlabLinks(projectId),
    queryFn: () => listGitLabLinks(projectId),
    enabled: active,
    retry: false,
  });
  const intake = useQuery({
    queryKey: [...factoryKeys.channels(projectId), "intake"],
    queryFn: () => getChannelIntake(projectId),
    enabled: active,
  });

  useEffect(() => {
    if (editorOpen && intake.data) setYaml(intake.data.yaml);
  }, [editorOpen, intake.data]);

  const invalidate = () =>
    void queryClient.invalidateQueries({ queryKey: factoryKeys.channels(projectId) });
  const save = useMutation({
    mutationFn: (confirm: boolean) => putChannelIntake(projectId, yaml, confirm),
    onSuccess: (saved) => {
      setNotice(`Saved intake v${saved.version}. Live rules act on the next delivery.`);
      setConfirmSave(false);
      setEditorOpen(false);
      invalidate();
    },
    onError: (error) => {
      const message = writeErrorMessage(error);
      setNotice(message);
      setConfirmSave(message.includes("Small batches"));
    },
  });
  const test = useMutation({
    mutationFn: () => testChannelIntake(projectId, yaml),
    onSuccess: (result) =>
      setNotice(
        `Test vs last ${result.tested}: would route ${result.would_route}, ` +
          `dropped ${result.dropped}, coalesced ${result.coalesced}, changed ${result.changed}.`,
      ),
    onError: (error) => setNotice(writeErrorMessage(error)),
  });
  const rollback = useMutation({
    mutationFn: (confirm: boolean) => rollbackChannelIntake(projectId, confirm),
    onSuccess: (saved) => {
      setYaml(saved.yaml);
      setNotice(`Rolled back; now intake v${saved.version}.`);
      invalidate();
    },
    onError: (error) => {
      const message = writeErrorMessage(error);
      setNotice(message);
      setConfirmSave(message.includes("Small batches"));
    },
  });

  const checkHealth = useMutation({
    mutationFn: (linkId: string) => checkGitLabChannelHealth(projectId, linkId),
    onSuccess: (result) =>
      setHealth((current) => ({ ...current, [result.binding_id]: result })),
    onError: (error) => setNotice(writeErrorMessage(error)),
  });
  const repairChannel = useMutation({
    mutationFn: (linkId: string) => repairGitLabChannel(projectId, linkId),
    onSuccess: (result) => {
      setHealth((current) => ({ ...current, [result.binding_id]: result }));
      setNotice(
        (result.steps ?? []).map((step) => `${step.name}: ${step.detail}`).join(" ") ||
          "Channel repair checked.",
      );
      void queryClient.invalidateQueries({ queryKey: factoryKeys.gitlabLinks(projectId) });
    },
    onError: (error) => setNotice(writeErrorMessage(error)),
  });

  const channels = links.data?.data ?? [];
  const selected = channels.find((link) => link.id === selectedChannel) ?? null;
  const visibleEvents = (events.data?.items ?? []).filter(
    (item) => !selected || !item.binding_id || item.binding_id === selected.id,
  );
  const oauthMessage = new URLSearchParams(window.location.search).get("gitlab_oauth_message");

  return (
    <div className="flex min-h-0 flex-1 flex-col gap-3 overflow-auto p-4">
      <div className="flex flex-wrap items-start gap-3">
        <div className="min-w-0 flex-1">
          <h2 className="text-base font-semibold">Channels</h2>
          <p className="text-muted-foreground mt-0.5 max-w-2xl text-sm">
            {"Observe is a true shadow — no legacy tickets; live rules act once. Unsaved projects keep legacy forwarding."}
          </p>
        </div>
        <div className="flex shrink-0 items-center gap-2">
          <Button size="sm" variant="outline" onClick={() => setEditorOpen(true)}>
            Edit intake
          </Button>
          {canManage && (
            <Button size="sm" onClick={() => setWizardOpen(true)}>
              + New channel
            </Button>
          )}
        </div>
      </div>
      <div
        role="group"
        aria-label="Filter by decision"
        className="-mx-1 flex gap-1.5 overflow-x-auto px-1 pb-1"
      >
        {DECISIONS.map((value) => (
          <button
            key={value}
            type="button"
            aria-pressed={decision === value}
            onClick={() => setDecision(value)}
            className={
              decision === value
                ? "bg-foreground text-background shrink-0 rounded-full px-3 py-1 text-xs font-medium whitespace-nowrap"
                : "border-border text-muted-foreground hover:text-foreground hover:border-foreground/30 shrink-0 rounded-full border px-3 py-1 text-xs whitespace-nowrap transition-colors"
            }
          >
            {value === "all" ? "All" : value.replaceAll("_", " ")}
          </button>
        ))}
      </div>
      {oauthMessage && <p className="text-sm">{oauthMessage}</p>}
      {channels.length > 0 && (
        <section aria-label="Channels" className="flex flex-col gap-2">
          {channels.length > 1 && (
            <div className="flex flex-wrap gap-2">
              <Button
                size="sm"
                variant={selected ? "outline" : "default"}
                onClick={() => setSelectedChannel(null)}
              >
                All channels
              </Button>
              {channels.map((link) => (
                <Button
                  key={link.id}
                  size="sm"
                  variant={selected?.id === link.id ? "default" : "outline"}
                  onClick={() => setSelectedChannel(link.id)}
                >
                  {link.project_path ?? `Project ${link.gitlab_project_id}`}
                </Button>
              ))}
            </div>
          )}
          {(selected ? [selected] : channels).map((link) => (
            <div key={link.id} className="border-border flex flex-col gap-2 rounded-lg border p-3">
              <div className="flex flex-wrap items-center gap-x-2 gap-y-1">
                <span
                  aria-hidden
                  className={`size-2 shrink-0 rounded-full ${
                    link.service_account?.token_state === "needs_repair"
                      ? "bg-amber-500"
                      : link.service_account?.configured
                        ? "bg-emerald-500"
                        : "bg-muted-foreground/40"
                  }`}
                />
                <span className="font-medium">
                  {link.project_path ?? `Project ${link.gitlab_project_id}`}
                </span>
                <span className="bg-muted text-muted-foreground rounded-full px-2 py-0.5 text-xs">
                  {link.state}
                </span>
                <span className="flex-1" />
                {canManage && (
                  <>
                    <Button
                      size="sm"
                      variant="ghost"
                      loading={checkHealth.isPending}
                      onClick={() => checkHealth.mutate(link.id)}
                      aria-label={`Check channel health for ${link.project_path ?? link.gitlab_project_id}`}
                    >
                      Check
                    </Button>
                    <Button
                      size="sm"
                      variant="ghost"
                      loading={repairChannel.isPending}
                      onClick={() => repairChannel.mutate(link.id)}
                      aria-label={`Repair channel for ${link.project_path ?? link.gitlab_project_id}`}
                    >
                      Repair
                    </Button>
                  </>
                )}
              </div>
              <p className="text-muted-foreground text-sm">
                bot{" "}
                {link.service_account?.configured
                  ? link.service_account.token_state === "needs_repair"
                    ? "needs repair"
                    : `configured (${link.service_account.bot_username ?? "bot"})`
                  : "not configured"}{" "}
                · webhook signed · last delivery{" "}
                {link.last_delivery_at ? relativeTime(link.last_delivery_at * 1000) : "never"} ·
                intake v{intake.data?.version ?? 0} ·{" "}
                <a className="underline" href="?connections=gitlab">
                  Manage in Connections
                </a>
              </p>
              {health[link.id] && (
                <ul aria-label="Channel health" className="text-sm">
                  {health[link.id].checks.map((item) => (
                    <li key={item.name}>
                      {item.ok === true ? "✓" : item.ok === false ? "✗" : "?"} {item.name}:{" "}
                      {item.detail}
                    </li>
                  ))}
                  {(health[link.id].steps ?? []).map((step) => (
                    <li key={`step-${step.name}`}>
                      {step.ok === true ? "✓" : step.ok === false ? "✗" : "?"} repair {step.name}:{" "}
                      {step.detail}
                    </li>
                  ))}
                </ul>
              )}
            </div>
          ))}
        </section>
      )}
      {notice && !editorOpen && <p className="text-sm">{notice}</p>}
      {events.isPending ? (
        <Spinner />
      ) : events.isError ? (
        <p className="text-sm">{writeErrorMessage(events.error)}</p>
      ) : (
        <>
          <p className="text-muted-foreground text-sm">
            Dropped noise: {events.data.dropped_count}
          </p>
          <div className="overflow-x-auto"><table className="w-full min-w-[42rem] text-left text-sm">
            <thead>
              <tr className="text-muted-foreground">
                <th className="py-1 pr-2 font-medium">Time</th>
                <th className="py-1 pr-2 font-medium">Event</th>
                <th className="py-1 pr-2 font-medium">Entity</th>
                <th className="py-1 pr-2 font-medium">Decision</th>
                <th className="py-1 pr-2 font-medium">Reason</th>
                <th className="py-1 pr-2 font-medium">Rule</th>
                <th className="py-1 font-medium">Config</th>
              </tr>
            </thead>
            <tbody>
              {visibleEvents.map((item) => (
                <tr key={item.external_id} className="border-t">
                  <td className="py-1.5 pr-2 whitespace-nowrap">
                    {relativeTime(item.created_at * 1000)}
                  </td>
                  <td className="py-1.5 pr-2">
                    {item.source} · {item.type}
                  </td>
                  <td className="max-w-56 truncate py-1.5 pr-2" title={item.entity_key}>
                    {item.entity_key}
                  </td>
                  <td className="py-1.5 pr-2 whitespace-nowrap">
                    <span
                      className={`inline-flex rounded-full px-2 py-0.5 text-xs font-medium ${DECISION_TONE[item.decision] ?? "bg-muted text-muted-foreground"}`}
                    >
                      {item.decision.replaceAll("_", " ")}
                    </span>
                    {item.action ? (
                      <span className="text-muted-foreground"> · {item.action.replaceAll("_", " ")}</span>
                    ) : null}
                    {item.batch_id ? (
                      <span className="text-muted-foreground"> · batch {item.batch_id.slice(0, 8)}</span>
                    ) : null}
                  </td>
                  <td className="py-1.5 pr-2">
                    {item.reason}
                    {item.attempts ? ` · attempt ${item.attempts}` : ""}
                    {item.escalation
                      ? ` · needs you · cap ${item.escalation.cap}, ${item.escalation.attempts.length} attempts`
                      : ""}
                    {item.next_retry_at
                      ? ` · next retry ${relativeTime(item.next_retry_at * 1000)}`
                      : ""}
                    {item.duplicate_count ? ` · dup ×${item.duplicate_count}` : ""}
                  </td>
                  <td className="py-1.5 pr-2">{item.rule ?? "—"}</td>
                  <td className="py-1.5">v{item.config_version}</td>
                </tr>
              ))}
              {visibleEvents.length === 0 && (
                <tr>
                  <td colSpan={7} className="text-muted-foreground py-4">
                    No channel events yet. GitLab deliveries will appear here with the decision the
                    intake rules made.
                  </td>
                </tr>
              )}
            </tbody>
          </table></div>
        </>
      )}

      <FactoryNewChannelWizard
        projectId={projectId}
        open={wizardOpen}
        onOpenChange={setWizardOpen}
      />
      <Dialog open={editorOpen} onOpenChange={setEditorOpen}>
        <DialogContent className="max-w-2xl">
          <DialogHeader>
            <DialogTitle>Edit intake</DialogTitle>
            <DialogDescription>
              Common case is two lines (pipeline_failed: do: …); name, mode, when and batch are
              optional knobs. Event context is attached automatically, no templating in do:. Saved
              in project settings
              {intake.data ? ` · v${intake.data.version}` : ""}. mode: live acts on the next
              delivery; add batch: 5m or batch: {"{ window: 5m, max: 20 }"} to digest events per
              rule and entity.
            </DialogDescription>
          </DialogHeader>
          <Textarea
            aria-label="Intake YAML"
            className="min-h-72 font-mono text-xs"
            value={yaml}
            onChange={(event) => setYaml(event.target.value)}
          />
          <p className="text-muted-foreground text-xs">
            GitLab webhook triggers are set on the hook (issues, merge requests, pipelines, and
            notes). The secret is in Connections.
          </p>
          {notice && <p className="text-sm">{notice}</p>}
          <DialogFooter>
            {intake.data?.has_previous && (
              <Button variant="outline" onClick={() => rollback.mutate(confirmSave)}>
                Rollback
              </Button>
            )}
            <Button variant="outline" onClick={() => test.mutate()} disabled={test.isPending}>
              Test vs last 100
            </Button>
            <Button variant="outline" onClick={() => setEditorOpen(false)}>
              Cancel
            </Button>
            {confirmSave ? (
              <Button onClick={() => save.mutate(true)} disabled={save.isPending}>
                Confirm: flip live anyway
              </Button>
            ) : (
              <Button onClick={() => save.mutate(false)} disabled={save.isPending}>
                Save
              </Button>
            )}
          </DialogFooter>
        </DialogContent>
      </Dialog>
    </div>
  );
}
