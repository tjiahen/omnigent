// Channels: multiple GitLab repos per Factory project. Top switcher picks
// the channel; left rail sections show Stream, Intake rules, Health, Setup
// for it. Observe records only; live rules pipe the envelope to Lead.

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
import { Select, SelectContent, SelectItem, SelectTrigger } from "@/components/ui/select";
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
  type ChannelEvent,
  type GitLabChannelHealth,
  type GitLabLink,
} from "@/lib/factoryApi";
import { relativeTime } from "@/lib/relativeTime";
import { FactoryNewChannelWizard } from "./FactoryNewChannelWizard";
import { FactorySubgroupPicker } from "./FactorySubgroupPicker";

const SECTIONS = ["Stream", "Intake rules", "Health", "Setup"] as const;
type Section = (typeof SECTIONS)[number];

const FILTERS = ["All", "Needs attention", "Observe", "Live", "Dropped"] as const;
type Filter = (typeof FILTERS)[number];

function inFilter(item: ChannelEvent, filter: Filter): boolean {
  switch (filter) {
    case "Needs attention":
      return ["escalated", "action_failed", "retrying"].includes(item.decision);
    case "Observe":
      return ["would_route", "would_batch"].includes(item.decision);
    case "Live":
      return ["routed", "batched", "pending"].includes(item.decision);
    case "Dropped":
      return ["dropped", "coalesced"].includes(item.decision);
    default:
      return true;
  }
}

const EVENT_LABEL: Record<string, string> = {
  issue_opened: "Issue opened",
  issue_updated: "Issue updated",
  issue_closed: "Issue closed",
  mr_opened: "Merge request opened",
  mr_updated: "Merge request updated",
  mr_merged: "Merge request merged",
  mr_closed: "Merge request closed",
  pipeline_failed: "Pipeline failed",
  pipeline_succeeded: "Pipeline succeeded",
  pipeline_updated: "Pipeline updated",
  note_created: "Comment added",
};

const REASON_LABEL: Record<string, string> = {
  mode_observe: "Observe mode — nothing acted yet",
  mode_live: "Live rule acted",
  rule_ignore: "Rule says ignore",
  cel_false: "Rule condition did not match",
  cel_error: "Rule condition errored — dropped safely",
  invalid_config: "Intake rules are invalid — fix them in Intake rules",
  duplicate_business_key: "Same pipeline already handled",
  bot_actor: "From the Factory bot itself",
  confidential: "Confidential — content hidden",
  synthetic_test: "Signed test delivery",
  unmapped_event: "Event type not mapped",
  suppressed_by_mode: "Rule turned off before it acted",
  revoked: "Channel disconnected before it acted",
  budget_exceeded: "Daily wake budget reached",
  attempt_cap: "Retry limit reached — needs a human",
  lead_not_started: "Lead session not running yet",
  batch_join_retry: "Batch was flushing — will retry",
};

function decisionLabel(item: ChannelEvent): string {
  switch (item.decision) {
    case "would_route":
      return "Would wake Lead";
    case "would_batch":
      return "Would batch";
    case "routed":
      return item.action === "ignore" ? "Ignored" : "Woke Lead";
    case "batched":
      return "Batched";
    case "pending":
      return "Queued";
    case "retrying":
      return "Retrying";
    case "action_failed":
      return "Failed";
    case "escalated":
      return "Needs attention";
    case "coalesced":
      return "Duplicate — skipped";
    default:
      return "Dropped";
  }
}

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

function entityLabel(item: ChannelEvent): string {
  const number = item.event?.entity_number;
  switch (item.event?.entity_kind) {
    case "issue":
      return number ? `Issue #${number}` : "Issue";
    case "mr":
      return number ? `MR !${number}` : "Merge request";
    case "pipeline":
      return item.event?.run_id
        ? `Pipeline #${item.event.run_id}${number ? ` · MR !${number}` : ""}`
        : "Pipeline";
    case "note":
      return number ? `Comment on #${number}` : "Comment";
    default:
      return item.event?.title || "Event";
  }
}

// Read-only view of the built-in GitLab preset: webhook event -> the
// generic envelope fields intake rules and CEL conditions can use.
const MAPPER_PRESET: [string, string][] = [
  ["Issue opened / updated / closed", "issue_opened · issue.number, issue.labels, issue.title"],
  ["Merge request opened / merged", "mr_opened · mr.number, mr.tracked, mr.draft"],
  ["Pipeline failed / succeeded", "pipeline_failed · failed_jobs, run_id, commit"],
  ["Comment added", "note_created · actor, entity number"],
];

function channelLabel(channel: GitLabLink): string {
  return channel.project_path ?? `Project ${channel.gitlab_project_id}`;
}

function channelStatus(channel: GitLabLink): string {
  if (channel.service_account?.token_state === "needs_repair") return "needs repair";
  return channel.state;
}

function channelDot(channel: GitLabLink): string {
  if (channel.service_account?.token_state === "needs_repair") return "bg-amber-500";
  return channel.service_account?.configured ? "bg-emerald-500" : "bg-muted-foreground/40";
}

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
  const [section, setSection] = useState<Section>("Stream");
  const [filter, setFilter] = useState<Filter>("All");
  const [editorOpen, setEditorOpen] = useState(false);
  const [yaml, setYaml] = useState("");
  const [notice, setNotice] = useState<string | null>(null);
  const [confirmSave, setConfirmSave] = useState(false);
  const [wizardOpen, setWizardOpen] = useState(false);
  const [health, setHealth] = useState<Record<string, GitLabChannelHealth>>({});
  const [selectedId, setSelectedId] = useState<string | null>(() =>
    new URLSearchParams(window.location.search).get("channel"),
  );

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

  const channelList = links.data?.data ?? [];
  const channel = channelList.find((item) => item.id === selectedId) ?? channelList[0] ?? null;
  const events = useQuery({
    queryKey: [...factoryKeys.channels(projectId), channel?.id ?? "none"],
    queryFn: () => listChannelEvents(projectId, null, channel?.id ?? null),
    enabled: active && channel !== null,
    refetchInterval: active ? 5_000 : false,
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
    onSuccess: (result) => setHealth((current) => ({ ...current, [result.binding_id]: result })),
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

  const repoName = channel ? channelLabel(channel) : null;
  const visibleEvents = (events.data?.items ?? []).filter((item) => inFilter(item, filter));
  const oauthMessage = new URLSearchParams(window.location.search).get("gitlab_oauth_message");
  const botNeedsRepair = channel?.service_account?.token_state === "needs_repair";

  return (
    <div className="flex min-h-0 flex-1 flex-col overflow-auto p-4">
      <div className="flex flex-wrap items-start gap-3">
        <div className="min-w-0 flex-1">
          <h2 className="flex items-center gap-2 text-base font-semibold">
            {channel && (
              <span
                aria-hidden
                className={`size-2 shrink-0 rounded-full ${
                  botNeedsRepair
                    ? "bg-amber-500"
                    : channel.service_account?.configured
                      ? "bg-emerald-500"
                      : "bg-muted-foreground/40"
                }`}
              />
            )}
            {repoName ?? "Channels"}
            {channel && (
              <span className="bg-muted text-muted-foreground rounded-full px-2 py-0.5 text-xs font-normal">
                GitLab
              </span>
            )}
          </h2>
          <p className="text-muted-foreground mt-0.5 max-w-2xl text-sm">
            {channel
              ? "Observe rules only record what would happen. Live rules pipe the event envelope to Lead, who decides whether to create a ticket."
              : "Link a GitLab repo. Events land here first in observe mode — nothing acts until you flip a rule live."}
          </p>
        </div>
        {channel && (
          <div className="flex shrink-0 flex-wrap items-center gap-2">
            <Select value={channel.id} onValueChange={setSelectedId}>
              <SelectTrigger aria-label="Switch channel" className="w-64 max-w-[80vw]">
                <span className="flex min-w-0 items-center gap-2">
                  <span
                    aria-hidden
                    className={`size-2 shrink-0 rounded-full ${channelDot(channel)}`}
                  />
                  <span className="truncate">{repoName}</span>
                  <span className="text-muted-foreground shrink-0 text-xs">
                    {channelStatus(channel)}
                  </span>
                </span>
              </SelectTrigger>
              <SelectContent position="popper">
                {channelList.map((item) => (
                  <SelectItem key={item.id} value={item.id} title={channelLabel(item)}>
                    <span className="flex min-w-0 items-center gap-2">
                      <span
                        aria-hidden
                        className={`size-2 shrink-0 rounded-full ${channelDot(item)}`}
                      />
                      <span className="max-w-56 truncate">{channelLabel(item)}</span>
                      <span className="text-muted-foreground text-xs">{channelStatus(item)}</span>
                    </span>
                  </SelectItem>
                ))}
              </SelectContent>
            </Select>
            {canManage && (
              <Button size="sm" onClick={() => setWizardOpen(true)}>
                + New channel
              </Button>
            )}
          </div>
        )}
      </div>
      {oauthMessage && <p className="mt-2 text-sm">{oauthMessage}</p>}
      {canManage && (
        <FactorySubgroupPicker
          projectId={projectId}
          active={active}
          onCreated={setSelectedId}
          onInstanceSetup={() => setWizardOpen(true)}
        />
      )}
      {notice && !editorOpen && <p className="mt-2 text-sm">{notice}</p>}

      {!channel && !links.isPending ? (
        <div className="border-border mt-4 flex flex-col items-start gap-3 rounded-lg border border-dashed p-6">
          <p className="font-medium">No channel yet</p>
          <p className="text-muted-foreground max-w-md text-sm">
            Connect a GitLab repo with a bot token and signed webhook. Merge requests, issues and
            red pipelines will show up here before anything acts.
          </p>
          {canManage && (
            <Button size="sm" onClick={() => setWizardOpen(true)}>
              + New channel
            </Button>
          )}
        </div>
      ) : (
        <div className="mt-4 flex min-h-0 flex-1 flex-col gap-4 md:flex-row">
          <nav
            aria-label="Channel sections"
            className="flex shrink-0 gap-1 overflow-x-auto md:w-44 md:flex-col md:overflow-visible"
          >
            {SECTIONS.map((label) => (
              <button
                key={label}
                type="button"
                aria-pressed={section === label}
                onClick={() => setSection(label)}
                className={
                  section === label
                    ? "bg-muted shrink-0 rounded-md px-3 py-1.5 text-left text-sm font-medium whitespace-nowrap"
                    : "text-muted-foreground hover:text-foreground shrink-0 rounded-md px-3 py-1.5 text-left text-sm whitespace-nowrap transition-colors"
                }
              >
                {label}
              </button>
            ))}
          </nav>

          <div className="min-w-0 flex-1">
            {section === "Stream" && (
              <>
                <div
                  role="group"
                  aria-label="Filter events"
                  className="-mx-1 mb-2 flex gap-1.5 overflow-x-auto px-1 pb-1"
                >
                  {FILTERS.map((value) => (
                    <button
                      key={value}
                      type="button"
                      aria-pressed={filter === value}
                      onClick={() => setFilter(value)}
                      className={
                        filter === value
                          ? "bg-foreground text-background shrink-0 rounded-full px-3 py-1 text-xs font-medium whitespace-nowrap"
                          : "border-border text-muted-foreground hover:text-foreground hover:border-foreground/30 shrink-0 rounded-full border px-3 py-1 text-xs whitespace-nowrap transition-colors"
                      }
                    >
                      {value}
                    </button>
                  ))}
                </div>
                {events.isPending ? (
                  <Spinner />
                ) : events.isError ? (
                  <p className="text-sm">{writeErrorMessage(events.error)}</p>
                ) : (
                  <>
                    <p className="text-muted-foreground mb-1 text-sm">
                      Dropped noise: {events.data.dropped_count}
                    </p>
                    <div className="overflow-x-auto">
                      <table className="w-full min-w-[42rem] text-left text-sm">
                        <thead>
                          <tr className="text-muted-foreground">
                            <th className="py-1 pr-2 font-medium">Time</th>
                            <th className="py-1 pr-2 font-medium">Event</th>
                            <th className="py-1 pr-2 font-medium">What</th>
                            <th className="py-1 pr-2 font-medium">Decision</th>
                            <th className="py-1 pr-2 font-medium">Why</th>
                            <th className="py-1 font-medium">Rule</th>
                          </tr>
                        </thead>
                        <tbody>
                          {visibleEvents.map((item) => (
                            <tr key={item.external_id} className="border-t align-top">
                              <td className="py-1.5 pr-2 whitespace-nowrap">
                                {relativeTime(item.created_at * 1000)}
                              </td>
                              <td className="py-1.5 pr-2 whitespace-nowrap">
                                <span className="bg-muted text-muted-foreground mr-1.5 rounded px-1.5 py-0.5 text-xs">
                                  {item.source === "gitlab" ? "GitLab" : item.source}
                                </span>
                                {EVENT_LABEL[item.type] ?? item.type.replaceAll("_", " ")}
                              </td>
                              <td className="max-w-64 py-1.5 pr-2">
                                {item.event?.url ? (
                                  <a
                                    className="font-medium underline-offset-2 hover:underline"
                                    href={item.event.url}
                                    target="_blank"
                                    rel="noreferrer"
                                  >
                                    {entityLabel(item)}
                                  </a>
                                ) : (
                                  <span className="font-medium">{entityLabel(item)}</span>
                                )}
                                {item.event?.title && (
                                  <span className="text-muted-foreground block truncate">
                                    {item.event.title}
                                  </span>
                                )}
                                {item.event?.failed_jobs?.length ? (
                                  <span className="text-muted-foreground block truncate">
                                    Failed: {item.event.failed_jobs.join(", ")}
                                  </span>
                                ) : null}
                              </td>
                              <td className="py-1.5 pr-2 whitespace-nowrap">
                                <span
                                  className={`inline-flex rounded-full px-2 py-0.5 text-xs font-medium ${DECISION_TONE[item.decision] ?? "bg-muted text-muted-foreground"}`}
                                >
                                  {decisionLabel(item)}
                                </span>
                                {item.batch_id ? (
                                  <span className="text-muted-foreground">
                                    {" "}
                                    · batch {item.batch_id.slice(0, 8)}
                                  </span>
                                ) : null}
                              </td>
                              <td className="py-1.5 pr-2">
                                {REASON_LABEL[item.reason] ?? item.reason.replaceAll("_", " ")}
                                {item.attempts ? ` · attempt ${item.attempts}` : ""}
                                {item.escalation
                                  ? ` · cap ${item.escalation.cap}, ${item.escalation.attempts.length} attempts`
                                  : ""}
                                {item.next_retry_at
                                  ? ` · next retry ${relativeTime(item.next_retry_at * 1000)}`
                                  : ""}
                                {item.duplicate_count ? ` · dup ×${item.duplicate_count}` : ""}
                              </td>
                              <td className="py-1.5">{item.rule ?? "—"}</td>
                            </tr>
                          ))}
                          {visibleEvents.length === 0 && (
                            <tr>
                              <td colSpan={6} className="text-muted-foreground py-4">
                                No events here yet. GitLab deliveries will appear with the decision
                                the intake rules made.
                              </td>
                            </tr>
                          )}
                        </tbody>
                      </table>
                    </div>
                  </>
                )}
              </>
            )}

            {section === "Intake rules" && (
              <div className="flex flex-col gap-3">
                <div className="flex flex-wrap items-center gap-2">
                  <p className="text-muted-foreground flex-1 text-sm">
                    Rules are shared across this project&apos;s GitLab channels. Observe records
                    only; live pipes the envelope (with external_ref) to Lead, who decides whether
                    to create a ticket.
                    {intake.data ? ` Intake v${intake.data.version}.` : ""}
                  </p>
                  <Button size="sm" variant="outline" onClick={() => setEditorOpen(true)}>
                    Edit intake
                  </Button>
                </div>
                {intake.isError ? (
                  <p className="text-sm">
                    {writeErrorMessage(intake.error)} Open Edit intake and save valid YAML to
                    repair.
                  </p>
                ) : (
                  <pre className="border-border bg-muted/40 overflow-x-auto rounded-lg border p-3 font-mono text-xs">
                    {intake.data?.yaml ?? "Loading…"}
                  </pre>
                )}
              </div>
            )}

            {section === "Health" && channel && (
              <div className="border-border flex flex-col gap-2 rounded-lg border p-3">
                <div className="flex flex-wrap items-center gap-x-2 gap-y-1">
                  <span className="font-medium">{repoName}</span>
                  <span className="bg-muted text-muted-foreground rounded-full px-2 py-0.5 text-xs">
                    {channel.state}
                  </span>
                  <span className="flex-1" />
                  {canManage && (
                    <>
                      <Button
                        size="sm"
                        variant="ghost"
                        loading={checkHealth.isPending}
                        onClick={() => checkHealth.mutate(channel.id)}
                        aria-label={`Check channel health for ${repoName}`}
                      >
                        Check
                      </Button>
                      <Button
                        size="sm"
                        variant="ghost"
                        loading={repairChannel.isPending}
                        onClick={() => repairChannel.mutate(channel.id)}
                        aria-label={`Repair channel for ${repoName}`}
                      >
                        Repair
                      </Button>
                    </>
                  )}
                </div>
                <p className="text-muted-foreground text-sm">
                  bot{" "}
                  {channel.service_account?.configured
                    ? botNeedsRepair
                      ? "needs repair"
                      : `configured (${channel.service_account.bot_username ?? "bot"})`
                    : "not configured"}{" "}
                  · webhook signed · last delivery{" "}
                  {channel.last_delivery_at
                    ? relativeTime(channel.last_delivery_at * 1000)
                    : "never"}
                </p>
                {health[channel.id] ? (
                  <ul aria-label="Channel health" className="text-sm">
                    {health[channel.id].checks.map((item) => (
                      <li key={item.name}>
                        {item.ok === true ? "✓" : item.ok === false ? "✗" : "?"} {item.name}:{" "}
                        {item.detail}
                      </li>
                    ))}
                    {(health[channel.id].steps ?? []).map((step) => (
                      <li key={`step-${step.name}`}>
                        {step.ok === true ? "✓" : step.ok === false ? "✗" : "?"} repair {step.name}:{" "}
                        {step.detail}
                      </li>
                    ))}
                  </ul>
                ) : (
                  <p className="text-muted-foreground text-sm">
                    Run Check to verify the bot token, webhook and merge-gate prerequisite.
                  </p>
                )}
              </div>
            )}

            {section === "Setup" && channel && (
              <div className="flex flex-col gap-4 text-sm">
                <dl className="grid gap-1">
                  <div>
                    <dt className="text-muted-foreground inline">Repo: </dt>
                    <dd className="inline font-medium">{repoName}</dd>
                  </div>
                  <div>
                    <dt className="text-muted-foreground inline">Instance: </dt>
                    <dd className="inline">{channel.instance_url}</dd>
                  </div>
                  <div>
                    <dt className="text-muted-foreground inline">Bot: </dt>
                    <dd className="inline">
                      {channel.service_account?.configured
                        ? (channel.service_account.bot_username ?? "configured")
                        : "not configured"}
                    </dd>
                  </div>
                </dl>
                <p>
                  <a className="underline" href="?connections=gitlab">
                    Manage in Connections
                  </a>{" "}
                  — tokens, webhook and unlink live there. Multiple GitLab channels are allowed; use
                  the switcher above to pick one.
                </p>
                <div>
                  <h3 className="font-medium">Event mapping (GitLab preset)</h3>
                  <p className="text-muted-foreground mt-0.5">
                    GitLab webhooks are translated into the generic envelope intake rules use. This
                    preset is locked.
                  </p>
                  <table className="mt-2 w-full text-left">
                    <tbody>
                      {MAPPER_PRESET.map(([from, to]) => (
                        <tr key={from} className="border-t">
                          <td className="py-1.5 pr-3">{from}</td>
                          <td className="text-muted-foreground py-1.5 font-mono text-xs">{to}</td>
                        </tr>
                      ))}
                    </tbody>
                  </table>
                  <Button size="sm" variant="outline" disabled className="mt-3">
                    Edit custom mapper
                  </Button>
                  <p className="text-muted-foreground mt-1 text-xs">
                    Custom mappers are not editable yet: a mapper runs on untrusted payloads, so it
                    needs validation and a sandboxed test mode before it can go live. The GitLab
                    preset above covers merge requests, issues, pipelines and comments.
                  </p>
                </div>
              </div>
            )}
          </div>
        </div>
      )}

      <FactoryNewChannelWizard
        projectId={projectId}
        open={wizardOpen}
        onOpenChange={setWizardOpen}
        onCreated={setSelectedId}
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
              rule and entity. Live rules pipe to Lead only — do: ticket is not supported.
            </DialogDescription>
          </DialogHeader>
          <Textarea
            aria-label="Intake YAML"
            className="min-h-72 font-mono text-xs"
            value={yaml}
            onChange={(event) => setYaml(event.target.value)}
          />
          <p className="text-muted-foreground text-xs">
            Webhook triggers: merge request, issue, note, pipeline · secret in Connections.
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
