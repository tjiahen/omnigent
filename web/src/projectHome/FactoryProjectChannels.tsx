// Channels: multiple GitLab repos per Factory project. Top switcher picks
// the channel; left rail shows Stream and Intake rules. Observe records
// only; live rules send the event to Lead.

import { useEffect, useRef, useState } from "react";
import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { MoreHorizontalIcon } from "lucide-react";
import { Button } from "@/components/ui/button";
import {
  Dialog,
  DialogContent,
  DialogDescription,
  DialogFooter,
  DialogHeader,
  DialogTitle,
} from "@/components/ui/dialog";
import {
  DropdownMenu,
  DropdownMenuContent,
  DropdownMenuItem,
  DropdownMenuLabel,
  DropdownMenuTrigger,
} from "@/components/ui/dropdown-menu";
import { Input } from "@/components/ui/input";
import { Select, SelectContent, SelectItem, SelectTrigger } from "@/components/ui/select";
import { Spinner } from "@/components/ui/spinner";
import { Textarea } from "@/components/ui/textarea";
import {
  factoryKeys,
  getChannelIntake,
  listChannelEvents,
  listGitLabLinks,
  putChannelIntake,
  repairGitLabChannel,
  testChannelIntake,
  unlinkGitLabProject,
  writeErrorMessage,
  type ChannelEvent,
  type GitLabLink,
} from "@/lib/factoryApi";
import { relativeTime } from "@/lib/relativeTime";
import { DEFAULT_INTAKE_YAML, FactoryNewChannelWizard } from "./FactoryNewChannelWizard";
import { FactorySubgroupPicker } from "./FactorySubgroupPicker";

const SECTIONS = ["Stream", "Intake rules"] as const;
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

function channelLabel(channel: GitLabLink): string {
  return channel.project_path ?? `Project ${channel.gitlab_project_id}`;
}

function channelStatus(channel: GitLabLink): string {
  if (channel.state === "disabled") return "disabled";
  if (channel.service_account?.token_state === "needs_repair") return "needs repair";
  return channel.state;
}

function channelDot(channel: GitLabLink): string {
  if (channel.state === "disabled") return "bg-muted-foreground/40";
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
  const [editingIntake, setEditingIntake] = useState(false);
  const [yaml, setYaml] = useState("");
  const [notice, setNotice] = useState<string | null>(null);
  const [confirmYaml, setConfirmYaml] = useState<string | null>(null);
  const [wizardOpen, setWizardOpen] = useState(false);
  const [addChannelOpen, setAddChannelOpen] = useState(false);
  const [addStep, setAddStep] = useState<1 | 2>(1);
  const [wizardYaml, setWizardYaml] = useState("");
  const [wizardVerifiedYaml, setWizardVerifiedYaml] = useState<string | null>(null);
  const [wizardNotice, setWizardNotice] = useState<string | null>(null);
  const [wizardConfirmYaml, setWizardConfirmYaml] = useState<string | null>(null);
  const [verifiedYaml, setVerifiedYaml] = useState<string | null>(null);
  const [unlinkOpen, setUnlinkOpen] = useState(false);
  const [unlinkError, setUnlinkError] = useState<string | null>(null);
  const [repairOpen, setRepairOpen] = useState(false);
  const [maintainerToken, setMaintainerToken] = useState("");
  const [repairAsksToken, setRepairAsksToken] = useState(false);
  const [repairError, setRepairError] = useState<string | null>(null);
  const [repairSteps, setRepairSteps] = useState<
    { name: string; ok: boolean | null; detail: string }[] | null
  >(null);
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

  const editorSeeded = useRef(false);
  useEffect(() => {
    if (!editingIntake) {
      editorSeeded.current = false;
      setConfirmYaml(null);
    } else if (!editorSeeded.current && intake.data) {
      editorSeeded.current = true;
      setYaml(intake.data.yaml);
    }
  }, [editingIntake, intake.data]);

  const invalidate = () =>
    void queryClient.invalidateQueries({ queryKey: factoryKeys.channels(projectId) });
  const save = useMutation({
    mutationFn: (vars: { yaml: string; confirm: boolean }) =>
      putChannelIntake(projectId, vars.yaml, vars.confirm),
    onSuccess: (saved) => {
      setNotice(`Saved intake v${saved.version}. Live rules act on the next delivery.`);
      setConfirmYaml(null);
      setEditingIntake(false);
      invalidate();
    },
    onError: (error, vars) => {
      const message = writeErrorMessage(error);
      setNotice(message);
      setConfirmYaml(message.includes("Small batches") ? vars.yaml : null);
    },
  });
  const verifyResult = (result: {
    tested: number;
    would_route: number;
    dropped: number;
    coalesced: number;
    changed: number;
  }) =>
    `Verified vs last ${result.tested}: would route ${result.would_route}, ` +
    `dropped ${result.dropped}, coalesced ${result.coalesced}, changed ${result.changed}.`;
  const test = useMutation({
    mutationFn: (candidate: string) => testChannelIntake(projectId, candidate),
    onSuccess: (result, candidate) => {
      setVerifiedYaml(candidate);
      setNotice(verifyResult(result));
    },
    onError: (error) => {
      setVerifiedYaml(null);
      setNotice(writeErrorMessage(error));
    },
  });
  const wizardVerify = useMutation({
    mutationFn: (candidate: string) => testChannelIntake(projectId, candidate),
    onSuccess: (result, candidate) => {
      setWizardVerifiedYaml(candidate);
      setWizardNotice(verifyResult(result));
    },
    onError: (error) => {
      setWizardVerifiedYaml(null);
      setWizardNotice(writeErrorMessage(error));
    },
  });
  const wizardSave = useMutation({
    mutationFn: (vars: { yaml: string; confirm: boolean }) =>
      putChannelIntake(projectId, vars.yaml, vars.confirm),
    onSuccess: (saved) => {
      setAddChannelOpen(false);
      setSection("Stream");
      setNotice(`Saved intake v${saved.version}. Live rules act on the next delivery.`);
      setWizardConfirmYaml(null);
      invalidate();
      void queryClient.invalidateQueries({ queryKey: factoryKeys.gitlabLinks(projectId) });
    },
    onError: (error, vars) => {
      const message = writeErrorMessage(error);
      setWizardNotice(message);
      setWizardConfirmYaml(message.includes("Small batches") ? vars.yaml : null);
    },
  });
  const repair = useMutation({
    mutationFn: (vars: { linkId: string; maintainerToken?: string }) =>
      repairGitLabChannel(projectId, vars.linkId, vars.maintainerToken),
    onSuccess: (result) => {
      const steps = result.steps ?? result.checks;
      setRepairSteps(steps);
      setRepairError(null);
      setMaintainerToken("");
      const asksToken = (result.steps ?? []).some((step) =>
        ["paste_maintainer_token", "paste_token"].includes(step.action),
      );
      setRepairAsksToken(asksToken);
      setNotice(
        result.ok
          ? "Repair complete: bot and webhook are healthy."
          : asksToken
            ? "Repair needs a maintainer token to recreate the bot + webhook."
            : "Repair finished with issues — see the steps below.",
      );
      void queryClient.invalidateQueries({ queryKey: factoryKeys.gitlabLinks(projectId) });
      if (result.ok) setRepairOpen(false);
    },
    onError: (error) => {
      setRepairError(writeErrorMessage(error));
      setMaintainerToken("");
    },
  });
  const unlink = useMutation({
    mutationFn: (linkId: string) => unlinkGitLabProject(projectId, linkId),
    onSuccess: (result, linkId) => {
      setUnlinkOpen(false);
      setUnlinkError(null);
      setRepairSteps(null);
      setNotice(
        result.webhook_removed === false
          ? "Channel unlinked and disabled, but GitLab would not remove the webhook — " +
              "remove it in GitLab repo Settings → Webhooks. Stream and audit history are kept."
          : result.webhook_removed
            ? "Channel unlinked: webhook removed and channel disabled. " +
              "Stream and audit history are kept."
            : "Channel unlinked and disabled. Stream and audit history are kept.",
      );
      const next = channelList.find((item) => item.id !== linkId);
      setSelectedId(next?.id ?? null);
      void queryClient.invalidateQueries({ queryKey: factoryKeys.gitlabLinks(projectId) });
      invalidate();
    },
    onError: (error) => setUnlinkError(writeErrorMessage(error)),
  });
  const openAddRepo = () => {
    setAddStep(1);
    setWizardYaml(intake.data && intake.data.version > 0 ? intake.data.yaml : DEFAULT_INTAKE_YAML);
    setWizardVerifiedYaml(null);
    setWizardNotice(null);
    setWizardConfirmYaml(null);
    setAddChannelOpen(true);
  };
  const repoName = channel ? channelLabel(channel) : null;
  const visibleEvents = (events.data?.items ?? []).filter((item) => inFilter(item, filter));
  const oauthMessage = new URLSearchParams(window.location.search).get("gitlab_oauth_message");
  const botNeedsRepair = channel?.service_account?.token_state === "needs_repair";
  const isSubgroupChannel = channel?.ingress === "subgroup";
  const repairTokenRequired = botNeedsRepair || repairAsksToken;
  const repairStepList = repairSteps && (
    <ul className="flex flex-col gap-1 text-sm">
      {repairSteps.map((step) => (
        <li key={step.name}>
          <span aria-hidden>{step.ok === true ? "✓" : step.ok === false ? "✗" : "?"}</span>{" "}
          {step.detail}
        </li>
      ))}
    </ul>
  );

  return (
    <div className="flex min-h-0 flex-1 flex-col overflow-auto p-4">
      <div className="flex flex-wrap items-start gap-3">
        <div className="min-w-0 flex-1">
          <h2 className="flex items-center gap-2 text-base font-semibold">
            {channel && (
              <span aria-hidden className={`size-2 shrink-0 rounded-full ${channelDot(channel)}`} />
            )}
            {repoName ?? "Channels"}
            {channel && (
              <span className="bg-muted text-muted-foreground rounded-full px-2 py-0.5 text-xs font-normal">
                GitLab
              </span>
            )}
            {channel?.state === "disabled" && (
              <span className="bg-muted text-muted-foreground rounded-full px-2 py-0.5 text-xs font-normal">
                disabled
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
              <Button size="sm" onClick={openAddRepo}>
                Add repo
              </Button>
            )}
            {canManage && (
              <DropdownMenu>
                <DropdownMenuTrigger asChild>
                  <Button type="button" variant="ghost" size="icon-sm" aria-label="Channel actions">
                    <MoreHorizontalIcon className="size-4" />
                  </Button>
                </DropdownMenuTrigger>
                <DropdownMenuContent align="end">
                  <DropdownMenuItem
                    disabled={isSubgroupChannel || repair.isPending}
                    onSelect={() => {
                      setRepairError(null);
                      setRepairSteps(null);
                      setRepairAsksToken(false);
                      setRepairOpen(true);
                    }}
                  >
                    Repair
                  </DropdownMenuItem>
                  {isSubgroupChannel && (
                    <DropdownMenuLabel className="text-muted-foreground max-w-64 text-xs font-normal whitespace-normal">
                      Subgroup repair is admin-only — ask an admin
                    </DropdownMenuLabel>
                  )}
                  <DropdownMenuItem
                    variant="destructive"
                    disabled={unlink.isPending}
                    onSelect={() => {
                      setUnlinkError(null);
                      setUnlinkOpen(true);
                    }}
                  >
                    Unlink
                  </DropdownMenuItem>
                </DropdownMenuContent>
              </DropdownMenu>
            )}
          </div>
        )}
      </div>
      {oauthMessage && <p className="mt-2 text-sm">{oauthMessage}</p>}
      {notice && !editingIntake && (
        <div className="mt-2 flex flex-col gap-1">
          <p role="status" className="text-sm">
            {notice}
          </p>
          {!repairOpen && repairStepList}
        </div>
      )}

      {!channel && !links.isPending ? (
        <div className="border-border mt-4 flex flex-col items-start gap-3 rounded-lg border border-dashed p-6">
          <p className="font-medium">No channel yet</p>
          <p className="text-muted-foreground max-w-md text-sm">
            Connect a GitLab repo with a bot token and signed webhook. Merge requests, issues and
            red pipelines will show up here before anything acts.
          </p>
          {canManage && (
            <Button size="sm" onClick={openAddRepo}>
              Add repo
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
                <p className="text-muted-foreground text-sm">
                  Rules are shared across this project&apos;s GitLab channels. Observe records only;
                  live pipes the envelope (with external_ref) to Lead, who decides whether to create
                  a ticket.
                  {intake.data ? ` Intake v${intake.data.version}.` : ""}
                </p>
                {editingIntake ? (
                  <>
                    <p className="text-muted-foreground text-sm">
                      Common case is two lines (pipeline_failed: do: …); name, mode, when and batch
                      are optional knobs. Event context is attached automatically, no templating in
                      do:. Saved in project settings
                      {intake.data ? ` · v${intake.data.version}` : ""}. mode: live acts on the next
                      delivery; add batch: 5m or batch: {"{ window: 5m, max: 20 }"} to digest events
                      per rule and entity. Live rules pipe to Lead only — do: ticket is not
                      supported.
                    </p>
                    <Textarea
                      aria-label="Intake YAML"
                      className="min-h-72 font-mono text-xs"
                      value={yaml}
                      onChange={(event) => {
                        setYaml(event.target.value);
                        setConfirmYaml(null);
                      }}
                    />
                    <p className="text-muted-foreground text-xs">
                      Webhook triggers: merge request, issue, note, pipeline · secret in
                      Connections.
                    </p>
                    {verifiedYaml !== yaml && (
                      <p className="text-muted-foreground text-xs">Verify before saving.</p>
                    )}
                    {notice && <p className="text-sm">{notice}</p>}
                    <div className="flex flex-wrap gap-2">
                      <Button
                        size="sm"
                        variant="outline"
                        onClick={() => test.mutate(yaml)}
                        disabled={test.isPending}
                      >
                        Verify
                      </Button>
                      <Button size="sm" variant="outline" onClick={() => setEditingIntake(false)}>
                        Cancel
                      </Button>
                      {confirmYaml === yaml ? (
                        <Button
                          size="sm"
                          onClick={() => save.mutate({ yaml, confirm: true })}
                          disabled={save.isPending || verifiedYaml !== yaml}
                        >
                          Confirm: flip live anyway
                        </Button>
                      ) : (
                        <Button
                          size="sm"
                          onClick={() => save.mutate({ yaml, confirm: false })}
                          disabled={save.isPending || verifiedYaml !== yaml}
                        >
                          Save
                        </Button>
                      )}
                    </div>
                  </>
                ) : (
                  <>
                    {intake.isError ? (
                      <p className="text-sm">
                        {writeErrorMessage(intake.error)} Edit below and save valid YAML to repair.
                      </p>
                    ) : (
                      <pre className="border-border bg-muted/40 overflow-x-auto rounded-lg border p-3 font-mono text-xs">
                        {intake.data?.yaml ?? "Loading…"}
                      </pre>
                    )}
                    <div>
                      <Button
                        size="sm"
                        variant="outline"
                        disabled={!canManage}
                        onClick={() => setEditingIntake(true)}
                      >
                        Edit intake
                      </Button>
                    </div>
                  </>
                )}
              </div>
            )}
          </div>
        </div>
      )}

      <Dialog
        open={repairOpen}
        onOpenChange={(open) => {
          setRepairOpen(open);
          if (!open) setMaintainerToken("");
        }}
      >
        <DialogContent className="max-w-md">
          <DialogHeader>
            <DialogTitle>Repair {repoName ?? "channel"}</DialogTitle>
            <DialogDescription>
              Fixes the bot and webhook. The bot stays a Developer on the repo — a maintainer token
              is only used once to recreate the bot + webhook, and is not stored.
            </DialogDescription>
          </DialogHeader>
          <div className="flex flex-col gap-2 text-sm">
            <label htmlFor="repair-maintainer-token" className="font-medium">
              Maintainer token (once, not stored)
              {repairTokenRequired ? " — required" : " — optional"}
            </label>
            <Input
              id="repair-maintainer-token"
              type="password"
              value={maintainerToken}
              onChange={(event) => setMaintainerToken(event.target.value)}
              placeholder="glpat-…"
              autoComplete="off"
              aria-label="Maintainer token (once, not stored)"
            />
            <p className="text-muted-foreground">
              {repairTokenRequired
                ? "The bot needs repair, so paste a maintainer token to recreate the bot + webhook. The bot itself stays a Developer."
                : "Leave blank to repair directly with the current bot. Paste one only if the bot itself needs recreating."}
            </p>
            {repairError && (
              <p role="alert" className="text-destructive">
                {repairError}
              </p>
            )}
            {repairStepList}
          </div>
          <DialogFooter>
            <Button size="sm" variant="outline" onClick={() => setRepairOpen(false)}>
              Cancel
            </Button>
            <Button
              size="sm"
              disabled={
                !channel || repair.isPending || (repairTokenRequired && !maintainerToken.trim())
              }
              onClick={() =>
                channel &&
                repair.mutate({
                  linkId: channel.id,
                  maintainerToken: maintainerToken.trim() || undefined,
                })
              }
            >
              Repair bot + webhook
            </Button>
          </DialogFooter>
        </DialogContent>
      </Dialog>

      <Dialog open={unlinkOpen} onOpenChange={setUnlinkOpen}>
        <DialogContent className="max-w-md">
          <DialogHeader>
            <DialogTitle>Unlink {repoName ?? "channel"}?</DialogTitle>
            <DialogDescription>
              The GitLab webhook will be removed and this channel disabled, so no new events arrive.
              Its stream and audit history are kept.
            </DialogDescription>
          </DialogHeader>
          {unlinkError && (
            <p role="alert" className="text-destructive text-sm">
              {unlinkError}
            </p>
          )}
          <DialogFooter>
            <Button size="sm" variant="outline" onClick={() => setUnlinkOpen(false)}>
              Cancel
            </Button>
            <Button
              size="sm"
              variant="destructive"
              disabled={!channel || unlink.isPending}
              onClick={() => channel && unlink.mutate(channel.id)}
            >
              Unlink channel
            </Button>
          </DialogFooter>
        </DialogContent>
      </Dialog>

      <Dialog open={addChannelOpen} onOpenChange={setAddChannelOpen}>
        <DialogContent className="max-h-[85vh] max-w-2xl overflow-y-auto">
          <DialogHeader>
            <DialogTitle>Add repo</DialogTitle>
            <DialogDescription>
              <span className={addStep === 1 ? "text-foreground font-medium" : ""}>1 Repo</span>
              {" → "}
              <span className={addStep === 2 ? "text-foreground font-medium" : ""}>2 Intake</span>
            </DialogDescription>
          </DialogHeader>
          {canManage && addStep === 1 && (
            <FactorySubgroupPicker
              projectId={projectId}
              active={active && addChannelOpen}
              onContinue={(linkId) => {
                setSelectedId(linkId);
                setWizardYaml(
                  intake.data && intake.data.version > 0 ? intake.data.yaml : DEFAULT_INTAKE_YAML,
                );
                setWizardVerifiedYaml(null);
                setWizardNotice(null);
                setWizardConfirmYaml(null);
                setAddStep(2);
              }}
              onSingleRepo={() => {
                setAddChannelOpen(false);
                setWizardOpen(true);
              }}
            />
          )}
          {canManage && addStep === 2 && (
            <div className="flex flex-col gap-3 text-sm">
              <p className="text-muted-foreground">
                Observe = watch only, Lead not woken. Change mode to live when ready.
              </p>
              <Textarea
                aria-label="Intake YAML"
                className="min-h-64 font-mono text-xs"
                value={wizardYaml}
                onChange={(event) => {
                  setWizardYaml(event.target.value);
                  setWizardConfirmYaml(null);
                }}
              />
              {wizardVerifiedYaml !== wizardYaml && (
                <p className="text-muted-foreground text-xs">Verify before saving.</p>
              )}
              {wizardNotice && <p role="status">{wizardNotice}</p>}
              <div className="flex flex-wrap gap-2">
                <Button size="sm" variant="outline" onClick={() => setAddStep(1)}>
                  Back
                </Button>
                <Button
                  size="sm"
                  variant="outline"
                  onClick={() => wizardVerify.mutate(wizardYaml)}
                  disabled={wizardVerify.isPending}
                >
                  Verify
                </Button>
                {wizardConfirmYaml === wizardYaml ? (
                  <Button
                    size="sm"
                    onClick={() => wizardSave.mutate({ yaml: wizardYaml, confirm: true })}
                    disabled={wizardSave.isPending || wizardVerifiedYaml !== wizardYaml}
                  >
                    Confirm: flip live anyway
                  </Button>
                ) : (
                  <Button
                    size="sm"
                    onClick={() => wizardSave.mutate({ yaml: wizardYaml, confirm: false })}
                    disabled={wizardSave.isPending || wizardVerifiedYaml !== wizardYaml}
                  >
                    Save
                  </Button>
                )}
              </div>
            </div>
          )}
        </DialogContent>
      </Dialog>

      <FactoryNewChannelWizard
        projectId={projectId}
        open={wizardOpen}
        onOpenChange={setWizardOpen}
        onCreated={setSelectedId}
        onFinished={(linkId) => {
          setSelectedId(linkId);
          setWizardYaml(
            intake.data && intake.data.version > 0 ? intake.data.yaml : DEFAULT_INTAKE_YAML,
          );
          setWizardVerifiedYaml(null);
          setWizardNotice(null);
          setWizardConfirmYaml(null);
          setAddStep(2);
          setAddChannelOpen(true);
        }}
      />
    </div>
  );
}
