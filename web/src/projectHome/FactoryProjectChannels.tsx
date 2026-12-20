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
  approveChannelOutbox,
  checkGitLabChannelHealth,
  factoryKeys,
  getChannelIntake,
  listChannelEvents,
  listGitLabLinks,
  listChannelOutbox,
  rejectChannelOutbox,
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
  const [draftBodies, setDraftBodies] = useState<Record<string, string>>({});
  const [wizardOpen, setWizardOpen] = useState(false);
  const [selectedChannel, setSelectedChannel] = useState<string | null>(() =>
    new URLSearchParams(window.location.search).get("channel"),
  );
  const [health, setHealth] = useState<Record<string, GitLabChannelHealth>>({});

  const events = useQuery({
    queryKey: [...factoryKeys.channels(projectId), decision],
    queryFn: () => listChannelEvents(projectId, decision === "all" ? null : decision),
    enabled: active,
  });
  const outbox = useQuery({
    queryKey: [...factoryKeys.channels(projectId), "outbox"],
    queryFn: () => listChannelOutbox(projectId),
    enabled: active,
    retry: false,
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
  const approveDraft = useMutation({
    mutationFn: (row: { id: string; body: string }) =>
      approveChannelOutbox(projectId, row.id, draftBodies[row.id] ?? row.body),
    onSuccess: (row) => {
      setNotice(
        row.state === "sent"
          ? `Reply sent to ${row.kind} ${row.entity_number}.`
          : `Reply ${row.state.replaceAll("_", " ")}${row.last_error ? `: ${row.last_error}` : ""}.`,
      );
      invalidate();
    },
    onError: (error) => setNotice(writeErrorMessage(error)),
  });
  const rejectDraft = useMutation({
    mutationFn: (rowId: string) => rejectChannelOutbox(projectId, rowId),
    onSuccess: () => {
      setNotice("Reply draft rejected.");
      invalidate();
    },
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
  const visibleDrafts = (outbox.data?.items ?? []).filter(
    (row) => row.state === "pending_draft" && (!selected || row.binding_id === selected.id),
  );
  const oauthMessage = new URLSearchParams(window.location.search).get("gitlab_oauth_message");

  return (
    <div className="flex min-h-0 flex-1 flex-col gap-3 overflow-auto p-4">
      <div className="flex flex-wrap items-center gap-2">
        <h2 className="text-base font-semibold">Channels</h2>
        <span className="text-muted-foreground text-sm">
          Saved intake is authoritative: observe is a true shadow (no legacy tickets), live rules
          act once. Unsaved projects keep legacy forwarding.
        </span>
        <span className="flex-1" />
        {DECISIONS.map((value) => (
          <Button
            key={value}
            size="sm"
            variant={decision === value ? "default" : "outline"}
            onClick={() => setDecision(value)}
          >
            {value === "all" ? "All" : value.replace("_", " ")}
          </Button>
        ))}
        {canManage && (
          <Button size="sm" onClick={() => setWizardOpen(true)}>
            + New channel
          </Button>
        )}
        <Button size="sm" variant="outline" onClick={() => setEditorOpen(true)}>
          Edit intake
        </Button>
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
            <div key={link.id} className="flex flex-col gap-1">
              <p className="text-muted-foreground text-sm">
                {link.project_path ?? `Project ${link.gitlab_project_id}`} · {link.state} · bot{" "}
                {link.service_account?.configured
                  ? link.service_account.token_state === "needs_repair"
                    ? "needs repair"
                    : `configured (${link.service_account.bot_username ?? "bot"})`
                  : "not configured"}{" "}
                · webhook signed · last delivery{" "}
                {link.last_delivery_at ? relativeTime(link.last_delivery_at * 1000) : "never"} ·
                intake v{intake.data?.version ?? 0} · outbound {outbox.data?.mode ?? "draft"} ·{" "}
                <a className="underline" href="?connections=gitlab">
                  Manage in Connections
                </a>
                {canManage && (
                  <>
                    {" "}
                    <Button
                      size="sm"
                      variant="outline"
                      loading={checkHealth.isPending}
                      onClick={() => checkHealth.mutate(link.id)}
                      aria-label={`Check channel health for ${link.project_path ?? link.gitlab_project_id}`}
                    >
                      Check
                    </Button>{" "}
                    <Button
                      size="sm"
                      variant="outline"
                      loading={repairChannel.isPending}
                      onClick={() => repairChannel.mutate(link.id)}
                      aria-label={`Repair channel for ${link.project_path ?? link.gitlab_project_id}`}
                    >
                      Repair
                    </Button>
                  </>
                )}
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
      {outbox.data && (
        <section aria-label="Outbound replies" className="flex flex-col gap-2">
          <h3 className="text-sm font-semibold">Outbound replies · mode {outbox.data.mode}</h3>
          {visibleDrafts.map((row) => (
            <div key={row.id} className="flex flex-col gap-2 rounded-md border px-3 py-2">
              <p className="text-muted-foreground text-xs">
                Draft by {row.actor_role} → {row.kind} {row.entity_number}
                {row.url ? (
                  <>
                    {" · "}
                    <a className="underline" href={row.url} target="_blank" rel="noreferrer">
                      open in GitLab
                    </a>
                  </>
                ) : null}
              </p>
              <Textarea
                aria-label={`Reply draft for ${row.kind} ${row.entity_number}`}
                value={draftBodies[row.id] ?? row.body}
                onChange={(event) =>
                  setDraftBodies((current) => ({ ...current, [row.id]: event.target.value }))
                }
              />
              <div className="flex gap-2">
                <Button
                  size="sm"
                  onClick={() => approveDraft.mutate(row)}
                  disabled={approveDraft.isPending}
                >
                  Approve and send
                </Button>
                <Button
                  size="sm"
                  variant="outline"
                  onClick={() => rejectDraft.mutate(row.id)}
                  disabled={rejectDraft.isPending}
                >
                  Reject
                </Button>
              </div>
            </div>
          ))}
          {visibleDrafts.length === 0 && (
            <p className="text-muted-foreground text-sm">No reply drafts waiting.</p>
          )}
        </section>
      )}
      {events.isPending ? (
        <Spinner />
      ) : events.isError ? (
        <p className="text-sm">{writeErrorMessage(events.error)}</p>
      ) : (
        <>
          <p className="text-muted-foreground text-sm">
            Dropped noise: {events.data.dropped_count}
          </p>
          <table className="w-full text-left text-sm">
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
                  <td className="py-1.5 pr-2">
                    {item.entity_key}
                    {item.outbox?.note_url && item.outbox.state === "sent" ? (
                      <>
                        {" · "}
                        <a
                          className="underline"
                          href={item.outbox.note_url}
                          target="_blank"
                          rel="noreferrer"
                        >
                          GitLab note
                        </a>
                      </>
                    ) : null}
                  </td>
                  <td className="py-1.5 pr-2">
                    {item.decision.replaceAll("_", " ")}
                    {item.action ? ` · ${item.action.replaceAll("_", " ")}` : ""}
                    {item.batch_id ? ` · batch ${item.batch_id.slice(0, 8)}` : ""}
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
          </table>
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
            GitLab webhook: derived from rules (merge request, issue, note, pipeline) · secret in
            Connections.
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
