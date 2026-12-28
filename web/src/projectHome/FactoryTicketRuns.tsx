// Compact Result & Runs summary for task-centric tickets.
// Renders strictly from explicit TaskAttemptSummary fields (no positional zipping
// or English string sniffing) and composes with FactoryTicketFinalResult on end stages.

import { type ReactNode } from "react";
import { skipToken, useQuery } from "@tanstack/react-query";
import { ExternalLinkIcon, GitCommitHorizontalIcon } from "lucide-react";
import { Badge } from "@/components/ui/badge";
import { authenticatedFetch } from "@/lib/identity";
import { isLastingRefusal } from "@/lib/queryRetry";
import { apiErrorFromResponse } from "@/lib/sessionsApi";
import { Link } from "@/lib/routing";
import { getSessionSharePath } from "@/lib/shareLink";
import { factoryKeys, type FactorySettings, type FactoryStage } from "@/lib/factoryApi";
import { cn } from "@/lib/utils";

export type TaskAttemptStatus =
  | "queued"
  | "running"
  | "waiting"
  | "wake_pending"
  | "delivered"
  | "completed"
  | "failed"
  | "cancelled";

export interface TaskAttemptEvidence {
  commit_sha?: string | null;
  mr_url?: string | null;
  test_summary?: string | null;
  [key: string]: unknown;
}

export interface TaskAttemptSummary {
  id: string;
  ticket_id: string;
  attempt_number: number;
  stage_id: string;
  parent_attempt_id: string | null;
  depth: 0 | 1;
  status: TaskAttemptStatus;
  access: "read" | "write";
  result: string | null;
  evidence: TaskAttemptEvidence;
  worker_session_id: string | null;
  created_at: number;
  updated_at: number;
}

export interface TicketTaskAttemptsResponse {
  ticket_id: string;
  attempts: TaskAttemptSummary[];
}

export interface ProjectTaskAttemptsResponse {
  by_ticket: Record<string, TaskAttemptSummary>;
  attempts: TaskAttemptSummary[];
}

type SettingsWithTaskAttempts = FactorySettings & { task_attempts_enabled?: boolean };

export const taskAttemptKeys = {
  project: (projectId: string) => ["factory", projectId, "attempts"] as const,
  ticket: (projectId: string, ticketId: string) =>
    [...factoryKeys.ticket(projectId, ticketId), "attempts"] as const,
};

export function useTaskAttemptsFeatureEnabled(projectId: string): boolean {
  const { data } = useQuery<SettingsWithTaskAttempts>({
    queryKey: factoryKeys.settings(projectId),
    queryFn: skipToken,
  });
  return data?.task_attempts_enabled === true;
}

async function fetchJsonOrEmpty<T>(url: string, empty: T, signal?: AbortSignal): Promise<T> {
  const response = await authenticatedFetch(url, { signal });
  if (response.ok) return (await response.json()) as T;
  const error = await apiErrorFromResponse(response);
  if (isLastingRefusal(error)) return empty;
  throw error;
}

export function listProjectTaskAttempts(
  projectId: string,
  signal?: AbortSignal,
): Promise<ProjectTaskAttemptsResponse> {
  return fetchJsonOrEmpty<ProjectTaskAttemptsResponse>(
    `/v1/projects/${encodeURIComponent(projectId)}/factory/attempts`,
    { by_ticket: {}, attempts: [] },
    signal,
  );
}

export function listTicketTaskAttempts(
  projectId: string,
  ticketId: string,
  signal?: AbortSignal,
): Promise<TicketTaskAttemptsResponse> {
  return fetchJsonOrEmpty<TicketTaskAttemptsResponse>(
    `/v1/projects/${encodeURIComponent(projectId)}/tickets/${encodeURIComponent(ticketId)}/attempts`,
    { ticket_id: ticketId, attempts: [] },
    signal,
  );
}

const EMPTY_ATTEMPTS: readonly TaskAttemptSummary[] = [];

export function useTicketTaskAttempts(
  projectId: string,
  ticketId: string,
  active: boolean,
  enabledOverride?: boolean,
): { attempts: readonly TaskAttemptSummary[]; isPending: boolean } {
  const featureEnabled = useTaskAttemptsFeatureEnabled(projectId);
  const enabled = active && (enabledOverride ?? featureEnabled);
  const query = useQuery({
    queryKey: taskAttemptKeys.ticket(projectId, ticketId),
    queryFn: ({ signal }) => listTicketTaskAttempts(projectId, ticketId, signal),
    enabled,
    staleTime: 10_000,
  });
  return {
    attempts: enabled ? (query.data?.attempts ?? EMPTY_ATTEMPTS) : EMPTY_ATTEMPTS,
    isPending: enabled && query.isPending,
  };
}

const STATUS_META: Record<
  TaskAttemptStatus,
  { label: string; badgeVariant: "default" | "secondary" | "destructive" | "outline" }
> = {
  queued: { label: "Queued", badgeVariant: "secondary" },
  running: { label: "Working", badgeVariant: "default" },
  waiting: { label: "Waiting", badgeVariant: "outline" },
  wake_pending: { label: "Review ready", badgeVariant: "secondary" },
  delivered: { label: "Review ready", badgeVariant: "secondary" },
  completed: { label: "Completed", badgeVariant: "secondary" },
  failed: { label: "Failed", badgeVariant: "destructive" },
  cancelled: { label: "Cancelled", badgeVariant: "outline" },
};

/** One quiet board-card status line derived strictly from explicit attempt fields. */
export function formatAttemptCardStatus(attempt: TaskAttemptSummary): string | null {
  const readSuffix = attempt.access === "read" ? " · read-only" : "";
  switch (attempt.status) {
    case "running":
      return `working · attempt ${attempt.attempt_number}${readSuffix}`;
    case "queued":
      return `queued · attempt ${attempt.attempt_number}${readSuffix}`;
    case "waiting":
      return `waiting · attempt ${attempt.attempt_number}${readSuffix}`;
    case "wake_pending":
    case "delivered":
      return `review ready · attempt ${attempt.attempt_number}${readSuffix}`;
    case "failed":
      return `failed · attempt ${attempt.attempt_number}`;
    case "completed":
    case "cancelled":
      return null;
  }
}

function safeHttpUrl(value: unknown): string | null {
  if (typeof value !== "string" || !value.trim()) return null;
  try {
    const parsed = new URL(value);
    return parsed.protocol === "https:" || parsed.protocol === "http:" ? parsed.toString() : null;
  } catch {
    return null;
  }
}

function selectPrimaryAttempt(attempts: readonly TaskAttemptSummary[]): TaskAttemptSummary | null {
  if (attempts.length === 0) return null;
  const primary = attempts.filter((attempt) => attempt.depth === 0);
  const pool = primary.length > 0 ? primary : attempts;
  return pool.reduce((best, candidate) => {
    if (candidate.attempt_number !== best.attempt_number) {
      return candidate.attempt_number > best.attempt_number ? candidate : best;
    }
    return candidate.updated_at >= best.updated_at ? candidate : best;
  });
}

function stageNameFor(stages: readonly FactoryStage[], stageId: string): string {
  return stages.find((stage) => stage.id === stageId)?.name ?? stageId;
}

function AttemptEvidenceRow({ evidence }: { evidence: TaskAttemptEvidence }) {
  const commitSha =
    typeof evidence.commit_sha === "string" && evidence.commit_sha.trim()
      ? evidence.commit_sha.trim()
      : null;
  const mrUrl = safeHttpUrl(evidence.mr_url);
  const testSummary =
    typeof evidence.test_summary === "string" && evidence.test_summary.trim()
      ? evidence.test_summary.trim()
      : null;
  if (!commitSha && !mrUrl && !testSummary) return null;
  return (
    <div
      data-testid="factory-ticket-run-evidence"
      className="flex flex-wrap items-center gap-2 text-xs text-muted-foreground"
    >
      {commitSha && (
        <span className="inline-flex items-center gap-1 rounded-md border bg-background px-1.5 py-0.5 font-mono text-foreground">
          <GitCommitHorizontalIcon aria-hidden className="size-3.5 text-muted-foreground" />
          <span title={commitSha}>{commitSha.slice(0, 10)}</span>
        </span>
      )}
      {mrUrl && (
        <a
          href={mrUrl}
          target="_blank"
          rel="noreferrer"
          className="inline-flex items-center gap-1 rounded-md border bg-background px-1.5 py-0.5 text-foreground hover:underline"
        >
          MR / PR
          <ExternalLinkIcon aria-hidden className="size-3 text-muted-foreground" />
        </a>
      )}
      {testSummary && <span className="min-w-0 break-words">{testSummary}</span>}
    </div>
  );
}

function AttemptDebugSession({ sessionId }: { sessionId: string | null }) {
  if (!sessionId) return null;
  return (
    <details className="text-xs text-muted-foreground">
      <summary className="cursor-pointer select-none hover:text-foreground">Debug session</summary>
      <div className="mt-1 pl-3">
        <Link
          to={getSessionSharePath(sessionId)}
          className="font-mono text-xs text-foreground underline underline-offset-2"
        >
          {sessionId}
        </Link>
      </div>
    </details>
  );
}

export function FactoryTicketRuns({
  attempts,
  stages,
  finalResult = null,
}: {
  attempts: readonly TaskAttemptSummary[];
  stages: readonly FactoryStage[];
  /** Existing FactoryTicketFinalResult on end stages; composed here to avoid competing boxes. */
  finalResult?: ReactNode;
}) {
  const current = selectPrimaryAttempt(attempts);
  if (current === null) return <>{finalResult}</>;

  const statusMeta = STATUS_META[current.status];
  const stageName = stageNameFor(stages, current.stage_id);
  const otherAttempts = attempts.filter((attempt) => attempt.id !== current.id);

  return (
    <section
      aria-label="Result and runs"
      data-testid="factory-ticket-runs"
      className="space-y-3 rounded-lg border border-border/60 bg-muted/30 px-3 py-2.5"
    >
      <div className="flex flex-wrap items-center justify-between gap-2">
        <h3 className="text-sm font-medium">Result &amp; Runs</h3>
        <div className="flex flex-wrap items-center gap-1.5">
          <Badge variant={statusMeta.badgeVariant}>{statusMeta.label}</Badge>
          <Badge variant="outline" className="tabular-nums">
            Attempt #{current.attempt_number}
          </Badge>
          <Badge variant="outline">{stageName}</Badge>
          {current.access === "read" && <Badge variant="outline">read-only</Badge>}
        </div>
      </div>

      {finalResult !== null ? (
        <div data-testid="factory-ticket-runs-final-result">{finalResult}</div>
      ) : (
        current.result && (
          <p
            data-testid="factory-ticket-run-result"
            className={cn(
              "text-sm whitespace-pre-wrap break-words",
              current.status === "failed" ? "text-destructive" : "text-foreground",
            )}
          >
            {current.result}
          </p>
        )
      )}

      <AttemptEvidenceRow evidence={current.evidence} />
      <AttemptDebugSession sessionId={current.worker_session_id} />

      {otherAttempts.length > 0 && (
        <details className="border-t border-border/60 pt-2 text-xs text-muted-foreground">
          <summary className="cursor-pointer select-none hover:text-foreground">
            {otherAttempts.length === 1
              ? "1 other run"
              : `${otherAttempts.length} other runs`}
          </summary>
          <ol className="mt-2 space-y-2">
            {otherAttempts.map((attempt) => {
              const meta = STATUS_META[attempt.status];
              return (
                <li
                  key={attempt.id}
                  className="space-y-1 rounded-md border border-border/50 bg-background/60 p-2"
                >
                  <div className="flex flex-wrap items-center gap-1.5">
                    <span className="font-medium text-foreground tabular-nums">
                      {attempt.depth === 1
                        ? `Helper · Attempt #${attempt.attempt_number}`
                        : `Attempt #${attempt.attempt_number}`}
                    </span>
                    <Badge variant={meta.badgeVariant}>{meta.label}</Badge>
                    <Badge variant="outline">{stageNameFor(stages, attempt.stage_id)}</Badge>
                    {attempt.access === "read" && <Badge variant="outline">read-only</Badge>}
                  </div>
                  {attempt.result && (
                    <p
                      className={cn(
                        "whitespace-pre-wrap break-words",
                        attempt.status === "failed" ? "text-destructive" : "text-foreground",
                      )}
                    >
                      {attempt.result}
                    </p>
                  )}
                  <AttemptEvidenceRow evidence={attempt.evidence} />
                  <AttemptDebugSession sessionId={attempt.worker_session_id} />
                </li>
              );
            })}
          </ol>
        </details>
      )}
    </section>
  );
}
