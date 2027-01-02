// Shared task-attempt wire types, feature-flag check, and board-card batch client.
// Renders strictly from explicit fields (zero positional zipping or English string sniffing).

import { useQuery } from "@tanstack/react-query";
import { authenticatedFetch } from "@/lib/identity";
import { isLastingRefusal } from "@/lib/queryRetry";
import { apiErrorFromResponse } from "@/lib/sessionsApi";
import { factoryKeys, type FactorySettings } from "@/lib/factoryApi";
import { readFactorySettings } from "./useFactoryProject";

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
  attempt_number: number;
  status: TaskAttemptStatus;
  final_status?: "completed" | "failed" | "cancelled" | null;
  access: "read" | "write";
}

export interface ProjectTaskAttemptsResponse {
  by_ticket: Record<string, TaskAttemptSummary>;
}

type SettingsWithTaskAttempts = FactorySettings & { task_attempts_enabled?: boolean };

export const taskAttemptKeys = {
  project: (projectId: string) => ["factory", projectId, "attempts"] as const,
};

export function useTaskAttemptsFeatureEnabled(projectId: string): boolean {
  const { data } = useQuery<SettingsWithTaskAttempts>({
    queryKey: factoryKeys.settings(projectId),
    queryFn: () => readFactorySettings(projectId),
    enabled: false,
  });
  return data?.task_attempts_enabled === true;
}

export async function listProjectTaskAttempts(
  projectId: string,
  signal?: AbortSignal,
): Promise<ProjectTaskAttemptsResponse> {
  const response = await authenticatedFetch(
    `/v1/projects/${encodeURIComponent(projectId)}/factory/attempts`,
    { signal },
  );
  if (response.ok) return (await response.json()) as ProjectTaskAttemptsResponse;
  const error = await apiErrorFromResponse(response);
  if (isLastingRefusal(error)) return { by_ticket: {} };
  throw error;
}

export const TASK_ATTEMPT_STATUS_META: Record<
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
      if (attempt.final_status === "cancelled") return null;
      if (attempt.final_status === "failed") return `failed · attempt ${attempt.attempt_number}`;
      return `review ready · attempt ${attempt.attempt_number}${readSuffix}`;
    case "failed":
      return `failed · attempt ${attempt.attempt_number}`;
    case "completed":
    case "cancelled":
      return null;
  }
}
