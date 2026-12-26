// Lead + stage + helper task list: rows with stage chips, detail timeline
// grouped MAIN / HELPER. No board columns, no role lanes. Mounted only when
// the server reports task_slips_enabled.
import { useState } from "react";
import { useQuery } from "@tanstack/react-query";
import { CheckCircle2Icon, CircleIcon, XCircleIcon } from "lucide-react";
import { Button } from "@/components/ui/button";
import { Spinner } from "@/components/ui/spinner";
import { factoryKeys, listFactoryTasks, type FactoryTaskRow } from "@/lib/factoryApi";
import { cn } from "@/lib/utils";

function timeLabel(epochSeconds: number): string {
  const date = new Date(epochSeconds * 1000);
  return Number.isNaN(date.getTime()) ? "" : date.toLocaleString();
}

function phaseIcon(phase: string) {
  if (phase === "acked" || phase === "delivered")
    return <CheckCircle2Icon className="size-4 shrink-0 text-emerald-500" aria-hidden="true" />;
  if (phase === "wake_pending")
    return <CheckCircle2Icon className="size-4 shrink-0 text-amber-500" aria-hidden="true" />;
  return <CircleIcon className="size-4 shrink-0 text-muted-foreground" aria-hidden="true" />;
}

export function FactoryTaskListView({ tasks }: { tasks: FactoryTaskRow[] }) {
  const [selectedId, setSelectedId] = useState<string | null>(null);
  const selected = tasks.find((task) => task.id === selectedId) ?? tasks[0] ?? null;
  if (tasks.length === 0)
    return (
      <p className="p-6 text-sm text-muted-foreground">
        No tasks yet. Ask the Lead to spawn a helper; its task appears here with its stage.
      </p>
    );
  return (
    <div className="flex min-h-0 flex-1 flex-col gap-4 overflow-y-auto p-4 md:flex-row">
      <ul aria-label="Tasks" className="min-w-0 flex-1 space-y-1">
        {tasks.map((task) => (
          <li key={task.id}>
            <button
              type="button"
              aria-current={selected?.id === task.id ? "true" : undefined}
              onClick={() => setSelectedId(task.id)}
              className={cn(
                "w-full rounded-xl px-3 py-2.5 text-left hover:bg-accent/60",
                selected?.id === task.id && "bg-accent",
              )}
            >
              <span className="flex items-center gap-2">
                <span className="min-w-0 flex-1 truncate font-medium">{task.title}</span>
                <span className="shrink-0 rounded-full border px-2 py-0.5 text-xs">
                  {task.stage_chip}
                </span>
                <span className="shrink-0 text-xs text-muted-foreground">
                  {timeLabel(task.updated_at)}
                </span>
              </span>
              <span className="mt-0.5 block truncate text-sm text-muted-foreground">
                {task.status_line} · {task.helper_count}{" "}
                {task.helper_count === 1 ? "helper" : "helpers"}
              </span>
            </button>
          </li>
        ))}
      </ul>
      {selected !== null && (
        <section
          aria-label={`Task detail: ${selected.title}`}
          className="min-w-0 flex-1 rounded-2xl border p-4"
        >
          <h2 className="font-semibold">{selected.title}</h2>
          <p className="mt-1 text-sm text-muted-foreground">
            Stage {selected.stage} · {selected.status_line}
            {selected.signoff_sha ? ` · signed off ${selected.signoff_sha}` : ""}
          </p>
          {selected.timeline.map((group) => (
            <div key={group.group} className="mt-4">
              <h3 className="text-xs font-semibold tracking-wide text-muted-foreground">
                {group.group}
              </h3>
              <ol className="mt-2 space-y-2">
                {group.steps.map((step) => (
                  <li key={`${step.label}:${step.detail}`} className="flex gap-2 text-sm">
                    {phaseIcon(
                      selected.helpers.find((helper) => step.label.startsWith(helper.preset))
                        ?.phase ?? "acked",
                    )}
                    <span className="min-w-0">
                      <span className="block font-medium">{step.label}</span>
                      <span className="block break-words text-muted-foreground">{step.detail}</span>
                    </span>
                  </li>
                ))}
              </ol>
            </div>
          ))}
          {selected.helpers.some((helper) => helper.result?.startsWith("failed")) && (
            <p className="mt-4 flex items-center gap-2 text-sm text-destructive">
              <XCircleIcon className="size-4" aria-hidden="true" /> A helper failed; its report
              still woke the Lead.
            </p>
          )}
        </section>
      )}
    </div>
  );
}

export function FactoryTaskList({ projectId }: { projectId: string }) {
  const tasks = useQuery({
    queryKey: factoryKeys.tasks(projectId),
    queryFn: () => listFactoryTasks(projectId),
    refetchInterval: 15_000,
  });
  if (tasks.isPending)
    return (
      <div className="flex flex-1 justify-center py-10">
        <Spinner className="size-5 text-muted-foreground" aria-label="Loading tasks" />
      </div>
    );
  if (tasks.isError)
    return (
      <div role="alert" className="flex flex-1 flex-col items-center gap-3 p-6">
        <p className="text-muted-foreground">Couldn’t load tasks.</p>
        <Button variant="outline" size="sm" onClick={() => void tasks.refetch()}>
          Try again
        </Button>
      </div>
    );
  return <FactoryTaskListView tasks={tasks.data.tasks} />;
}
