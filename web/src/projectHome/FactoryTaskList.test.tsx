import { cleanup, fireEvent, render, screen } from "@testing-library/react";
import { afterEach, describe, expect, it } from "vitest";
import type { FactoryTaskRow } from "@/lib/factoryApi";
import { FactoryTaskListView } from "./FactoryTaskList";

afterEach(cleanup);

const row: FactoryTaskRow = {
  id: "task-1",
  title: "Fix CI",
  stage: "triage",
  stage_chip: "triage",
  status_line: "Ready for review",
  helper_count: 1,
  updated_at: 1_700_000_000,
  evidence: [],
  signoff_sha: null,
  helpers: [
    {
      id: "helper-1",
      preset: "triage helper",
      stage: "triage",
      phase: "wake_pending",
      access: "read",
      attempts: 1,
      worker_session_id: "session-1",
      result: "flaky",
      updated_at: 1_700_000_000,
    },
  ],
  timeline: [
    { group: "MAIN", steps: [{ label: "Stage: triage", detail: "Fix CI" }] },
    {
      group: "HELPER 01",
      steps: [
        { label: "triage helper spawned", detail: "why red?" },
        { label: "Report saved", detail: "flaky" },
      ],
    },
  ],
};

describe("FactoryTaskListView", () => {
  it("renders task rows with stage chip and MAIN/HELPER timeline, no board", () => {
    render(<FactoryTaskListView tasks={[row]} />);
    expect(screen.getByRole("list", { name: "Tasks" })).toBeVisible();
    expect(screen.getByText("triage")).toBeVisible();
    expect(screen.getByText(/Ready for review · 1 helper/)).toBeVisible();
    expect(screen.getByText("MAIN")).toBeVisible();
    expect(screen.getByText("HELPER 01")).toBeVisible();
    expect(screen.getByText("Report saved")).toBeVisible();
    fireEvent.click(screen.getByRole("button", { name: /Fix CI/ }));
    expect(screen.getByLabelText("Task detail: Fix CI")).toBeVisible();
  });

  it("shows empty state", () => {
    render(<FactoryTaskListView tasks={[]} />);
    expect(screen.getByText(/No tasks yet/)).toBeVisible();
  });
});
