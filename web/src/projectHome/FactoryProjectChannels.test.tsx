// Channels shows decisions (live rules act) and edits intake YAML.
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { cleanup, fireEvent, render, screen, waitFor } from "@testing-library/react";
import { afterEach, describe, expect, it, vi } from "vitest";
import * as factoryApi from "@/lib/factoryApi";
import { FactoryProjectChannels } from "./FactoryProjectChannels";

vi.mock("@/lib/factoryApi", async (importOriginal) => ({
  ...(await importOriginal<typeof factoryApi>()),
  listChannelEvents: vi.fn(async () => ({
    items: [
      {
        source: "gitlab",
        external_id: "delivery-1",
        entity_key: "gitlab:pipeline:9",
        type: "pipeline_failed",
        actor: "factory-bot",
        decision: "would_route" as const,
        reason: "mode_observe",
        rule: "factory-ci",
        config_version: 0,
        created_at: 1797000000,
        event: { kind: "pipeline", iid: 9, url: "", title: "", status: "failed", failed_jobs: [] },
      },
    ],
    next_offset: null,
    dropped_count: 3,
    observe_only: false,
  })),
  getChannelIntake: vi.fn(async () => ({
    yaml: "version: 1\nintake:\n  gitlab: {}\n",
    version: 0,
    has_previous: false,
    observe_only: false,
  })),
  putChannelIntake: vi.fn(async () => ({ yaml: "", version: 1, observe_only: false })),
  listChannelOutbox: vi.fn(async () => ({
    mode: "draft",
    items: [
      {
        id: "row-1",
        ticket_id: "ticket-1",
        binding_id: "binding-1",
        kind: "issue",
        entity_number: 7,
        url: "https://gitlab.example.com/group/project/-/issues/7",
        body: "Thanks, looking into it.",
        original_body: "Thanks, looking into it.",
        edited: false,
        actor_role: "lead",
        state: "pending_draft",
        mode: "draft",
        attempts: 0,
        next_retry_at: null,
        last_error: null,
        approved_by: null,
        note_url: null,
        created_at: 1797000000,
      },
    ],
  })),
  approveChannelOutbox: vi.fn(async () => ({
    id: "row-1",
    kind: "issue",
    entity_number: 7,
    state: "sent",
    last_error: null,
  })),
  rejectChannelOutbox: vi.fn(async () => ({ id: "row-1", state: "rejected" })),
  testChannelIntake: vi.fn(async () => ({
    tested: 1,
    would_route: 1,
    dropped: 0,
    coalesced: 0,
    changed: 0,
  })),
}));

afterEach(() => {
  cleanup();
  vi.clearAllMocks();
});

describe("FactoryProjectChannels", () => {
  it("shows the stream and opens the intake editor", async () => {
    const client = new QueryClient({ defaultOptions: { queries: { retry: false } } });
    render(
      <QueryClientProvider client={client}>
        <FactoryProjectChannels projectId="project-1" active />
      </QueryClientProvider>,
    );
    expect(await screen.findByText("factory-ci")).toBeTruthy();
    expect(screen.getByText(/live rules act once/)).toBeTruthy();
    expect(screen.getByText(/Dropped noise: 3/)).toBeTruthy();
    expect(await screen.findByText(/Outbound replies · mode draft/)).toBeTruthy();
    expect(screen.getByLabelText("Reply draft for issue 7")).toBeTruthy();
    fireEvent.click(screen.getByRole("button", { name: "Approve and send" }));
    await waitFor(() => expect(screen.getByText(/Reply sent to issue 7/)).toBeTruthy());
    fireEvent.click(screen.getByRole("button", { name: "Edit intake" }));
    expect(await screen.findByLabelText("Intake YAML")).toBeTruthy();
    fireEvent.click(screen.getByRole("button", { name: "Test vs last 100" }));
    await waitFor(() => expect(screen.getByText(/would route 1/)).toBeTruthy());
  });
});
