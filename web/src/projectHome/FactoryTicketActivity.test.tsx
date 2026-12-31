import { cleanup, fireEvent, render, screen, waitFor } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { MemoryRouter } from "react-router-dom";
import { afterEach, describe, expect, it, vi } from "vitest";
import { FALLBACK_SERVER_INFO } from "@/lib/capabilities";
import { CapabilitiesProvider } from "@/lib/CapabilitiesContext";
import { factoryKeys, type FactoryStage, type Ticket, type TicketEvent } from "@/lib/factoryApi";
import { FactoryTicketActivity } from "./FactoryTicketActivity";
import { FactoryTicketPanel } from "./FactoryTicketPanel";
import { ticketActivityOrderPreference } from "./ticketActivityOrder";

const PROJECT_ID = "project-1";
const TICKET_ID = "ticket-1";

function ticketEvent(
  position: number,
  kind: string,
  payload: Record<string, unknown>,
  actor: Partial<Pick<TicketEvent, "user_id" | "session_id" | "system">> = {},
): TicketEvent {
  return {
    id: `event-${position}`,
    position,
    kind,
    user_id: "owner@example.com",
    session_id: null,
    payload,
    created_at: 1_700_000_000 + position * 60,
    ...actor,
  };
}

function stallReminder(position: number, text: string): TicketEvent {
  return ticketEvent(
    position,
    "execution",
    { text, system_actor: "board-stall-scanner" },
    { system: true },
  );
}

function stubActivityServer(events: TicketEvent[], pageSize = 50) {
  vi.stubGlobal(
    "fetch",
    vi.fn(async (input: RequestInfo | URL) => {
      const url = new URL(String(input), "http://localhost");
      if (url.pathname.endsWith("/identities")) {
        return Response.json({ data: [], router_identity_id: null });
      }
      if (url.pathname.endsWith("/pull-requests")) {
        return Response.json({ data: [], next_cursor: null });
      }
      if (url.pathname.endsWith("/seen")) {
        return Response.json({ seen_position: events.at(-1)?.position ?? 0 });
      }
      if (url.pathname.endsWith("/events")) {
        const after = url.searchParams.get("after");
        const start = after ? Number(after) : 0;
        const ordered =
          url.searchParams.get("newest_first") === "true" ? [...events].reverse() : events;
        const slice = ordered.slice(start, start + pageSize);
        const next = start + pageSize < events.length ? String(start + pageSize) : null;
        return Response.json({ data: slice, next_cursor: next });
      }
      return Response.json({ error: { message: `unexpected ${url.pathname}` } }, { status: 404 });
    }),
  );
}

const TEST_INFO = {
  ...FALLBACK_SERVER_INFO,
  features: { factory: true },
  factory_available: true,
  factory_ticket_events_newest_first: false,
  ticket_activity_push: false,
};

const CUSTOM_STAGES: FactoryStage[] = [
  { id: "intake", name: "Intake", is_complete: false },
  { id: "build", name: "Build", is_complete: false },
  { id: "security", name: "Security Review", is_complete: false },
  { id: "ship", name: "Ship", is_complete: true, outcome: "done" },
];

function attemptEvent(
  position: number,
  overrides: Partial<Record<string, unknown>> = {},
): TicketEvent {
  return ticketEvent(
    position,
    "execution",
    {
      kind: "completed",
      attempt_id: `att-${position}`,
      attempt_number: 1,
      stage_id: "build",
      depth: 0,
      status: "completed",
      worker_session_id: "sess_debug_1234",
      result: "All tests green.",
      evidence: {},
      at: 1_700_000_000 + position * 60,
      ...overrides,
    },
    { system: true },
  );
}

function renderActivity({
  events,
  stages,
  firstUnreadPosition = null,
  initialEntry = `/?ticket=${TICKET_ID}`,
  supportsNewestFirst = false,
}: {
  events: TicketEvent[];
  stages?: readonly FactoryStage[];
  firstUnreadPosition?: number | null;
  initialEntry?: string;
  supportsNewestFirst?: boolean;
}) {
  stubActivityServer(events);
  const client = new QueryClient({
    defaultOptions: { queries: { retry: false } },
  });
  return render(
    <QueryClientProvider client={client}>
      <CapabilitiesProvider
        info={{ ...TEST_INFO, factory_ticket_events_newest_first: supportsNewestFirst }}
      >
        <MemoryRouter initialEntries={[initialEntry]}>
          <FactoryTicketActivity
            projectId={PROJECT_ID}
            ticketId={TICKET_ID}
            stages={stages}
            lastPosition={events.at(-1)?.position}
            firstUnreadPosition={firstUnreadPosition}
            viewerId="owner@example.com"
          />
        </MemoryRouter>
      </CapabilitiesProvider>
    </QueryClientProvider>,
  );
}

afterEach(() => {
  cleanup();
  ticketActivityOrderPreference.write("oldest");
  vi.unstubAllGlobals();
});

describe("FactoryTicketActivity system reminder folding", () => {
  it("folds consecutive pure stall reminders collapsed while keeping merge/ask-clearing audit events visible", async () => {
    const events: TicketEvent[] = [
      ticketEvent(0, "created", {}),
      stallReminder(1, "Board check 1: no one on this ticket."),
      stallReminder(2, "Board check 2: still stalled."),
      ticketEvent(
        3,
        "execution",
        {
          text: "Linked PR merged. The merge ask was cleared because this PR has merged.",
          system_actor: "board-stall-scanner",
          changes: { labels: [] },
          cleared_needs_human: true,
          cleared_by: "merge",
        },
        { system: true },
      ),
      ticketEvent(4, "comment", { text: "Looks good, verifying now." }),
    ];

    renderActivity({ events });

    await screen.findByText("Looks good, verifying now.");
    // Pure consecutive stall reminders are collapsed by default.
    const toggle = screen.getByRole("button", { name: "2 automatic reminders" });
    expect(toggle).toHaveAttribute("aria-expanded", "false");
    expect(screen.queryByText("Board check 1: no one on this ticket.")).toBeNull();
    expect(screen.queryByText("Board check 2: still stalled.")).toBeNull();

    // Ask-clearing merge event remains visible immediately.
    expect(
      screen.getByText("Linked PR merged. The merge ask was cleared because this PR has merged."),
    ).toBeVisible();

    // Expanding reveals both underlying stall reminders.
    fireEvent.click(toggle);
    expect(screen.getByRole("button", { name: "Hide 2 automatic reminders" })).toHaveAttribute(
      "aria-expanded",
      "true",
    );
    expect(screen.getByText("Board check 1: no one on this ticket.")).toBeVisible();
    expect(screen.getByText("Board check 2: still stalled.")).toBeVisible();
  });

  it("splits consecutive system reminders at firstUnreadPosition so the unread divider lands accurately", async () => {
    const events: TicketEvent[] = [
      stallReminder(1, "Earlier stall 1"),
      stallReminder(2, "Earlier stall 2"),
      stallReminder(3, "Unread stall 3"),
      stallReminder(4, "Unread stall 4"),
    ];

    renderActivity({ events, firstUnreadPosition: 3 });

    const toggles = await screen.findAllByRole("button", { name: "2 automatic reminders" });
    expect(toggles).toHaveLength(2);
    const divider = screen.getByTestId("factory-ticket-unread-divider");
    expect(divider).toBeVisible();
    expect(divider.nextElementSibling).toHaveTextContent("2 automatic reminders");
  });

  it("orders expanded reminders and attempt results together around the unread divider", async () => {
    const user = userEvent.setup();
    renderActivity({
      supportsNewestFirst: true,
      firstUnreadPosition: 2,
      events: [
        attemptEvent(1, { kind: "attempt_completed" }),
        stallReminder(2, "First reminder"),
        stallReminder(3, "Second reminder"),
        attemptEvent(4, {
          kind: "attempt_failed",
          status: "wake_pending",
          result: "Lease expired",
        }),
      ],
    });
    const positions = () =>
      screen.getAllByTestId("factory-ticket-event").map((item) => item.dataset.ticketEventPosition);
    await user.click(await screen.findByRole("button", { name: "2 automatic reminders" }));
    expect(positions()).toEqual(["1", "2", "3", "4"]);
    await user.click(screen.getByRole("button", { name: "Sort activity: Oldest first" }));
    await user.click(await screen.findByRole("menuitemradio", { name: "Newest first" }));
    expect(positions()).toEqual(["4", "3", "2", "1"]);
    const divider = screen.getByTestId("factory-ticket-unread-divider");
    expect(divider.previousElementSibling).toHaveTextContent("First reminder");
    expect(divider.nextElementSibling).toHaveTextContent("All tests green.");
    expect(screen.getByText("Failed")).toBeVisible();
  });

  it("auto-expands a collapsed system_reminders fold when deep-linked via ?event=<pos>", async () => {
    const events: TicketEvent[] = [
      ticketEvent(0, "created", {}),
      stallReminder(1, "First stall ping"),
      stallReminder(2, "Second stall ping"),
      ticketEvent(3, "comment", { text: "Human reply" }),
    ];

    renderActivity({ events, initialEntry: `/?ticket=${TICKET_ID}&event=2` });

    await screen.findByText("Second stall ping");
    await waitFor(() => {
      const target = document.querySelector('[data-ticket-event-position="2"]');
      expect(target).not.toBeNull();
      expect(target).toHaveAttribute("aria-current", "true");
    });
    expect(screen.getByRole("button", { name: "Hide 2 automatic reminders" })).toHaveAttribute(
      "aria-expanded",
      "true",
    );
  });

  it("renders inline task-attempt rows with result, evidence, custom stage, and collapsed Debug session without folding into reminders", async () => {
    const events: TicketEvent[] = [
      ticketEvent(0, "created", {}),
      attemptEvent(1, {
        kind: "attempt_completed",
        attempt_id: "att-2",
        attempt_number: 2,
        stage_id: "security",
        depth: 0,
        status: "wake_pending",
        worker_session_id: "sess_primary_9999",
        result: "All 42 unit tests passed; ready for review.",
        evidence: {
          commit_sha: "abc1234567890def",
          mr_url: "https://gitlab.example.com/team/repo/-/merge_requests/99",
          test_summary: "42 passed",
        },
      }),
      attemptEvent(2, {
        kind: "attempt_failed",
        attempt_id: "att-helper",
        attempt_number: 1,
        stage_id: "security",
        depth: 1,
        status: "wake_pending",
        access: "read",
        worker_session_id: "sess_helper_2222",
        result: "Security scan flagged outdated TLS cipher.",
        evidence: {},
      }),
      attemptEvent(3, {
        kind: "attempt_cancelled",
        status: "wake_pending",
        worker_session_id: null,
        result: "Stopped by Lead.",
      }),
      stallReminder(4, "Stall ping 1"),
      stallReminder(5, "Stall ping 2"),
    ];

    renderActivity({ events, stages: CUSTOM_STAGES });

    await screen.findByText("All 42 unit tests passed; ready for review.");
    expect(screen.getAllByTestId("factory-ticket-attempt-event")).toHaveLength(3);
    expect(screen.getByText("Attempt #2")).toBeVisible();
    expect(screen.getByText("Helper · Attempt #1")).toBeVisible();
    expect(screen.getByText("Review ready")).toBeVisible();
    expect(screen.getByText("Failed")).toBeVisible();
    expect(screen.getByText("Cancelled")).toBeVisible();
    expect(screen.getByText("read-only")).toBeVisible();
    expect(screen.getAllByText("Security Review")).toHaveLength(2);
    expect(screen.getByText("abc1234567")).toBeVisible();
    expect(screen.getByRole("link", { name: /MR \/ PR/ })).toHaveAttribute(
      "href",
      "https://gitlab.example.com/team/repo/-/merge_requests/99",
    );
    expect(screen.getByText("42 passed")).toBeVisible();
    expect(screen.getByText("Security scan flagged outdated TLS cipher.")).toBeVisible();

    // No blank "posted an update" or redundant "Work update" badge on attempt rows.
    expect(screen.queryByText(/posted an update/)).toBeNull();
    expect(screen.queryByText("Work update")).toBeNull();

    // Debug session links stay collapsed by default and open on click.
    const debugSummaries = screen.getAllByText("Debug session");
    expect(debugSummaries).toHaveLength(2);
    for (const summary of debugSummaries) {
      expect(summary.closest("details")).not.toHaveAttribute("open");
    }
    fireEvent.click(debugSummaries[0]);
    expect(screen.getByRole("link", { name: "sess_primary_9999" })).toBeVisible();

    // Adjacent pure stall reminders still fold collapsed separately.
    expect(screen.getByRole("button", { name: "2 automatic reminders" })).toHaveAttribute(
      "aria-expanded",
      "false",
    );
  });

  it("restores FactoryTicketFinalResult on end stages and tucks FactoryTicketRoles into collapsed debug disclosure", async () => {
    const ticket: Ticket = {
      id: TICKET_ID,
      number: 3,
      title: "Ship dependency upgrade",
      description: "Upgrade openssl and verify CI.",
      stage_id: "ship",
      labels: [],
      latest_update: null,
      requested_by: "owner@example.com",
      comment_count: 0,
      last_position: 1,
      updated_at: 1_700_000_100,
    };
    const events: TicketEvent[] = [
      attemptEvent(1, {
        attempt_number: 1,
        stage_id: "ship",
        status: "completed",
        worker_session_id: "sess_ship_7777",
        result: "Shipped cleanly with green CI.",
        evidence: { commit_sha: "deadbeef12345678" },
      }),
    ];

    vi.stubGlobal(
      "fetch",
      vi.fn(async (input: RequestInfo | URL) => {
        const url = new URL(String(input), "http://localhost");
        if (url.pathname.endsWith(`/tickets/${TICKET_ID}`)) return Response.json(ticket);
        if (url.pathname.endsWith("/final-result")) {
          return Response.json({
            state: "absent",
            stage_id: "ship",
            last_position: 1,
            stage_settings_fingerprint: "fp-1",
          });
        }
        if (url.pathname.endsWith("/events")) {
          return Response.json({ data: events, next_cursor: null });
        }
        if (url.pathname.endsWith("/identities")) {
          return Response.json({ data: [], router_identity_id: null });
        }
        if (url.pathname.endsWith("/sessions")) {
          return Response.json({ data: [], next_cursor: null });
        }
        if (url.pathname.endsWith("/pull-requests")) {
          return Response.json({ data: [], next_cursor: null });
        }
        if (url.pathname.endsWith("/attachments")) {
          return Response.json({ data: [], next_cursor: null });
        }
        if (url.pathname.endsWith("/sign-offs")) {
          return Response.json({ approvals: [], pending: [] });
        }
        if (url.pathname.endsWith("/seen")) {
          return Response.json({ seen_position: 1 });
        }
        return Response.json({ error: { message: `unexpected ${url.pathname}` } }, { status: 404 });
      }),
    );

    const client = new QueryClient({ defaultOptions: { queries: { retry: false } } });
    client.setQueryData(factoryKeys.settings(PROJECT_ID), {
      enabled: true,
      beta_available: true,
      task_attempts_enabled: true,
      mandate: "",
      stages: { stages: CUSTOM_STAGES },
      permission_level: 10,
    });

    render(
      <QueryClientProvider client={client}>
        <CapabilitiesProvider info={TEST_INFO}>
          <MemoryRouter initialEntries={[`/?ticket=${TICKET_ID}`]}>
            <FactoryTicketPanel
              projectId={PROJECT_ID}
              ticketId={TICKET_ID}
              stages={CUSTOM_STAGES}
              stageSettingsFingerprint="fp-1"
              canEdit={false}
              boardHref="?"
              expanded={false}
              onExpandedChange={vi.fn()}
              onClose={vi.fn()}
            />
          </MemoryRouter>
        </CapabilitiesProvider>
      </QueryClientProvider>,
    );

    // Inline attempt result is still visible inside Activity even when Final update is absent.
    await screen.findByText("Shipped cleanly with green CI.");
    expect(screen.getByRole("region", { name: "Final update" })).toBeVisible();
    expect(screen.getByText("deadbeef12")).toBeVisible();
    expect(screen.queryByTestId("factory-ticket-runs")).toBeNull();

    // FactoryTicketRoles stays tucked inside collapsed debug disclosure.
    const rolesDebug = screen.getByTestId("factory-ticket-roles-debug");
    expect(rolesDebug).not.toHaveAttribute("open");
    expect(rolesDebug).toHaveTextContent("Session details (debug)");
  });
});
