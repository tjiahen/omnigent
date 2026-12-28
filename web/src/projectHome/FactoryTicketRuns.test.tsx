import { cleanup, fireEvent, render, screen } from "@testing-library/react";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { MemoryRouter } from "react-router-dom";
import { afterEach, describe, expect, it, vi } from "vitest";
import { CapabilitiesProvider } from "@/lib/CapabilitiesContext";
import { factoryKeys, type FactoryStage, type Ticket } from "@/lib/factoryApi";
import { CardStatusProvider, TicketCardStatusLine } from "./FactoryTicketCardStatus";
import { TicketCard } from "./FactoryTicketCards";
import { FactoryTicketPanel } from "./FactoryTicketPanel";
import {
  FactoryTicketRuns,
  formatAttemptCardStatus,
  type TaskAttemptSummary,
} from "./FactoryTicketRuns";

const CUSTOM_STAGES: FactoryStage[] = [
  { id: "intake", name: "Intake", is_complete: false },
  { id: "build", name: "Build", is_complete: false },
  { id: "security", name: "Security Review", is_complete: false },
  { id: "ship", name: "Ship", is_complete: true, outcome: "done" },
];

function makeAttempt(overrides: Partial<TaskAttemptSummary> = {}): TaskAttemptSummary {
  return {
    id: "attempt-1",
    ticket_id: "ticket-1",
    attempt_number: 1,
    stage_id: "build",
    parent_attempt_id: null,
    depth: 0,
    status: "running",
    access: "write",
    result: null,
    evidence: {},
    worker_session_id: "sess_debug_secret_1234",
    created_at: 1_700_000_000,
    updated_at: 1_700_000_050,
    ...overrides,
  };
}

function makeTicket(overrides: Partial<Ticket> = {}): Ticket {
  return {
    id: "ticket-1",
    number: 42,
    title: "Upgrade openssl dependency",
    description: "Bump openssl and verify CI.",
    stage_id: "build",
    labels: [],
    latest_update: null,
    requested_by: "owner@example.com",
    comment_count: 0,
    last_position: 1,
    updated_at: 1_700_000_100,
    card_status: {
      observed_at: 1_700_000_100,
      wait: null,
      agents: [],
      agents_total: 0,
      agents_total_capped: false,
      stall: null,
    },
    ...overrides,
  };
}

afterEach(() => {
  cleanup();
  vi.unstubAllGlobals();
});

describe("FactoryTicketRuns", () => {
  it("renders outcome, custom stage name, evidence links, and collapsed debug session from explicit fields", () => {
    const primary = makeAttempt({
      id: "att-2",
      attempt_number: 2,
      stage_id: "security",
      status: "wake_pending",
      result: "All 42 unit tests passed; ready for security sign-off.",
      evidence: {
        commit_sha: "abc1234567890def",
        mr_url: "https://gitlab.example.com/team/repo/-/merge_requests/99",
        test_summary: "42 passed",
      },
      worker_session_id: "sess_primary_9999",
    });
    const prior = makeAttempt({
      id: "att-1",
      attempt_number: 1,
      stage_id: "build",
      status: "failed",
      result: "Flaky lint timeout",
      worker_session_id: "sess_prior_1111",
      updated_at: 1_700_000_010,
    });
    const helper = makeAttempt({
      id: "att-helper",
      attempt_number: 1,
      stage_id: "security",
      parent_attempt_id: "att-2",
      depth: 1,
      status: "completed",
      access: "read",
      result: "No critical CVEs found.",
      worker_session_id: "sess_helper_2222",
      updated_at: 1_700_000_040,
    });

    render(
      <MemoryRouter>
        <FactoryTicketRuns attempts={[prior, primary, helper]} stages={CUSTOM_STAGES} />
      </MemoryRouter>,
    );

    expect(screen.getByRole("region", { name: "Result and runs" })).toBeVisible();
    expect(screen.getByText("Review ready")).toBeVisible();
    expect(screen.getByText("Attempt #2")).toBeVisible();
    expect(screen.getAllByText("Security Review")[0]).toBeVisible();
    expect(
      screen.getByText("All 42 unit tests passed; ready for security sign-off."),
    ).toBeVisible();
    expect(screen.getByText("abc1234567")).toBeVisible();
    expect(screen.getByRole("link", { name: /MR \/ PR/ })).toHaveAttribute(
      "href",
      "https://gitlab.example.com/team/repo/-/merge_requests/99",
    );
    expect(screen.getByText("42 passed")).toBeVisible();

    // Raw session ID is hidden inside a collapsed <details> disclosure by default.
    const debugDetails = screen.getAllByText("Debug session")[0].closest("details");
    expect(debugDetails).not.toBeNull();
    expect(debugDetails).not.toHaveAttribute("open");

    // Other runs (prior attempt + read-only helper) are tucked under a collapsed summary.
    const runsDetails = screen.getByText("2 other runs").closest("details");
    expect(runsDetails).not.toBeNull();
    expect(runsDetails).not.toHaveAttribute("open");
  });

  it("composes cleanly with FactoryTicketFinalResult on end stages without duplicating result prose", () => {
    const completed = makeAttempt({
      attempt_number: 3,
      stage_id: "ship",
      status: "completed",
      result: "Attempt prose that should not duplicate final result",
      evidence: { commit_sha: "deadbeef12345678" },
    });

    render(
      <MemoryRouter>
        <FactoryTicketRuns
          attempts={[completed]}
          stages={CUSTOM_STAGES}
          finalResult={<section aria-label="Final update">Canonical final update body</section>}
        />
      </MemoryRouter>,
    );

    expect(screen.getByRole("region", { name: "Result and runs" })).toBeVisible();
    expect(screen.getByText("Canonical final update body")).toBeVisible();
    expect(screen.queryByTestId("factory-ticket-run-result")).toBeNull();
    expect(screen.getByText("deadbeef12")).toBeVisible();
  });

  it("renders only finalResult when no attempts exist", () => {
    render(
      <MemoryRouter>
        <FactoryTicketRuns
          attempts={[]}
          stages={CUSTOM_STAGES}
          finalResult={<section aria-label="Final update">Final update only</section>}
        />
      </MemoryRouter>,
    );
    expect(screen.queryByTestId("factory-ticket-runs")).toBeNull();
    expect(screen.getByText("Final update only")).toBeVisible();
  });
});

describe("Board card quiet execution status line", () => {
  it("formats explicit attempt statuses cleanly without exposing session IDs", () => {
    expect(formatAttemptCardStatus(makeAttempt({ status: "running", attempt_number: 2 }))).toBe(
      "working · attempt 2",
    );
    expect(
      formatAttemptCardStatus(
        makeAttempt({ status: "waiting", attempt_number: 1, access: "read" }),
      ),
    ).toBe("waiting · attempt 1 · read-only");
    expect(formatAttemptCardStatus(makeAttempt({ status: "completed", attempt_number: 1 }))).toBe(
      null,
    );
  });

  it("renders one quiet execution status line on TicketCard with zero session IDs", () => {
    const ticket = makeTicket();
    const attempt = makeAttempt({
      ticket_id: ticket.id,
      attempt_number: 2,
      status: "running",
      access: "read",
      worker_session_id: "sess_never_show_on_card_9876",
    });
    const client = new QueryClient({ defaultOptions: { queries: { retry: false } } });

    render(
      <QueryClientProvider client={client}>
        <MemoryRouter>
          <CardStatusProvider
            projectId="project-1"
            enabled
            visible
            attemptsByTicket={{ [ticket.id]: attempt }}
          >
            <TicketCard
              ticket={ticket}
              unread={false}
              cancelled={false}
              selected={false}
            />
          </CardStatusProvider>
        </MemoryRouter>
      </QueryClientProvider>,
    );

    const statusLines = screen.getAllByTestId("factory-card-status");
    expect(statusLines).toHaveLength(1);
    expect(screen.getByTestId("factory-card-status-text")).toHaveTextContent(
      "working · attempt 2 · read-only",
    );
    expect(document.body.textContent).not.toContain("sess_never_show_on_card_9876");
  });

  it("keeps wait status precedence on the single status line when both wait and attempt exist", () => {
    const attempt = makeAttempt({ status: "running", attempt_number: 2 });
    const client = new QueryClient({ defaultOptions: { queries: { retry: false } } });

    render(
      <QueryClientProvider client={client}>
        <CardStatusProvider projectId="project-1" enabled visible>
          <TicketCardStatusLine
            status={{
              observed_at: 1_700_000_100,
              wait: {
                kind: "sign_off",
                reason: "owner-ok",
                responders: [],
                raised_at: null,
                until: null,
              },
              agents: [],
              agents_total: 0,
              agents_total_capped: false,
            }}
            attempt={attempt}
          />
        </CardStatusProvider>
      </QueryClientProvider>,
    );

    expect(screen.getAllByTestId("factory-card-status")).toHaveLength(1);
    expect(screen.getByTestId("factory-card-status-text")).toHaveTextContent(
      "Waiting on owner approval",
    );
  });
});

describe("FactoryTicketPanel task-attempt integration", () => {
  it("renders Result & Runs above Activity and tucks FactoryTicketRoles under collapsed debug disclosure", async () => {
    const ticket = makeTicket();
    const attempt = makeAttempt({
      ticket_id: ticket.id,
      attempt_number: 2,
      stage_id: "build",
      status: "running",
      result: "Compiling and running unit tests.",
      worker_session_id: "sess_drawer_debug_5555",
    });

    vi.stubGlobal(
      "fetch",
      vi.fn(async (input: RequestInfo | URL) => {
        const url = new URL(String(input), "http://localhost");
        if (url.pathname.endsWith(`/tickets/${ticket.id}`)) {
          return Response.json(ticket);
        }
        if (url.pathname.endsWith(`/tickets/${ticket.id}/attempts`)) {
          return Response.json({ ticket_id: ticket.id, attempts: [attempt] });
        }
        if (url.pathname.endsWith("/identities")) {
          return Response.json({ data: [], router_identity_id: null });
        }
        if (url.pathname.endsWith("/events")) {
          return Response.json({ data: [], next_cursor: null });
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
    client.setQueryData(factoryKeys.settings("project-1"), {
      enabled: true,
      beta_available: true,
      task_attempts_enabled: true,
      mandate: "",
      stages: { stages: CUSTOM_STAGES },
      permission_level: 10,
    });

    render(
      <QueryClientProvider client={client}>
        <CapabilitiesProvider info="loading">
          <MemoryRouter initialEntries={[`/?ticket=${ticket.id}`]}>
            <FactoryTicketPanel
              projectId="project-1"
              ticketId={ticket.id}
              stages={CUSTOM_STAGES}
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

    const runs = await screen.findByTestId("factory-ticket-runs");
    const activity = screen.getByRole("region", { name: "Ticket activity" });
    // Result & Runs appears before Activity in document order.
    expect(runs.compareDocumentPosition(activity) & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy();

    // FactoryTicketRoles is tucked inside a collapsed debug disclosure.
    const rolesDebug = screen.getByTestId("factory-ticket-roles-debug");
    expect(rolesDebug).not.toHaveAttribute("open");
    expect(rolesDebug).toHaveTextContent("Session details (debug)");

    // Opening debug session reveals the session link without cluttering the main view.
    fireEvent.click(screen.getByText("Debug session"));
    expect(screen.getByRole("link", { name: "sess_drawer_debug_5555" })).toBeVisible();
  });
});
