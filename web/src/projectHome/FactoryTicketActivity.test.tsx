import { cleanup, fireEvent, render, screen, waitFor } from "@testing-library/react";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { MemoryRouter } from "react-router-dom";
import { afterEach, describe, expect, it, vi } from "vitest";
import { FALLBACK_SERVER_INFO } from "@/lib/capabilities";
import { CapabilitiesProvider } from "@/lib/CapabilitiesContext";
import type { TicketEvent } from "@/lib/factoryApi";
import { FactoryTicketActivity } from "./FactoryTicketActivity";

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
        const slice = events.slice(start, start + pageSize);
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

function renderActivity({
  events,
  firstUnreadPosition = null,
  initialEntry = `/?ticket=${TICKET_ID}`,
}: {
  events: TicketEvent[];
  firstUnreadPosition?: number | null;
  initialEntry?: string;
}) {
  stubActivityServer(events);
  const client = new QueryClient({
    defaultOptions: { queries: { retry: false } },
  });
  return render(
    <QueryClientProvider client={client}>
      <CapabilitiesProvider info={TEST_INFO}>
        <MemoryRouter initialEntries={[initialEntry]}>
          <FactoryTicketActivity
            projectId={PROJECT_ID}
            ticketId={TICKET_ID}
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
});
