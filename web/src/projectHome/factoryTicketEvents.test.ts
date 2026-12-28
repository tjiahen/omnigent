import { describe, expect, it } from "vitest";
import type { TicketEvent } from "@/lib/factoryApi";
import {
  askingComments,
  eventTag,
  groupTicketEvents,
  isSystemReminder,
  isTaskAttemptEvent,
  parseTaskAttemptEvent,
  ticketEventFoldKeys,
} from "./factoryTicketEvents";

const PERSON = "owner@example.com";

function event(
  position: number,
  kind: string,
  payload: Record<string, unknown>,
  actor: Partial<Pick<TicketEvent, "user_id" | "session_id" | "system">> = {},
): TicketEvent {
  return {
    id: `event-${position}`,
    position,
    kind,
    user_id: PERSON,
    session_id: null,
    payload,
    created_at: 1_700_000_000 + position,
    ...actor,
  };
}

// One write stores a question as the comment with `ask: true`, then its ask.
const question = (position: number, text: string) => [
  event(position, "comment", { text, audience: "human", ask: true }),
  event(position + 1, "ask", { reason: "question", question: text.trim().slice(0, 500) }),
];

const single = (entry: TicketEvent) => ({ kind: "single" as const, event: entry });
const notes = (...entries: TicketEvent[]) => ({ kind: "agent_notes" as const, events: entries });
const edits = (...entries: TicketEvent[]) => ({
  kind: "description_edits" as const,
  events: entries,
});
const reminders = (...entries: TicketEvent[]) => ({
  kind: "system_reminders" as const,
  events: entries,
});

describe("groupTicketEvents", () => {
  const edit = (position: number, actor = {}) =>
    event(position, "updated", { changes: { description: "Current progress" } }, actor);
  const reminder = (position: number, text = "Stall reminder") =>
    event(
      position,
      "execution",
      { text, system_actor: "board-stall-scanner" },
      { system: true },
    );

  it("keeps a question written for agents in view while plain agent notes fold", () => {
    const agent = { session_id: "worker" };
    const events = [
      event(1, "comment", { text: "Checked the logs", audience: "agents" }, agent),
      event(2, "comment", { text: "Which window?", audience: "agents", ask: true }, agent),
      event(3, "ask", { reason: "question", question: "Which window?" }, agent),
      event(4, "comment", { text: "Retrying", audience: "agents" }, agent),
    ];
    expect(groupTicketEvents(events)).toEqual([
      notes(events[0]),
      single(events[1]),
      single(events[2]),
      notes(events[3]),
    ]);
  });

  it("folds edits at their newest entry and merges adjacent notes without crossing unread", () => {
    const actor = { session_id: "lead" };
    const events = [
      edit(1, actor),
      event(2, "comment", { text: "Reviewing", audience: "agents" }, actor),
      edit(3, actor),
      event(4, "comment", { text: "Checked the result", audience: "agents" }, actor),
      edit(5, actor),
      event(6, "comment", { text: "Ready for review", audience: "agents" }, actor),
    ];
    const grouped = groupTicketEvents(events);
    expect(grouped).toEqual([
      notes(events[1], events[3]),
      edits(events[0], events[2], events[4]),
      notes(events[5]),
    ]);
    const split = groupTicketEvents(events, 4);
    expect(split).toEqual([
      notes(events[1]),
      edits(events[0], events[2]),
      notes(events[3]),
      single(events[4]),
      notes(events[5]),
    ]);
    expect(groupTicketEvents([events[1], events[3]], 4)).toEqual([
      notes(events[1]),
      notes(events[3]),
    ]);
    const previousKeys = ticketEventFoldKeys(split, new Map());
    const mergedKeys = ticketEventFoldKeys(grouped, previousKeys);
    expect(mergedKeys.get(events[1].id)).toBe(previousKeys.get(events[1].id));
    expect(mergedKeys.get(events[3].id)).toBe(previousKeys.get(events[1].id));
  });

  it.each([
    { user_id: "reader@example.test" },
    { session_id: "another-session" },
    { system: true },
  ])("keeps edits by different actors separate (%j)", (actor) => {
    const events = [edit(1), edit(2, actor), edit(3), edit(4, actor)];
    expect(groupTicketEvents(events)).toEqual([
      edits(events[0], events[2]),
      edits(events[1], events[3]),
    ]);
  });

  it("leaves edits that also rename, relabel, move or relate tickets on their own", () => {
    const events = [
      edit(1),
      event(2, "updated", { changes: { description: "Renamed", title: "New title" } }),
      event(3, "updated", { changes: { description: "Relabeled", labels: [] } }),
      event(4, "updated", {
        changes: { description: "Moved" },
        stage: { name: "Review" },
      }),
      event(5, "updated", { changes: { description: "Related", related_ids: [] } }),
      edit(6),
    ];
    expect(groupTicketEvents(events)).toEqual([
      ...events.slice(1, 5).map(single),
      edits(events[0], events[5]),
    ]);
  });

  it("splits folds at the unread boundary even when that event is not loaded", () => {
    const events = [edit(1), edit(2), event(4, "comment", { text: "Reviewing" }), edit(5), edit(6)];
    expect(groupTicketEvents(events, 3)).toEqual([
      edits(events[0], events[1]),
      single(events[2]),
      edits(events[3], events[4]),
    ]);
    expect(groupTicketEvents([edit(1), edit(2)], 2)).toEqual([single(edit(1)), single(edit(2))]);
  });

  it("keeps a lone edit's key as earlier pages and newer edits form and extend its fold", () => {
    const events = [edit(1), edit(2), edit(3), event(4, "comment", { text: "Reviewing" }), edit(5)];
    const lone = ticketEventFoldKeys(groupTicketEvents([events[2]]), new Map());
    expect(lone.get(events[2].id)).toBe(events[2].id);
    const folded = ticketEventFoldKeys(groupTicketEvents(events.slice(0, 3)), lone);
    const keys = ticketEventFoldKeys(groupTicketEvents(events), folded);
    for (const entry of [events[0], events[1], events[2], events[4]]) {
      expect(keys.get(entry.id)).toBe(events[2].id);
    }
    expect(keys.get(events[3].id)).toBe(events[3].id);
  });

  it("folds consecutive pure system reminders while keeping mutating/ask-clearing audit events visible", () => {
    const r1 = reminder(1, "Stall check 1");
    const r2 = reminder(2, "Stall check 2");
    const mergeClear = event(
      3,
      "execution",
      {
        text: "Linked PR merged. The merge ask was cleared.",
        system_actor: "board-stall-scanner",
        changes: { labels: [] },
        cleared_needs_human: true,
        cleared_by: "merge",
      },
      { system: true },
    );
    const waitLabelClear = event(
      4,
      "execution",
      { text: "Wait expired", changes: { labels: [] } },
      { system: true },
    );
    const sysOutput = event(
      5,
      "output",
      { type: "pull_request", url: "https://example.com/pr/1" },
      { system: true },
    );
    const loneReminder = reminder(6, "Single reminder");

    expect(isSystemReminder(r1)).toBe(true);
    expect(isSystemReminder(mergeClear)).toBe(false);
    expect(isSystemReminder(waitLabelClear)).toBe(false);
    expect(isSystemReminder(sysOutput)).toBe(false);

    expect(
      groupTicketEvents([r1, r2, mergeClear, waitLabelClear, sysOutput, loneReminder]),
    ).toEqual([
      reminders(r1, r2),
      single(mergeClear),
      single(waitLabelClear),
      single(sysOutput),
      single(loneReminder),
    ]);
  });

  it("splits system reminders at the unread boundary and keeps fold keys stable as pages prepend", () => {
    const r1 = reminder(1, "Stall 1");
    const r2 = reminder(2, "Stall 2");
    const r3 = reminder(3, "Stall 3");
    const r4 = reminder(4, "Stall 4");

    expect(groupTicketEvents([r1, r2, r3, r4], 3)).toEqual([
      reminders(r1, r2),
      reminders(r3, r4),
    ]);
    expect(groupTicketEvents([r1, r2], 2)).toEqual([single(r1), single(r2)]);

    const initialKeys = ticketEventFoldKeys(groupTicketEvents([r2]), new Map());
    const extendedKeys = ticketEventFoldKeys(groupTicketEvents([r1, r2]), initialKeys);
    expect(extendedKeys.get(r1.id)).toBe(r2.id);
    expect(extendedKeys.get(r2.id)).toBe(r2.id);
  });

  it("merges reminders that become adjacent after moving description edits", () => {
    const r1 = reminder(1, "Stall 1");
    const e1 = edit(2);
    const r2 = reminder(3, "Stall 2");
    const e2 = edit(4);
    expect(groupTicketEvents([r1, e1, r2, e2])).toEqual([reminders(r1, r2), edits(e1, e2)]);
  });

  it("identifies durable task-attempt execution events and never folds them into system reminders", () => {
    const started = event(
      1,
      "execution",
      {
        kind: "started",
        attempt_id: "att-1",
        attempt_number: 1,
        stage_id: "build",
        depth: 0,
        status: "running",
        worker_session_id: "sess-1",
        result: null,
        evidence: {},
        at: 1_700_000_001,
      },
      { system: true },
    );
    const completed = event(
      2,
      "execution",
      {
        kind: "completed",
        attempt_id: "att-1",
        attempt_number: 1,
        stage_id: "security",
        depth: 0,
        status: "completed",
        worker_session_id: "sess-1",
        result: "All 42 unit tests passed.",
        evidence: {
          commit_sha: "abc1234567890",
          mr_url: "https://gitlab.example.com/team/repo/-/merge_requests/12",
          test_summary: "42 passed",
        },
        at: 1_700_000_050,
      },
      { system: true },
    );
    const r1 = reminder(3, "Stall 1");
    const r2 = reminder(4, "Stall 2");

    expect(isTaskAttemptEvent(started)).toBe(true);
    expect(isTaskAttemptEvent(completed)).toBe(true);
    expect(isTaskAttemptEvent(r1)).toBe(false);
    expect(isSystemReminder(started)).toBe(false);
    expect(isSystemReminder(completed)).toBe(false);
    expect(eventTag(completed)).toBeNull();
    expect(parseTaskAttemptEvent(completed)).toMatchObject({
      attempt_id: "att-1",
      attempt_number: 1,
      stage_id: "security",
      status: "completed",
      result: "All 42 unit tests passed.",
      worker_session_id: "sess-1",
    });

    expect(groupTicketEvents([started, completed, r1, r2])).toEqual([
      single(started),
      single(completed),
      reminders(r1, r2),
    ]);
  });
});

describe("askingComments", () => {
  it("pairs a question comment with the ask its write raised, even when the ask is capped", () => {
    const long = `  ${"Which release window should we use? ".repeat(20)}`;
    const events = [event(0, "created", {}), ...question(1, long)];
    expect(askingComments(events)).toEqual(new Map([["event-1", events[2]]]));
  });

  it("leaves an ask without a matching comment on its own", () => {
    const events = [
      event(0, "updated", { changes: { labels: [{ key: "needs-human", value: "" }] } }),
      event(1, "ask", { reason: "question", question: "Ship it?" }),
      event(2, "comment", { text: "Ship it?", audience: "human" }),
      event(3, "ask", { reason: "question", question: "Ship it?" }),
      // An output between the comment and the ask means they weren't written together.
      event(4, "comment", { text: "Ready?", audience: "human", ask: true }),
      event(5, "output", { type: "pull_request", url: "https://github.com/example/repo/pull/7" }),
      event(6, "ask", { reason: "question", question: "Ready?" }),
      event(7, "comment", { text: "Ready now?", audience: "human", ask: true }),
      event(8, "ask", { reason: "question", question: "Ready now?" }, { session_id: "worker" }),
      event(9, "comment", { text: "A different question", audience: "human", ask: true }),
      event(10, "ask", { reason: "question", question: "Ready now?" }),
    ];
    expect(askingComments(events)).toEqual(new Map());
  });

  it("pairs each raise of a re-raised ask with its own comment", () => {
    const events = [
      ...question(1, "Which window?"),
      event(3, "updated", { changes: { labels: [] }, cleared_by: "comment" }),
      ...question(4, "Which window now?"),
      event(6, "ask", { reason: "product-ok", question: "Which window now?" }),
    ];
    expect(askingComments(events)).toEqual(
      new Map([
        ["event-1", events[1]],
        ["event-4", events[4]],
      ]),
    );
  });
});
