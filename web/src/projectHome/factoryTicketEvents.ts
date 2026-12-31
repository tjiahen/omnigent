// How a Factory ticket's activity entries read: what each one changed, its text and tag,
// and which repeated entries fold together.

import type { TicketEvent, TicketLabel } from "@/lib/factoryApi";
import { ASSIGNEE_LABEL, NEEDS_HUMAN_LABEL, labelText } from "./factoryTicketLabels";
import type { TaskAttemptEvidence } from "./taskAttemptClient";

export interface TaskAttemptEventPayload {
  kind: string;
  attempt_id: string;
  attempt_number: number;
  stage_id: string;
  depth: number;
  status: string;
  access?: "read" | "write";
  worker_session_id: string | null;
  result: string | null;
  evidence: TaskAttemptEvidence;
  at: number | null;
}

/**
 * A durable task-attempt lifecycle event persisted to ticket activity.
 * Identified strictly by explicit payload fields, never by English text.
 */
export function isTaskAttemptEvent(event: TicketEvent): boolean {
  return (
    event.kind === "execution" &&
    typeof event.payload.attempt_id === "string" &&
    typeof event.payload.status === "string"
  );
}

/** Extracts typed attempt fields from a durable task-attempt activity event, or null if unrelated. */
export function parseTaskAttemptEvent(event: TicketEvent): TaskAttemptEventPayload | null {
  if (!isTaskAttemptEvent(event)) return null;
  const { payload } = event;
  // The audit row records the outcome before the parent acknowledges the wake.
  let status = payload.status as string;
  if (payload.kind === "attempt_failed") status = "failed";
  if (payload.kind === "attempt_cancelled" || payload.kind === "attempt_superseded")
    status = "cancelled";
  const rawEvidence = payload.evidence;
  const evidence: TaskAttemptEvidence =
    typeof rawEvidence === "object" && rawEvidence !== null && !Array.isArray(rawEvidence)
      ? (rawEvidence as TaskAttemptEvidence)
      : {};
  return {
    kind: typeof payload.kind === "string" ? payload.kind : "",
    attempt_id: payload.attempt_id as string,
    attempt_number: typeof payload.attempt_number === "number" ? payload.attempt_number : 1,
    stage_id: typeof payload.stage_id === "string" ? payload.stage_id : "",
    depth: typeof payload.depth === "number" ? payload.depth : 0,
    status,
    access: payload.access === "read" || payload.access === "write" ? payload.access : undefined,
    worker_session_id:
      typeof payload.worker_session_id === "string" && payload.worker_session_id.trim()
        ? payload.worker_session_id
        : null,
    result: typeof payload.result === "string" && payload.result.trim() ? payload.result : null,
    evidence,
    at: typeof payload.at === "number" ? payload.at : null,
  };
}

/**
 * A note an agent session wrote for other agents; the timeline folds each run of them. A
 * comment that asks a question stays in view, whoever it's written for.
 */
export function isAgentNote(event: TicketEvent): boolean {
  return (
    event.session_id !== null &&
    (event.kind === "comment" || event.kind === "execution") &&
    event.payload.audience === "agents" &&
    event.payload.ask !== true
  );
}

export type TicketEventGroup =
  | { kind: "single"; event: TicketEvent }
  | { kind: "agent_notes"; events: TicketEvent[] }
  | { kind: "description_edits"; events: TicketEvent[] }
  | { kind: "system_reminders"; events: TicketEvent[] };

/**
 * A pure automatic system/stall-scanner reminder with no ticket mutations or ask-clearing side
 * effects. Consecutive reminders fold collapsed so human notes and audit events stay visible.
 */
export function isSystemReminder(event: TicketEvent): boolean {
  return (
    event.system === true &&
    (event.kind === "execution" || event.kind === "comment") &&
    !isTaskAttemptEvent(event) &&
    !event.payload.changes &&
    !event.payload.cleared_needs_human
  );
}

function isDescriptionEdit(event: TicketEvent): boolean {
  const { changes, stage } = event.payload;
  return (
    event.kind === "updated" &&
    !stage &&
    typeof changes === "object" &&
    changes !== null &&
    Object.keys(changes).length === 1 &&
    "description" in changes
  );
}

function canMergeAcrossBoundary(
  firstPosition: number,
  secondPosition: number,
  breakBeforePosition: number | null,
): boolean {
  return (
    breakBeforePosition === null ||
    secondPosition < breakBeforePosition ||
    firstPosition >= breakBeforePosition
  );
}

/**
 * Description edits fold at their newest entry; adjacent agent notes share a fold;
 * consecutive pure automatic reminders fold collapsed without crossing the unread boundary.
 */
export function groupTicketEvents(
  events: readonly TicketEvent[],
  breakBeforePosition: number | null = null,
): TicketEventGroup[] {
  const entries: (TicketEventGroup | null)[] = [];
  const editsByActor = new Map<string, { events: TicketEvent[]; index: number }>();
  let unread = false;
  for (const event of events) {
    const crossesUnread =
      !unread && breakBeforePosition !== null && event.position >= breakBeforePosition;
    if (crossesUnread) {
      editsByActor.clear();
      unread = true;
    }
    if (isDescriptionEdit(event)) {
      const actor = JSON.stringify([event.user_id, event.session_id, event.system]);
      const fold = editsByActor.get(actor);
      if (fold) {
        // Leave an empty slot instead of shifting every intervening entry.
        entries[fold.index] = null;
        fold.events.push(event);
        fold.index = entries.length;
        entries.push({ kind: "description_edits", events: fold.events });
      } else {
        editsByActor.set(actor, { events: [event], index: entries.length });
        entries.push({ kind: "single", event });
      }
    } else {
      const last = entries.at(-1);
      if (isAgentNote(event)) {
        if (last?.kind === "agent_notes" && !crossesUnread) last.events.push(event);
        else entries.push({ kind: "agent_notes", events: [event] });
      } else if (isSystemReminder(event)) {
        if (last?.kind === "system_reminders" && !crossesUnread) {
          last.events.push(event);
        } else if (last?.kind === "single" && isSystemReminder(last.event) && !crossesUnread) {
          entries[entries.length - 1] = {
            kind: "system_reminders",
            events: [last.event, event],
          };
        } else {
          entries.push({ kind: "single", event });
        }
      } else {
        entries.push({ kind: "single", event });
      }
    }
  }
  // Removing moved edits can leave neighboring note or reminder runs.
  const grouped: TicketEventGroup[] = [];
  for (const entry of entries) {
    if (entry === null) continue;
    const last = grouped.at(-1);
    if (
      entry.kind === "agent_notes" &&
      last?.kind === "agent_notes" &&
      canMergeAcrossBoundary(last.events[0].position, entry.events[0].position, breakBeforePosition)
    ) {
      last.events.push(...entry.events);
    } else if (
      last !== undefined &&
      (entry.kind === "system_reminders" ||
        (entry.kind === "single" && isSystemReminder(entry.event))) &&
      (last.kind === "system_reminders" || (last.kind === "single" && isSystemReminder(last.event)))
    ) {
      const lastFirst = last.kind === "single" ? last.event : last.events[0];
      const entryEvents = entry.kind === "single" ? [entry.event] : entry.events;
      if (
        canMergeAcrossBoundary(lastFirst.position, entryEvents[0].position, breakBeforePosition)
      ) {
        if (last.kind === "system_reminders") {
          last.events.push(...entryEvents);
        } else {
          grouped[grouped.length - 1] = {
            kind: "system_reminders",
            events: [last.event, ...entryEvents],
          };
        }
      } else {
        grouped.push(entry);
      }
    } else {
      grouped.push(entry);
    }
  }
  return grouped;
}

/**
 * Each row's key by entry id, including lone entries that can later join a fold.
 * Growing groups keep an existing entry's key so their rows stay mounted.
 */
export function ticketEventFoldKeys(
  groups: readonly TicketEventGroup[],
  previous: ReadonlyMap<string, string>,
): Map<string, string> {
  const folds = groups.map((group) => (group.kind === "single" ? [group.event] : group.events));
  const keys = new Map<string, string>();
  const claimed = new Set<string>();
  const selected = new Map<TicketEvent[], string>();

  // After a remembered run splits, the fold containing its anchor keeps that key.
  for (const group of folds) {
    const anchor = group.find((note) => previous.get(note.id) === note.id)?.id;
    if (anchor !== undefined && !claimed.has(anchor)) {
      selected.set(group, anchor);
      claimed.add(anchor);
    }
  }
  for (const group of folds) {
    if (selected.has(group)) continue;
    const remembered = group
      .map((note) => previous.get(note.id))
      .find((key) => key !== undefined && !claimed.has(key));
    const availableNote = group.find((note) => !claimed.has(note.id))?.id;
    let key = remembered ?? availableNote ?? group[0].id;
    for (let suffix = 1; claimed.has(key); suffix += 1) key = `${group[0].id}#${suffix}`;
    selected.set(group, key);
    claimed.add(key);
  }
  for (const group of folds) {
    const key = selected.get(group)!;
    for (const note of group) keys.set(note.id, key);
  }
  return keys;
}

/**
 * The ask each question comment raised, by the comment's id. One write stores the comment,
 * then its ask with the comment's text capped as the question; the feed shows them as one.
 */
export function askingComments(events: readonly TicketEvent[]): Map<string, TicketEvent> {
  const asks = new Map<string, TicketEvent>();
  for (const [index, ask] of events.entries()) {
    const comment = events[index - 1];
    const { question } = ask.payload;
    const { text } = comment?.payload ?? {};
    if (
      comment !== undefined &&
      ask.kind === "ask" &&
      comment.kind === "comment" &&
      comment.payload.ask === true &&
      ask.position === comment.position + 1 &&
      ask.user_id === comment.user_id &&
      ask.session_id === comment.session_id &&
      typeof question === "string" &&
      typeof text === "string" &&
      text.trim().startsWith(question)
    )
      asks.set(comment.id, ask);
  }
  return asks;
}

/** The loaded comment that raised the ask at *askPosition*, which the timeline shows in its place. */
export function askComment(
  events: readonly TicketEvent[],
  askPosition: number,
): TicketEvent | undefined {
  const asks = askingComments(events);
  return events.find((event) => asks.get(event.id)?.position === askPosition);
}

/** The whole text of the comment that raised the ask at *askPosition*, once it has loaded. */
export function askCommentText(events: readonly TicketEvent[], askPosition: number): string | null {
  const text = askComment(events, askPosition)?.payload.text;
  return typeof text === "string" ? text.trim() : null;
}

/** The text an entry shows under its summary: a comment, an update or a question. */
export function eventBody(event: TicketEvent): string | null {
  const { payload } = event;
  if (
    (event.kind === "comment" || event.kind === "execution") &&
    typeof payload.text === "string"
  ) {
    return payload.text;
  }
  if (event.kind === "ask" && typeof payload.question === "string") return payload.question;
  return null;
}

/** "Final update" for an agent's closing summary, "Work update" for its progress reports. */
export function eventTag(event: TicketEvent): string | null {
  if (event.payload.final === true) return "Final update";
  if (event.kind === "execution") return "Work update";
  return null;
}

function isLabel(value: unknown): value is TicketLabel {
  if (typeof value !== "object" || value === null) return false;
  const { key, value: labelValue } = value as Record<string, unknown>;
  return typeof key === "string" && typeof labelValue === "string";
}

/** The labels an entry recorded: all of them on filing, the new set on a label change. */
function recordedLabels(event: TicketEvent): TicketLabel[] | undefined {
  const { changes } = event.payload;
  const raw =
    event.kind === "created"
      ? event.payload.labels
      : typeof changes === "object" && changes !== null
        ? (changes as Record<string, unknown>).labels
        : undefined;
  return Array.isArray(raw) ? raw.filter(isLabel) : undefined;
}

/**
 * Each label change's labels before it, by entry id, from the latest earlier entry that
 * recorded them. A change with no such entry among *events* isn't in the map.
 */
export function labelsBeforeChanges(events: readonly TicketEvent[]): Map<string, TicketLabel[]> {
  const before = new Map<string, TicketLabel[]>();
  let known: TicketLabel[] | undefined;
  for (const event of events) {
    const recorded = recordedLabels(event);
    if (recorded === undefined) continue;
    if (event.kind !== "created" && known !== undefined) before.set(event.id, known);
    known = recorded;
  }
  return before;
}

/** How an ask ended: a comment answered it, a sign-off settled it, or someone cleared it. */
function askEnded(clearedBy: unknown): string {
  if (clearedBy === "comment") return "answered the ask";
  return typeof clearedBy === "string" ? "settled the ask" : "cleared the ask";
}

/**
 * What a label change did, in phrases: "assigned it to Engineer", "added kind: fix".
 * The ask's own label reads as the ask, which its own entry words; *clearedBy* says what
 * ended one.
 */
export function labelChanges(
  before: readonly TicketLabel[],
  after: readonly TicketLabel[],
  clearedBy?: unknown,
) {
  const phrases: string[] = [];
  const earlier = new Map(before.map((label) => [label.key, label]));
  const later = new Map(after.map((label) => [label.key, label]));
  for (const label of after) {
    const previous = earlier.get(label.key);
    if (previous?.value === label.value) continue;
    if (label.key === NEEDS_HUMAN_LABEL) phrases.push("raised an ask");
    else if (label.key === ASSIGNEE_LABEL) phrases.push(`assigned it to ${label.value}`);
    else if (previous === undefined) phrases.push(`added ${labelText(label)}`);
    else phrases.push(`set ${labelText(label)}`);
  }
  for (const label of before) {
    if (later.has(label.key)) continue;
    if (label.key === NEEDS_HUMAN_LABEL) phrases.push(askEnded(clearedBy));
    else phrases.push(label.key === ASSIGNEE_LABEL ? "unassigned it" : `removed ${label.key}`);
  }
  return phrases;
}

function joined(phrases: readonly string[]): string {
  if (phrases.length <= 1) return phrases.join("");
  return `${phrases.slice(0, -1).join(", ")} and ${phrases.at(-1)}`;
}

/**
 * What an activity entry did, in a few words. *labelsBefore* are the labels before a
 * label change, when an earlier entry recorded them; without them the change lists the
 * labels it left.
 */
export function eventSummary(event: TicketEvent, labelsBefore?: readonly TicketLabel[]): string {
  const { payload } = event;
  switch (event.kind) {
    case "ticket_approval":
      return `${payload.approved ? "approved" : "withdrew approval for"} “${payload.name}”`;
    case "created":
      return "filed the ticket";
    case "comment":
      return payload.audience === "agents" ? "left a note for agents" : "commented";
    case "execution":
      return "posted an update";
    case "output":
      return payload.type === "pull_request" ? "linked a pull request" : "added output";
    case "ask":
      return payload.reason === "question" ? "asked a question" : "asked for a person";
    case "updated": {
      const changes = (typeof payload.changes === "object" && payload.changes) || {};
      const fields = changes as Record<string, unknown>;
      const phrases: string[] = [];
      const stage = payload.stage as { name?: unknown } | undefined;
      const previous = payload.previous_stage as { name?: unknown } | undefined;
      if (typeof stage?.name === "string") {
        phrases.push(
          typeof previous?.name === "string"
            ? `moved it from ${previous.name} to ${stage.name}`
            : `moved it to ${stage.name}`,
        );
      }
      if (typeof fields.title === "string") phrases.push(`renamed it to “${fields.title}”`);
      if ("description" in fields) phrases.push("edited the description");
      const labels = recordedLabels(event);
      const { cleared_by: clearedBy } = payload;
      if (labels !== undefined && labelsBefore !== undefined) {
        phrases.push(...labelChanges(labelsBefore, labels, clearedBy));
      } else if (labels !== undefined && clearedBy === "comment") {
        // A comment that answers an ask changes nothing but the ask's own label.
        phrases.push(askEnded(clearedBy));
      } else if (labels !== undefined) {
        // The ask's label goes by name; its question is the ask entry's to show.
        const shown = labels.map((label) =>
          label.key === NEEDS_HUMAN_LABEL ? label.key : labelText(label),
        );
        phrases.push(
          shown.length > 0 ? `set the labels to ${shown.join(", ")}` : "cleared the labels",
        );
        if (clearedBy !== undefined) phrases.push(askEnded(clearedBy));
      }
      if ("related_ids" in fields) phrases.push("changed the related tickets");
      return phrases.length > 0 ? joined(phrases) : "updated the ticket";
    }
    default:
      return `added ${event.kind}`;
  }
}
