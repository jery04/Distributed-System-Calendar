/**
 * Outbox script.
 * Provides implementation and supporting behavior for the project.
 */
import type { Envelope, SyncEntry } from "../types/protocol";  // Imports implementation dependencies

export type OutboxStatus = "PENDING" | "SENT" | "STALE" | "409 Conflict" | "503 Retry" | "Rejected";

export interface OutboxItem {
  envelope: Envelope;
  state: OutboxStatus;
  attempts: number;
  error?: string;
  updatedAt: string;
}

const OUTBOX_KEY = "sd-calendar-outbox";
const CURSOR_PREFIX = "sd-calendar-sync-cursor";
const MAX_SENT_ITEMS = 200;

/**

 * Describe what cursorKey function does.

 */

function cursorKey(deployment: string, user: string): string {
  return `${CURSOR_PREFIX}:${encodeURIComponent(deployment)}:${encodeURIComponent(user)}`;
}

/**

 * Describe what getOutbox function does.

 */

export function getOutbox(): OutboxItem[] {
  const raw = localStorage.getItem(OUTBOX_KEY);
  if (!raw) return [];
  try {
    const parsed: unknown = JSON.parse(raw);
    if (!Array.isArray(parsed)) return [];
    return parsed.filter(
      (item): item is OutboxItem =>
        typeof item === "object" &&
        item !== null &&
        typeof (item as OutboxItem).envelope?.msg_id === "string"
    );
  } catch {
    // A corrupt value must not white-screen the app; drop it and start fresh.
    return [];
  }
}

/**

 * Describe what enqueue function does.

 */

export function enqueue(envelope: Envelope) {
  const items = getOutbox();
  if (!items.some((item) => item.envelope.msg_id === envelope.msg_id)) {
    items.push({
      envelope,
      state: "PENDING",
      attempts: 0,
      updatedAt: new Date().toISOString()
    });
  }
  localStorage.setItem(OUTBOX_KEY, JSON.stringify(items));
}

/**

 * Describe what updateOutbox function does.

 */

export function updateOutbox(msgId: string, patch: Partial<OutboxItem>) {
  const items = capSentItems(getOutbox().map((item) =>
    item.envelope.msg_id === msgId
      ? { ...item, ...patch, updatedAt: new Date().toISOString() }
      : item
  ));
  localStorage.setItem(OUTBOX_KEY, JSON.stringify(items));
}

/**

 * Describe what capSentItems function does.

 */

function capSentItems(items: OutboxItem[]): OutboxItem[] {
  const sent = items.filter((item) => item.state === "SENT");
  if (sent.length <= MAX_SENT_ITEMS) return items;
  const keep = new Set(
    [...sent]
      .sort((left, right) =>
        String(left.updatedAt ?? "").localeCompare(String(right.updatedAt ?? ""))
      )
      .slice(-MAX_SENT_ITEMS)
      .map((item) => item.envelope.msg_id)
  );
  return items.filter(
    (item) => item.state !== "SENT" || keep.has(item.envelope.msg_id)
  );
}

/**

 * Describe what getCursor function does.

 */

export function getCursor(deployment: string, user: string): number {
  const stored = Number(
    localStorage.getItem(cursorKey(deployment, user)) ?? "0"
  );
  return Number.isInteger(stored) && stored >= 0 ? stored : 0;
}

/**

 * Describe what advanceCursor function does.

 */

export function advanceCursor(
  entries: SyncEntry[],
  next: number,
  deployment: string,
  user: string
): number {
  let cursor = getCursor(deployment, user);
  if (!Number.isInteger(next) || next < cursor) throw new Error("Invalid sync cursor");
  if (entries.some((entry) => entry.index <= cursor || entry.index > next)) {
    throw new Error("Sync entry is outside the reconciled cursor range");
  }
  cursor = next;
  localStorage.setItem(cursorKey(deployment, user), String(cursor));
  return cursor;
}
