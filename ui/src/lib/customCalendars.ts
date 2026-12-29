/**
 * CustomCalendars script.
 * Provides implementation and supporting behavior for the project.
 */
import type { CustomCalendar } from "../types/protocol";  // Imports implementation dependencies

const STORAGE_KEY = "sd-calendar-custom-calendars";

type CalendarStorage = Pick<Storage, "getItem" | "setItem" | "removeItem">;

/**

 * Describe what isCustomCalendar function does.

 */

function isCustomCalendar(value: unknown): value is CustomCalendar {
  return typeof value === "object"
    && value !== null
    && !Array.isArray(value)
    && "id" in value
    && typeof value.id === "string"
    && "name" in value
    && typeof value.name === "string"
    && "color" in value
    && typeof value.color === "string"
    && "visibility" in value
    && (value.visibility === "private" || value.visibility === "public")
    && "visible" in value
    && typeof value.visible === "boolean";
}

/**

 * Describe what parseCustomCalendars function does.

 */

function parseCustomCalendars(serialized: string): CustomCalendar[] {
  let parsed: unknown;
  try {
    parsed = JSON.parse(serialized);
  } catch (error) {
    if (error instanceof SyntaxError) return [];
    throw error;
  }
  return Array.isArray(parsed) ? parsed.filter(isCustomCalendar) : [];
}

/**

 * Describe what loadCustomCalendars function does.

 */

export function loadCustomCalendars(user: string, storage: CalendarStorage = localStorage) {
  const userKey = `${STORAGE_KEY}:${user}`;
  const userCalendars = storage.getItem(userKey);
  const legacyCalendars = storage.getItem(STORAGE_KEY);
  if (userCalendars !== null) {
    if (legacyCalendars !== null) storage.removeItem(STORAGE_KEY);
    return parseCustomCalendars(userCalendars);
  }
  if (legacyCalendars === null) return [];

  const calendars = parseCustomCalendars(legacyCalendars);
  storage.setItem(userKey, JSON.stringify(calendars));
  storage.removeItem(STORAGE_KEY);
  return calendars;
}

/**

 * Describe what saveCustomCalendars function does.

 */

export function saveCustomCalendars(
  user: string,
  calendars: CustomCalendar[],
  storage: CalendarStorage = localStorage
) {
  storage.setItem(`${STORAGE_KEY}:${user}`, JSON.stringify(calendars));
  storage.removeItem(STORAGE_KEY);
}
