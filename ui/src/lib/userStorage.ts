/**
 * UserStorage script.
 * Provides implementation and supporting behavior for the project.
 */
type UserStorage = Pick<Storage, "getItem" | "key" | "length" | "removeItem" | "setItem">;

const USER_DATA_PREFIXES = [
  "sd-calendar-custom-calendars:",
  "sd-calendar-events:",
  "sd-calendar-shares:",
  "sd-calendar-last-opened:"
];
const LEGACY_CUSTOM_CALENDARS_KEY = "sd-calendar-custom-calendars";
const OUTBOX_KEY = "sd-calendar-outbox";
const DEVICE_KEYS_KEY = "sd-calendar-device-keys";
const CURSOR_PREFIX = "sd-calendar-sync-cursor:";
const SESSION_KEY = "sd-calendar-session";

/**

 * Describe what clearUserLocalData function does.

 */

export function clearUserLocalData(user: string, storage: UserStorage = localStorage) {
  for (const prefix of USER_DATA_PREFIXES) {
    storage.removeItem(`${prefix}${user}`);
  }
  storage.removeItem(LEGACY_CUSTOM_CALENDARS_KEY);

  const encodedUser = encodeURIComponent(user);
  const cursorSuffix = `:${encodedUser}`;
  for (let index = storage.length - 1; index >= 0; index -= 1) {
    const key = storage.key(index);
    if (key?.startsWith(CURSOR_PREFIX) && key.endsWith(cursorSuffix)) {
      storage.removeItem(key);
    }
  }

  const rawOutbox = storage.getItem(OUTBOX_KEY);
  if (rawOutbox !== null) {
    try {
      const parsed: unknown = JSON.parse(rawOutbox);
      if (Array.isArray(parsed)) {
        const remaining = parsed.filter((item) =>
          typeof item !== "object"
          || item === null
          || !("envelope" in item)
          || typeof item.envelope !== "object"
          || item.envelope === null
          || !("sender_id" in item.envelope)
          || item.envelope.sender_id !== user
        );
        storage.setItem(OUTBOX_KEY, JSON.stringify(remaining));
      } else {
        storage.removeItem(OUTBOX_KEY);
      }
    } catch (error) {
      if (!(error instanceof SyntaxError)) throw error;
      storage.removeItem(OUTBOX_KEY);
    }
  }

  const rawDeviceKeys = storage.getItem(DEVICE_KEYS_KEY);
  if (rawDeviceKeys !== null) {
    try {
      const parsed: unknown = JSON.parse(rawDeviceKeys);
      if (typeof parsed === "object" && parsed !== null && !Array.isArray(parsed)) {
        delete (parsed as Record<string, unknown>)[user];
        storage.setItem(DEVICE_KEYS_KEY, JSON.stringify(parsed));
      } else {
        storage.removeItem(DEVICE_KEYS_KEY);
      }
    } catch (error) {
      if (!(error instanceof SyntaxError)) throw error;
      storage.removeItem(DEVICE_KEYS_KEY);
    }
  }

  const rawSession = storage.getItem(SESSION_KEY);
  if (rawSession !== null) {
    try {
      const parsed: unknown = JSON.parse(rawSession);
      if (
        typeof parsed === "object"
        && parsed !== null
        && "user_id" in parsed
        && parsed.user_id === user
      ) {
        storage.removeItem(SESSION_KEY);
      }
    } catch (error) {
      if (!(error instanceof SyntaxError)) throw error;
      storage.removeItem(SESSION_KEY);
    }
  }
}
