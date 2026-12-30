/**
 * App script.
 * Provides implementation and supporting behavior for the project.
 */
import { useCallback, useEffect, useMemo, useRef, useState } from "react";  // Imports implementation dependencies
import { TopBar } from "./components/TopBar";  // Imports implementation dependencies
import { Sidebar } from "./components/Sidebar";  // Imports implementation dependencies
import { CalendarGrid } from "./components/CalendarGrid";  // Imports implementation dependencies
import { EventModal } from "./components/EventModal";  // Imports implementation dependencies
import { AuthScreen } from "./components/AuthScreen";  // Imports implementation dependencies
import type { CalendarShare, CalendarShareInvitation, CalendarSharePermission, CustomCalendar, MaskedSharedEvent, SharedCalendarId } from "./types/protocol";  // Imports implementation dependencies
import { EventDetailModal } from "./components/EventDetailModal";  // Imports implementation dependencies
import { DistributedInspector } from "./components/DistributedInspector";  // Imports implementation dependencies
import { ulid } from "./lib/canonical";  // Imports implementation dependencies
import { devicePublicKeyFor, ensureDeviceKeys, keyIdFor, signEnvelope } from "./lib/crypto";  // Imports implementation dependencies
import { getCursor, getOutbox, advanceCursor, enqueue, updateOutbox } from "./lib/outbox";  // Imports implementation dependencies
import { applyCommand, availability, getStatus, registerDeviceKey, searchUsers, sync as syncServer, validateSession, validateUser, ApiError } from "./lib/api";  // Imports implementation dependencies
import { eventCalendarPermission, isEventCalendarVisible, isEventVisibleToUser, maskDeclinedSharedEvent } from "./lib/calendars";  // Imports implementation dependencies
import { clearUserLocalData } from "./lib/userStorage";  // Imports implementation dependencies
import { getSharedCalendarColors } from "./lib/sharedCalendarColors";  // Imports implementation dependencies
import { loadCustomCalendars, saveCustomCalendars } from "./lib/customCalendars";  // Imports implementation dependencies
import type { AuthSession } from "./lib/api";  // Imports implementation dependencies
import type { Envelope, EnvelopeType, GroupEvent, SyncEntry } from "./types/protocol";  // Imports implementation dependencies

const EVENTS_KEY = "sd-calendar-events";
const SHARES_KEY = "sd-calendar-shares";
const SESSION_KEY = "sd-calendar-session";
const LAST_OPENED_KEY = "sd-calendar-last-opened";

/**

 * Describe what formatLastOpened function does.

 */

function formatLastOpened(value: Date): string {
  const day = String(value.getDate()).padStart(2, "0");
  const month = String(value.getMonth() + 1).padStart(2, "0");
  const year = value.getFullYear();
  const hours = String(value.getHours()).padStart(2, "0");
  const minutes = String(value.getMinutes()).padStart(2, "0");
  return `${day}/${month}/${year} · ${hours}:${minutes}`;
}

/**

 * Describe what loadLastLogin function does.

 */

function loadLastLogin(user: string): string | null {
  const stored = localStorage.getItem(`${LAST_OPENED_KEY}:${user}`);
  if (!stored) return null;
  const date = new Date(stored);
  return Number.isNaN(date.getTime()) ? null : formatLastOpened(date);
}

/**

 * Describe what isStoredEvent function does.

 */

function isStoredEvent(value: unknown): value is GroupEvent {
  if (typeof value !== "object" || value === null) return false;
  const event = value as Partial<GroupEvent>;
  const payloadKind = typeof event.payload === "object" && event.payload !== null
    ? event.payload.kind
    : undefined;
  const kind = event.kind === "personal" || event.kind === "group"
    ? event.kind
    : payloadKind;
  return (
    typeof event.uid === "string" &&
    typeof event.organizer === "string" &&
    (kind === "personal" || kind === "group") &&
    Array.isArray(event.participants) &&
    typeof event.payload === "object" &&
    event.payload !== null
  );
}

function normalizeEventKind(event: GroupEvent): GroupEvent {
  if (event.kind === "personal" || event.kind === "group") return event;
  const payloadKind = event.payload.kind;
  return { ...event, kind: payloadKind === "group" ? "group" : "personal" };
}

/**

 * Describe what isMaskedSharedEvent function does.

 */

function isMaskedSharedEvent(event: GroupEvent | MaskedSharedEvent): event is MaskedSharedEvent {
  return "masked" in event && event.masked === true;
}

/**

 * Describe what loadStoredEvents function does.

 */

function loadStoredEvents(user: string): GroupEvent[] {
  try {
    const parsed: unknown = JSON.parse(localStorage.getItem(`${EVENTS_KEY}:${user}`) ?? "[]");
    return Array.isArray(parsed) ? parsed.filter(isStoredEvent).map(normalizeEventKind) : [];
  } catch {
    // A corrupt value must not white-screen the app; drop it and start fresh.
    return [];
  }
}

/**

 * Describe what isStoredShare function does.

 */

function isStoredShare(value: unknown): value is CalendarShare {
  if (typeof value !== "object" || value === null) return false;
  const share = value as Partial<CalendarShare>;
  const permissions = share.permissions;
  const validPermissions = permissions === undefined || (
    typeof permissions === "object"
    && permissions !== null
    && !Array.isArray(permissions)
    && Object.values(permissions).every((permission) =>
      permission === "freebusy" || permission === "details" || permission === "edit"
    )
  );
  const validPendingUsers = share.pending_users === undefined || (
    Array.isArray(share.pending_users)
    && share.pending_users.every((candidate) => typeof candidate === "string")
  );
  return (
    typeof share.owner === "string" &&
    typeof share.calendar === "string" &&
    Array.isArray(share.users) &&
    share.users.every((candidate) => typeof candidate === "string") &&
    validPendingUsers &&
    validPermissions &&
    (share.permission === undefined ||
      share.permission === "freebusy" ||
      share.permission === "details" ||
      share.permission === "edit")
  );
}

/**

 * Describe what loadStoredShares function does.

 */

function loadStoredShares(user: string): CalendarShare[] {
  try {
    const parsed: unknown = JSON.parse(localStorage.getItem(`${SHARES_KEY}:${user}`) ?? "[]");
    return Array.isArray(parsed) ? parsed.filter(isStoredShare) : [];
  } catch {
    return [];
  }
}

/**

 * Describe what App function does.

 */

export default function App() {
  const [session, setSession] = useState<AuthSession | null>(() => {
    try {
      return JSON.parse(localStorage.getItem(SESSION_KEY) ?? "null");
    } catch {
      return null;
    }
  });
  const [checkingSession, setCheckingSession] = useState(Boolean(session));
  const [lastLogin, setLastLogin] = useState<string | null>(null);
  const handlingNewLogin = useRef(false);

  useEffect(() => {
    if (!session) {
      setLastLogin(null);
      return;
    }
    if (handlingNewLogin.current) {
      handlingNewLogin.current = false;
      return;
    }
    setLastLogin(loadLastLogin(session.user_id));
  }, [session]);

  useEffect(() => {
    if (!session) {
      setCheckingSession(false);
      return;
    }
    let active = true;
    setCheckingSession(true);
    validateSession(session.access_token)
      .then((userId) => {
        if (active && userId !== session.user_id) {
          clearUserLocalData(session.user_id);
          setSession(null);
        }
      })
      .catch((error: unknown) => {
        if (
          active
          && error instanceof ApiError
          && (error.status === 401 || error.status === 403)
        ) {
          clearUserLocalData(session.user_id);
          setSession(null);
        }
      })
      .finally(() => {
        if (active) setCheckingSession(false);
      });
    return () => { active = false; };
  }, [session?.access_token, session?.user_id]);

  if (checkingSession) {
    return <main className="auth-screen"><p className="auth-loading">Comprobando sesión...</p></main>;
  }
  if (!session) {
    return (
      <AuthScreen onAuthenticated={(nextSession) => {
        const previousLogin = loadLastLogin(nextSession.user_id);
        const loginAt = new Date();
        handlingNewLogin.current = true;
        setLastLogin(previousLogin ?? formatLastOpened(loginAt));
        localStorage.setItem(`${LAST_OPENED_KEY}:${nextSession.user_id}`, loginAt.toISOString());
        localStorage.setItem(SESSION_KEY, JSON.stringify(nextSession));
        setSession(nextSession);
      }} />
    );
  }
  return (
    <CalendarApp
      key={session.user_id}
      user={session.user_id}
      token={session.access_token}
      lastLogin={lastLogin}
      onLogout={() => {
        localStorage.removeItem(SESSION_KEY);
        setSession(null);
      }}
    />
  );
}

interface CalendarAppProps {
  user: string;
  token: string;
  lastLogin: string | null;
  onLogout: () => void;
}

/**

 * Describe what CalendarApp function does.

 */

function CalendarApp({ user, token, lastLogin, onLogout }: CalendarAppProps) {
  const loadedEventsUser = useRef(user);
  const loadedSharesUser = useRef(user);
  const activeUser = useRef(user);
  const [group] = useState("grupo-core");
  const [deployment] = useState("local");
  const [date, setDate] = useState(() => new Date());
  const [view, setView] = useState<"Día" | "Semana" | "Mes" | "Año" | "Agenda">("Semana");
  const [navDirection, setNavDirection] = useState<"next" | "prev">("next");
  const [online, setOnline] = useState(false);
  const [createOpen, setCreateOpen] = useState(false);
  const [createMode, setCreateMode] = useState<"personal" | "group">("personal");
  const [editingEvent, setEditingEvent] = useState<GroupEvent | null>(null);
  const [createRange, setCreateRange] = useState<{ start: string; end: string } | null>(null);
  const [detailEvent, setDetailEvent] = useState<GroupEvent | null>(null);
  const [showCancelled, setShowCancelled] = useState(false);
  const [busyUsers, setBusyUsers] = useState<string[]>([]);
  const [personalVisible, setPersonalVisible] = useState(true);
  const [groupVisible, setGroupVisible] = useState(true);
  const [availabilityMap, setAvailabilityMap] = useState<Record<string, "busy" | "available">>({});
  const [events, setEvents] = useState<GroupEvent[]>(() => loadStoredEvents(user));
  const [calendarShares, setCalendarShares] = useState<CalendarShare[]>(() => loadStoredShares(user));
  const [calendarInvitations, setCalendarInvitations] = useState<CalendarShareInvitation[]>([]);
  const [customCalendars, setCustomCalendars] = useState<CustomCalendar[]>(() => loadCustomCalendars(user));
  const [outbox, setOutbox] = useState(getOutbox());
  const [cursor, setCursor] = useState(() => getCursor(deployment, user));
  const [entries, setEntries] = useState<SyncEntry[]>([]);
  const [syncError, setSyncError] = useState("");
  const [inspectorOpen, setInspectorOpen] = useState(false);
  const [sidebarOpen, setSidebarOpen] = useState(true);
  const [theme, setTheme] = useState<"dark" | "light">(
    () => (localStorage.getItem("sd-calendar-theme") as "dark" | "light") ?? "dark"
  );
  const [statusIndex, setStatusIndex] = useState(0);
  const [attendance, setAttendance] = useState<Record<string, Record<string, string>>>({});
  const [counters, setCounters] = useState<Record<string, Record<string, { proposed_start?: string; proposed_end?: string }>>>({});
  const syncRunning = useRef(false);
  const registeredDeviceKey = useRef("");

  const friendUsers = useMemo(
    () => Array.from(new Set(calendarShares
      .filter((share) => share.owner !== user && share.users.includes(user))
      .map((share) => share.owner))),
    [calendarShares, user]
  );
  const selectedFriendUsers = useMemo(
    () => busyUsers.filter((candidate) => friendUsers.includes(candidate)),
    [busyUsers, friendUsers]
  );
  const personalEvents = useMemo(() => events.filter((event) => event.kind === "personal"), [events]);
  const accessibleEvents = useMemo(
    () => events
      .map((event) => maskDeclinedSharedEvent(
        event,
        user,
        selectedFriendUsers,
        calendarShares,
        attendance
      ))
      .filter((event) =>
        isEventVisibleToUser(event, user, selectedFriendUsers, calendarShares, attendance)
      ),
    [events, user, selectedFriendUsers, calendarShares, attendance]
  );
  const searchableEvents = useMemo(
    () => events
      .map((event) => maskDeclinedSharedEvent(
        event,
        user,
        friendUsers,
        calendarShares,
        attendance
      ))
      .filter((event) =>
        isEventVisibleToUser(event, user, friendUsers, calendarShares, attendance)
      ),
    [events, user, friendUsers, calendarShares, attendance]
  );
  const visibleEvents = useMemo(
    () => accessibleEvents.filter((event) =>
      isEventCalendarVisible(event, customCalendars, personalVisible, groupVisible, user)
    ),
    [accessibleEvents, customCalendars, personalVisible, groupVisible, user]
  );
  const pendingInvitationUids = useMemo(
    () => new Set(accessibleEvents
      .filter((event) => {
        const response = attendance[event.uid]?.[user];
        return event.kind === "group"
          && event.organizer !== user
          && event.participants.includes(user)
          && event.state !== "CANCELLED"
          && event.state !== "EXPIRED"
          && (!response || response === "NEEDS_ACTION");
      })
      .map((event) => event.uid)),
    [accessibleEvents, attendance, user]
  );
  const acceptedInvitationUids = useMemo(
    () => new Set(accessibleEvents
      .filter((event) => {
        const response = attendance[event.uid]?.[user];
        return event.kind === "group"
          && event.organizer !== user
          && event.participants.includes(user)
          && Boolean(response?.endsWith("ACCEPTED"));
      })
      .map((event) => event.uid)),
    [accessibleEvents, attendance, user]
  );
  const currentDetailEvent = detailEvent
    ? accessibleEvents.find((event) => event.uid === detailEvent.uid)
      ?? searchableEvents.find((event) => event.uid === detailEvent.uid)
      ?? events.find((event) => event.uid === detailEvent.uid)
      ?? detailEvent
    : null;
  const shareUsers = useMemo(
    () => Array.from(new Set([
      ...friendUsers,
      ...Object.keys(availabilityMap),
      ...events.flatMap((event) => [event.organizer, ...event.participants])
    ])).filter((candidate) => candidate !== user),
    [availabilityMap, events, friendUsers, user]
  );
  const sharedCalendarColors = useMemo(
    () => getSharedCalendarColors(shareUsers, user),
    [shareUsers, user]
  );

  useEffect(() => {
    document.documentElement.dataset.theme = theme;
    localStorage.setItem("sd-calendar-theme", theme);
  }, [theme]);

  useEffect(() => {
    setBusyUsers((current) => current.filter((candidate) => friendUsers.includes(candidate)));
  }, [friendUsers]);

  useEffect(() => {
    if (loadedEventsUser.current === user) {
      localStorage.setItem(`${EVENTS_KEY}:${user}`, JSON.stringify(events));
    }
  }, [events, user]);

  useEffect(() => {
    if (loadedSharesUser.current === user) {
      localStorage.setItem(`${SHARES_KEY}:${user}`, JSON.stringify(calendarShares));
    }
  }, [calendarShares, user]);

  useEffect(() => {
    saveCustomCalendars(user, customCalendars);
  }, [customCalendars, user]);

  useEffect(() => {
    ensureDeviceKeys(user);
    let active = true;
    const refresh = async () => {
      if (!navigator.onLine) {
        if (active) setOnline(false);
        return;
      }
      try {
        if (!token) {
          if (active) setOnline(false);
          return;
        }
        const status = await getStatus(token);
        if (active && activeUser.current === user) {
          setOnline(true);
          setStatusIndex(status.status.applied_index ?? 0);
        }
      } catch {
        if (active && activeUser.current === user) setOnline(false);
      }
    };
    const handleOffline = () => setOnline(false);
    const handleOnline = () => { void refresh(); };
    window.addEventListener("offline", handleOffline);
    window.addEventListener("online", handleOnline);
    refresh();
    const timer = window.setInterval(refresh, 5000);
    return () => {
      active = false;
      window.removeEventListener("offline", handleOffline);
      window.removeEventListener("online", handleOnline);
      window.clearInterval(timer);
    };
  }, [token, user]);

  useEffect(() => {
    let active = true;
    const loadAvailability = async () => {
      try {
        if (!token) {
          if (active && activeUser.current === user) setAvailabilityMap({});
          return;
        }
        if (selectedFriendUsers.length === 0) {
          if (active && activeUser.current === user) setAvailabilityMap({});
          return;
        }
        const start = new Date(date.getFullYear(), date.getMonth(), date.getDate());
        const end = new Date(start);
        end.setDate(end.getDate() + 1);
        const result = await availability(
          selectedFriendUsers,
          token,
          start.toISOString(),
          end.toISOString()
        );
        if (active && activeUser.current === user) setAvailabilityMap(result.users);
      } catch {
        // The UI remains usable from the local projection.
      }
    };
    loadAvailability();
    return () => { active = false; };
  }, [selectedFriendUsers, token, date, statusIndex, user]);

  const checkAvailability = useCallback(async (
    users: string[],
    start: string,
    end: string,
    excludeUid?: string
  ) => {
    if (!token) throw new Error("Configura el token Bearer de este usuario");
    const result = await availability(users, token, start, end, excludeUid);
    return result.users;
  }, [token]);

  const checkParticipant = useCallback((participant: string) => {
    if (!token) throw new Error("Inicia sesión para verificar participantes.");
    return validateUser(participant, token);
  }, [token]);

  const searchRegisteredUsers = useCallback((query: string) => {
    if (!token) throw new Error("Inicia sesión para buscar usuarios.");
    return searchUsers(query, token);
  }, [token]);

  const title = date.toLocaleDateString("es", { month: "long", year: "numeric" });

  const openCreate = (mode: "personal" | "group" = "personal") => {
    setEditingEvent(null);
    setCreateMode(mode);
    setCreateRange(null);
    setCreateOpen(true);
  };

  const saveCalendarShare = async (
    calendar: SharedCalendarId,
    users: string[],
    permissions: Record<string, CalendarSharePermission>
  ) => {
    const normalizedPermissions = Object.fromEntries(users.map((recipient) => [
      recipient,
      permissions[recipient] ?? "details"
    ]));
    const existing = calendarShares.find((share) => share.owner === user && share.calendar === calendar);
    const acceptedUsers = (existing?.users ?? []).filter((recipient) => users.includes(recipient));
    const updatedShare: CalendarShare | null = users.length
      ? {
          owner: user,
          calendar,
          users: acceptedUsers,
          pending_users: users.filter((recipient) => !acceptedUsers.includes(recipient)),
          permissions: normalizedPermissions
        }
      : null;
    localStorage.setItem(
      `${SHARES_KEY}:${user}`,
      JSON.stringify(
        updatedShare
          ? [
              ...calendarShares.filter((share) => share.owner !== user || share.calendar !== calendar),
              updatedShare
            ]
          : calendarShares.filter((share) => share.owner !== user || share.calendar !== calendar)
      )
    );
    setCalendarShares((current) => {
      const withoutCurrent = current.filter(
        (share) => share.owner !== user || share.calendar !== calendar
      );
      return updatedShare
        ? [...withoutCurrent, updatedShare]
        : withoutCurrent;
    });
    const envelope = await buildEnvelope("SHARE_CALENDAR", `${user}:calendar:${calendar}`, 1, {
      calendar,
      users,
      permissions
    });
    await queueEnvelope(envelope);
  };

  const addCustomCalendar = (calendar: { name: string; color: string }) => {
    setCustomCalendars((current) => [
      ...current,
      {
        id: ulid(),
        name: calendar.name,
        color: calendar.color,
        visibility: "private",
        visible: true
      }
    ]);
  };

  const toggleCustomCalendar = (id: string) => {
    setCustomCalendars((current) =>
      current.map((calendar) =>
        calendar.id === id ? { ...calendar, visible: !calendar.visible } : calendar
      )
    );
  };

  const deleteCustomCalendar = (id: string) => {
    setCustomCalendars((current) => current.filter((calendar) => calendar.id !== id));
    const calendarShare = calendarShares.find(
      (share) => share.owner === user && share.calendar === id
    );
    if (calendarShare) {
      void saveCalendarShare(id, [], {}).catch((error: unknown) => {
        setSyncError(error instanceof Error ? error.message : String(error));
      });
    }
  };

  const buildEnvelope = (type: EnvelopeType, uid: string, sequence: number, payload: Record<string, unknown>): Promise<Envelope> =>
    signEnvelope({
      deployment_id: deployment,
      group_id: group,
      msg_id: ulid(),
      type,
      uid,
      sequence,
      seen_sequence: cursor,
      sender_id: user,
      key_id: keyIdFor(user),
      client_sent_at: new Date().toISOString(),
      payload
    });

  const syncNow = async () => {
    if (syncRunning.current) return;
    setOutbox(getOutbox());
    if (!navigator.onLine) {
      setOnline(false);
      return;
    }
    if (!token) {
      setOnline(false);
      setSyncError("Inicia sesión para conectar con el backend.");
      return;
    }
    syncRunning.current = true;
    try {
      const keyId = keyIdFor(user);
      const registrationKey = `${token}:${keyId}`;
      if (registeredDeviceKey.current !== registrationKey) {
        await registerDeviceKey(token, keyId, devicePublicKeyFor(user));
        registeredDeviceKey.current = registrationKey;
      }
      // A transient failure must stop the queue for that event: sending a
      // later command first would break the per-event sequence and the server
      // would reject it as a sequence gap. Other events can still progress.
      const blockedEvents = new Set<string>();
      for (const item of getOutbox()) {
        if (item.state !== "PENDING" && item.state !== "503 Retry") continue;
        if (item.envelope.sender_id !== user) continue;
        if (blockedEvents.has(item.envelope.uid)) continue;
        try {
          const response = await applyCommand(item.envelope, token);
          if (response.code === 200) {
            updateOutbox(item.envelope.msg_id, { state: "SENT", error: undefined });
          } else if (response.code === 409) {
            const reason = String(response.result?.reason ?? "");
            if (reason === "stale_sequence" || response.result?.stale === true) {
              updateOutbox(item.envelope.msg_id, {
                state: "STALE",
                error: "La secuencia del evento cambió. Revisa el evento y vuelve a aplicar la edición."
              });
            } else {
              updateOutbox(item.envelope.msg_id, { state: "409 Conflict", error: reason });
            }
          } else if (response.code >= 500) {
            blockedEvents.add(item.envelope.uid);
            updateOutbox(item.envelope.msg_id, { state: "503 Retry", attempts: item.attempts + 1, error: String(response.result?.reason ?? response.detail?.reason ?? `HTTP ${response.code}`) });
          } else {
            updateOutbox(item.envelope.msg_id, { state: "Rejected", error: String(response.result?.reason ?? response.detail?.reason ?? `HTTP ${response.code}`) });
          }
        } catch (error) {
          blockedEvents.add(item.envelope.uid);
          updateOutbox(item.envelope.msg_id, {
            state: "503 Retry",
            attempts: item.attempts + 1,
            error: error instanceof Error ? error.message : String(error)
          });
        }
      }

      let since = getCursor(deployment, user);
      let page = await syncServer(token, since, 100, false);
      const allEntries: SyncEntry[] = [];
      let pages = 0;
      while (true) {
        allEntries.push(...page.entries);
        if (page.next < since) throw new Error("El cursor del servidor retrocedió.");
        if (page.next === since || page.next >= page.as_of) break;
        since = page.next;
        if (++pages >= 100) throw new Error("La sincronización superó el límite de páginas.");
        page = await syncServer(token, since, 100, false);
      }
      const snapshotPage = await syncServer(token, page.next, 1000, true);
      if (snapshotPage.next < page.next) throw new Error("El cursor del servidor retrocedió.");
      allEntries.push(...snapshotPage.entries);
      if (activeUser.current !== user) return;
      const next = advanceCursor(allEntries, snapshotPage.next, deployment, user);
      setCursor(next);
      setEntries(allEntries);
      const serverEvents = Object.values(snapshotPage.snapshot?.events ?? {}).map((event): GroupEvent =>
        isMaskedSharedEvent(event)
          ? {
              uid: event.uid,
              sequence: 0,
              state: "CONFIRMED",
              organizer: event.owner,
              kind: event.kind ?? "personal",
              participants: [],
              masked: true,
              maskedOwner: event.owner,
              maskedAvailability: event.availability,
              ...(event.is_private ? { maskedPrivate: true as const } : {}),
              ...(event.permission ? { maskedPermission: event.permission } : {}),
              ...(event.availability_hidden ? { availabilityHidden: true as const } : {}),
              payload: {
                start: event.start,
                end: event.end,
                ...(event.calendar_id ? { calendar_id: event.calendar_id } : {})
              }
            }
          : normalizeEventKind(event)
      );
      const serverAttendance = snapshotPage.snapshot?.attendance ?? {};
      const serverCounters = snapshotPage.snapshot?.counters ?? {};
      const pendingItems = getOutbox().filter((item) =>
        item.state === "PENDING" || item.state === "503 Retry"
      );
      const reconciledShares = [...(snapshotPage.snapshot?.calendar_shares ?? [])];
      for (const { envelope } of pendingItems.filter(({ envelope }) =>
        envelope.type === "SHARE_CALENDAR"
        && (envelope.sender_id === user
          || (Array.isArray(envelope.payload.users) && envelope.payload.users.includes(user)))
      )) {
        const calendar = String(envelope.payload.calendar ?? "");
        const users = Array.isArray(envelope.payload.users)
          ? envelope.payload.users.filter((candidate): candidate is string => typeof candidate === "string")
          : [];
        const rawPermissions = envelope.payload.permissions;
        const permissions = rawPermissions && typeof rawPermissions === "object" && !Array.isArray(rawPermissions)
          ? Object.fromEntries(Object.entries(rawPermissions).filter(([, permission]) =>
              permission === "freebusy" || permission === "details" || permission === "edit"
            )) as Record<string, CalendarSharePermission>
          : {};
        const legacyPermission = envelope.payload.permission;
        const resolvedPermissions = users.reduce<Record<string, CalendarSharePermission>>((result, recipient) => {
          result[recipient] = permissions[recipient]
            ?? (legacyPermission === "freebusy" || legacyPermission === "details" || legacyPermission === "edit"
              ? legacyPermission
              : "details");
          return result;
        }, {});
        const existing = reconciledShares.find(
          (share) => share.owner === envelope.sender_id && share.calendar === calendar
        );
        const acceptedUsers = (existing?.users ?? []).filter((recipient) => users.includes(recipient));
        const withoutCurrent = reconciledShares.filter(
          (share) => share.owner !== envelope.sender_id || share.calendar !== calendar
        );
        if (users.length) {
          withoutCurrent.push({
            owner: envelope.sender_id,
            calendar,
            users: acceptedUsers,
            pending_users: users.filter((recipient) => !acceptedUsers.includes(recipient)),
            permissions: resolvedPermissions
          });
        }
        reconciledShares.splice(0, reconciledShares.length, ...withoutCurrent);
      }
      const normalizedShares = reconciledShares.map((share) => {
        if (!share.permissions) return share;
        const recipients = [...share.users, ...(share.pending_users ?? [])];
        const permissions = Object.fromEntries(
          recipients
            .filter((recipient) => share.permissions?.[recipient])
            .map((recipient) => [recipient, share.permissions![recipient]])
        );
        return { ...share, permissions };
      });
      const pendingEvents: GroupEvent[] = pendingItems
        .filter((item) => item.envelope.type === "REQUEST")
        .map(({ envelope }): GroupEvent => {
          const payload = envelope.payload;
          const participants = Array.isArray(payload.participants)
            ? payload.participants.map((participant) =>
                typeof participant === "string"
                  ? participant
                  : String((participant as { user_id?: unknown }).user_id ?? "")
              ).filter(Boolean)
            : [];
          const kind: GroupEvent["kind"] = payload.kind === "personal" ? "personal" : "group";
          return {
            uid: envelope.uid,
            sequence: envelope.sequence,
            state: kind === "personal" ? "CONFIRMED" : "PROPOSED",
            organizer: envelope.sender_id,
            kind,
            participants,
            payload: payload as GroupEvent["payload"]
          };
        })
        .filter((event) => event.organizer === user || event.participants.includes(user));
      const reconciledEvents = [...serverEvents];
      for (const pending of pendingEvents) {
        if (!reconciledEvents.some((event) => event.uid === pending.uid)) reconciledEvents.push(pending);
      }
      for (const item of pendingItems.filter(({ envelope }) => envelope.type === "CANCEL")) {
        const event = reconciledEvents.find(({ uid }) => uid === item.envelope.uid);
        if (event) event.state = "CANCELLED";
      }
      setEvents(reconciledEvents);
      setAttendance(serverAttendance);
      setCounters(serverCounters);
      setCalendarShares(normalizedShares);
      setCalendarInvitations(snapshotPage.snapshot?.calendar_invitations ?? []);
      for (const { envelope } of pendingItems.filter(({ envelope }) => envelope.type === "REPLY")) {
        const partstat = String(envelope.payload.partstat ?? "");
        setAttendance((current) => ({
          ...current,
          [envelope.uid]: { ...current[envelope.uid], [envelope.sender_id]: partstat }
        }));
      }
      setStatusIndex(snapshotPage.as_of);
      setOnline(true);
      const staleOutboxItems = getOutbox().filter((item) => item.state === "STALE");
      setSyncError(staleOutboxItems.length > 0
        ? "Se rechazó un cambio por secuencia obsoleta. El calendario se sincronizó; revisa la bandeja de sincronización y vuelve a aplicar la edición."
        : "");
      setOutbox(getOutbox());
    } catch (error) {
      if (activeUser.current === user) {
        setOnline(false);
        setSyncError(error instanceof Error ? error.message : String(error));
      }
    } finally {
      syncRunning.current = false;
    }
  };

  useEffect(() => {
    if (!token) return;
    void syncNow();
    const timer = window.setInterval(() => { void syncNow(); }, 3000);
    return () => window.clearInterval(timer);
  }, [token, user]);

  const queueEnvelope = async (envelope: Envelope) => {
    enqueue(envelope);
    setOutbox(getOutbox());
    await syncNow();
  };

  const savePersonal = async (
    value: { title: string; description: string; start: string; end: string; tzid: string; calendar_id?: string; visibility?: "private" | "public"; availability?: "busy" | "free"; privacy?: "private" | "public"; hide?: boolean },
    existing?: GroupEvent
  ) => {
    const uid = existing?.uid ?? `${user}:personal:${ulid()}`;
    const sequence = existing ? existing.sequence + 1 : 1;
    const calendarId = value.calendar_id
      ?? (existing?.organizer !== user ? existing?.payload.calendar_id : undefined);
    const ownerSettings = value.visibility === undefined
      ? {}
      : {
          visibility: value.visibility,
          privacy: value.privacy ?? value.visibility,
          availability: value.availability ?? "busy",
          ...(value.hide !== undefined ? { hide_from_freebusy: value.hide } : {})
        };
    const envelope = await buildEnvelope("REQUEST", uid, sequence, {
      kind: "personal",
      title: value.title,
      description: value.description,
      start: value.start,
      end: value.end,
      tzid: value.tzid,
      ...(calendarId ? { calendar_id: calendarId } : {}),
      ...ownerSettings
    });
    const event: GroupEvent = {
      uid,
      sequence,
      state: "CONFIRMED",
      organizer: existing?.organizer ?? user,
      kind: "personal",
      participants: [],
      payload: {
        title: value.title,
        description: value.description,
        start: value.start,
        end: value.end,
        ...(calendarId ? { calendar_id: calendarId } : {}),
        ...ownerSettings
      }
    };
    setEvents((current) => existing
      ? current.map((item) => item.uid === uid ? event : item)
      : [...current, event]);
    if (existing) {
      setCounters((current) => {
        const next = { ...current };
        delete next[uid];
        return next;
      });
    }
    await queueEnvelope(envelope);
    setEditingEvent(null);
    setCreateOpen(false);
  };

  const saveGroup = async (
    value: { title: string; description: string; location: string; start: string; end: string; calendar_id?: string; participants: { user_id: string; role: "REQUIRED" | "OPTIONAL" }[]; rule: "ALL" | "MAJORITY" | "QUORUM" | "ORGANIZER"; quorum: number },
    existing?: GroupEvent
  ) => {
    const uid = existing?.uid ?? `${user}:meeting:${ulid()}`;
    const sequence = existing ? existing.sequence + 1 : 1;
    const calendarId = value.calendar_id
      ?? (existing?.organizer !== user ? existing?.payload.calendar_id : undefined);
    const envelope = await buildEnvelope("REQUEST", uid, sequence, {
      kind: "group",
      title: value.title,
      description: value.description,
      location: value.location,
      start: value.start,
      end: value.end,
      ...(calendarId ? { calendar_id: calendarId } : {}),
      tzid: Intl.DateTimeFormat().resolvedOptions().timeZone,
      participants: value.participants,
      confirmation_rule: value.rule,
      quorum: value.quorum
    });
    const participants = value.participants.map((participant) => participant.user_id);
    const reopensGroup = Boolean(existing && existing.kind === "group" && (
      new Date(existing.payload.start ?? "").getTime() !== new Date(value.start).getTime()
      || new Date(existing.payload.end ?? "").getTime() !== new Date(value.end).getTime()
      || participants.some((participant) => !existing.participants.includes(participant))
    ));
    const event: GroupEvent = {
      uid,
      sequence,
      state: existing && !reopensGroup ? existing.state : "PROPOSED",
      organizer: existing?.organizer ?? user,
      kind: "group",
      participants,
      payload: {
        title: value.title,
        description: value.description,
        location: value.location,
        start: value.start,
        end: value.end,
        ...(calendarId ? { calendar_id: calendarId } : {}),
        confirmation_rule: value.rule,
        quorum: value.quorum
      }
    };
    setEvents((current) => existing
      ? current.map((item) => item.uid === uid ? event : item)
      : [...current, event]);
    if (existing && reopensGroup) {
      setCounters((current) => {
        const next = { ...current };
        delete next[uid];
        return next;
      });
    }
    await queueEnvelope(envelope);
    setEditingEvent(null);
    setCreateOpen(false);
  };

  const openEdit = (event: GroupEvent) => {
    setDetailEvent(null);
    setCreateMode(event.kind);
    setEditingEvent(event);
    setCreateOpen(true);
  };

  const sendReply = async (partstat: "ACCEPTED" | "DECLINED" | "TENTATIVE") => {
    if (!currentDetailEvent) return;
    const envelope = await buildEnvelope("REPLY", currentDetailEvent.uid, currentDetailEvent.sequence, { partstat });
    setAttendance((current) => ({
      ...current,
      [currentDetailEvent.uid]: { ...current[currentDetailEvent.uid], [user]: partstat }
    }));
    await queueEnvelope(envelope);
  };

  const respondToCalendarInvitation = async (
    invitation: CalendarShareInvitation,
    response: "ACCEPTED" | "DECLINED"
  ) => {
    const envelope = await buildEnvelope(
      "RESPOND_CALENDAR_SHARE",
      `${invitation.owner}:calendar:${invitation.calendar}`,
      1,
      { owner: invitation.owner, calendar: invitation.calendar, response }
    );
    await queueEnvelope(envelope);
  };

  const sendSimpleCommand = async (
    type: "COUNTER" | "CANCEL" | "CLOSE_POLL" | "REOPEN" | "REANCHOR" | "DECLINECOUNTER",
    options?: { start?: string; end?: string; counterUser?: string }
  ) => {
    if (!currentDetailEvent) return;
    const payload = type === "COUNTER"
      ? { proposed_start: options?.start, proposed_end: options?.end }
      : type === "REANCHOR" || type === "DECLINECOUNTER"
        ? { counter_user: options?.counterUser }
        : type === "REOPEN"
        ? { extend_deadline: true, reask: true }
        : {};
    const envelope = await buildEnvelope(type, currentDetailEvent.uid, currentDetailEvent.sequence + 1, payload);
    await queueEnvelope(envelope);
    if (type === "COUNTER") {
      const result = getOutbox().find((item) => item.envelope.msg_id === envelope.msg_id);
      if (result?.state === "409 Conflict" || result?.state === "Rejected" || result?.state === "STALE") {
        if (result.error === "attendee_schedule_conflict") {
          throw new Error("El horario propuesto se superpone con otro evento tuyo.");
        }
        throw new Error(`No se pudo enviar la propuesta: ${result.error ?? result.state}.`);
      }
    }
  };

  const deleteEvent = async () => {
    if (!currentDetailEvent) return;
    await sendSimpleCommand("CANCEL");
    setEvents((current) =>
      current.map((event) => event.uid === currentDetailEvent.uid ? { ...event, state: "CANCELLED" } : event)
    );
    setDetailEvent(null);
  };

  const canEditDetailEvent = Boolean(currentDetailEvent && (
    currentDetailEvent.organizer === user
    || (currentDetailEvent.maskedPrivate !== true
      && eventCalendarPermission(currentDetailEvent, user, calendarShares) === "edit")
  ));

  const moveDate = (direction: -1 | 1) => {
    setNavDirection(direction === 1 ? "next" : "prev");
    setDate((current) => {
      const next = new Date(current);
      if (view === "Día") {
        next.setDate(next.getDate() + direction);
      } else if (view === "Semana" || view === "Agenda") {
        next.setDate(next.getDate() + direction * 7);
      } else if (view === "Mes") {
        const day = next.getDate();
        next.setDate(1);
        next.setMonth(next.getMonth() + direction);
        const lastDay = new Date(next.getFullYear(), next.getMonth() + 1, 0).getDate();
        next.setDate(Math.min(day, lastDay));
      } else if (view === "Año") {
        next.setFullYear(next.getFullYear() + direction);
      }
      return next;
    });
  };

  return (
    <div className={`app-shell ${sidebarOpen ? "" : "sidebar-collapsed"}`}>
      <TopBar
        user={user} lastOpened={lastLogin ? `Últ. vez: ${lastLogin}` : "Últ. vez: sin registros"}
        events={searchableEvents}
        friendUsers={friendUsers}
        calendarShares={calendarShares}
        sharedCalendarColors={sharedCalendarColors}
        view={view} title={title} syncError={syncError}
        online={online} theme={theme}
        onLogout={onLogout}
        onView={(nextView) => {
          setNavDirection("next");
          setView(nextView);
        }}
        onToday={() => {
          setNavDirection("prev");
          setDate(new Date());
        }}
        onMove={moveDate}
        onMenu={() => setSidebarOpen((open) => !open)}
        onTheme={() => setTheme((current) => current === "dark" ? "light" : "dark")}
        onSelectEvent={setDetailEvent}
      />
      <div className="workspace">
        <Sidebar date={date} events={accessibleEvents} pendingInvitationUids={pendingInvitationUids} calendarInvitations={calendarInvitations} onRespondCalendarInvitation={respondToCalendarInvitation} busyUsers={selectedFriendUsers} availability={availabilityMap}
          personalVisible={personalVisible} groupVisible={groupVisible}
          onPersonalVisible={setPersonalVisible} onGroupVisible={setGroupVisible}
          onBusyUsers={setBusyUsers}
          onCreate={openCreate} onSelectEvent={setDetailEvent}
          showCancelled={showCancelled} onShowCancelled={setShowCancelled} view={view}
          currentUser={user} friendUsers={friendUsers} shareUsers={shareUsers} sharedCalendarColors={sharedCalendarColors} shares={calendarShares}
          validateUser={checkParticipant}
          searchUsers={searchRegisteredUsers}
          onSaveCalendarShare={saveCalendarShare}
          customCalendars={customCalendars}
          onAddCustomCalendar={addCustomCalendar}
          onToggleCustomCalendar={toggleCustomCalendar}
          onDeleteCustomCalendar={deleteCustomCalendar}
          onMoveMonth={(direction) => setDate((current) => {
            const next = new Date(current);
            const day = next.getDate();
            next.setDate(1);
            next.setMonth(next.getMonth() + direction);
            const last = new Date(next.getFullYear(), next.getMonth() + 1, 0).getDate();
            next.setDate(Math.min(day, last));
            return next;
          })}
          onSelectDate={(nextDate) => {
            setNavDirection(nextDate.getTime() >= date.getTime() ? "next" : "prev");
            setDate(nextDate);
            if (view === "Año") setView("Mes");
          }} />
        <div className={`calendar-transition calendar-${navDirection}`} key={`${view}-${date.toISOString().slice(0, 10)}`}>
          <CalendarGrid view={view} date={date} events={visibleEvents} personalEvents={personalEvents}
            pendingInvitationUids={pendingInvitationUids}
            acceptedInvitationUids={acceptedInvitationUids}
            customCalendars={customCalendars}
            busyUsers={selectedFriendUsers} personalVisible={personalVisible} groupVisible={groupVisible} currentUser={user} sharedCalendarColors={sharedCalendarColors} calendarShares={calendarShares} showCancelled={showCancelled}
              onSelect={setDetailEvent} onQuickCreate={(_day, start, end) => {
                setCreateMode("personal");
                setCreateRange({ start, end });
                setCreateOpen(true);
              }}
            onNavigateDate={(nextDate, nextView = "Día") => {
              setNavDirection("next");
              setDate(nextDate);
              setView(nextView);
            }} />
        </div>
      </div>
      <DistributedInspector open={inspectorOpen} outbox={outbox} entries={entries} cursor={cursor}
        onToggle={() => setInspectorOpen((open) => !open)} />
      <EventModal open={createOpen} initialMode={createMode} initialStart={createRange?.start} initialEnd={createRange?.end} user={user} customCalendars={customCalendars} availability={availabilityMap} checkAvailability={checkAvailability} validateParticipant={checkParticipant} searchUsers={searchRegisteredUsers} editingEvent={editingEvent}
        onClose={() => { setCreateOpen(false); setEditingEvent(null); }} onSavePersonal={savePersonal} onSaveGroup={saveGroup} />
      <EventDetailModal event={currentDetailEvent} attendance={currentDetailEvent ? attendance[currentDetailEvent.uid] ?? {} : {}}
        counters={currentDetailEvent ? counters[currentDetailEvent.uid] ?? {} : {}}
        currentUser={user} canEdit={canEditDetailEvent} customCalendars={customCalendars}
        onClose={() => setDetailEvent(null)} onReply={sendReply}
        onCounter={(start, end) => sendSimpleCommand("COUNTER", { start, end })}
        onAcceptCounter={(counterUser) => sendSimpleCommand("REANCHOR", { counterUser })}
        onDeclineCounter={(counterUser) => sendSimpleCommand("DECLINECOUNTER", { counterUser })}
        onClosePoll={() => sendSimpleCommand("CLOSE_POLL")}
        onReopen={() => sendSimpleCommand("REOPEN")}
        onCancel={() => sendSimpleCommand("CANCEL")}
        onDelete={deleteEvent} onEdit={currentDetailEvent ? () => openEdit(currentDetailEvent) : () => undefined} />
    </div>
  );
}
