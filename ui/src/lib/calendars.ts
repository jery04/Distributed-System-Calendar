/**
 * Calendars script.
 * Provides implementation and supporting behavior for the project.
 */
import type { CalendarShare, CalendarSharePermission, CustomCalendar, GroupEvent } from "../types/protocol";  // Imports implementation dependencies

/**

 * Describe what eventCustomCalendarId function does.

 */

export function eventCustomCalendarId(event: GroupEvent, customCalendars: CustomCalendar[]) {
  const calendarId = event.payload.calendar_id;
  if (typeof calendarId === "string" && customCalendars.some((calendar) => calendar.id === calendarId)) {
    return calendarId;
  }
  return null;
}

function eventKind(event: GroupEvent): GroupEvent["kind"] {
  if (event.kind === "personal" || event.kind === "group") return event.kind;
  const payloadKind = event.payload.kind;
  return payloadKind === "group" ? "group" : "personal";
}

/**

 * Describe what eventShareCalendarId function does.

 */

function eventShareCalendarId(event: GroupEvent) {
  return event.payload.calendar_id ?? eventKind(event);
}

/**

 * Describe what eventCalendarShares function does.

 */

function eventCalendarShares(
  event: GroupEvent,
  currentUser: string,
  calendarShares: CalendarShare[]
) {
  const kind = eventKind(event);
  const calendarIds = new Set([
    eventShareCalendarId(event),
    ...(kind === "personal" ? ["personal"] : []),
    ...(kind === "group" ? ["group"] : [])
  ]);
  return calendarShares.filter((share) =>
    share.users.includes(currentUser)
    && calendarIds.has(share.calendar)
    && (
      (share.owner === event.organizer)
      || (
        kind === "group"
        && share.calendar === "group"
        && (event.masked === true || event.participants.includes(share.owner))
      )
    )
  );
}

export function eventCalendarPermission(
  event: GroupEvent,
  currentUser: string,
  calendarShares: CalendarShare[]
): CalendarSharePermission | null {
  if (
    eventKind(event) === "group"
    && (event.state === "PROPOSED" || event.state === "NOT_CONFIRMED")
  ) {
    return null;
  }

  const matchingShares = eventCalendarShares(event, currentUser, calendarShares);
  const assignedCalendarId = eventShareCalendarId(event);
  const defaultCalendarId = eventKind(event) === "group" ? "group" : "personal";
  const assignedCalendarShare = (
    eventKind(event) === "personal" || eventKind(event) === "group"
  ) && assignedCalendarId !== defaultCalendarId
    ? matchingShares.find(
      (share) => share.calendar === assignedCalendarId && share.owner === event.organizer
    )
    : undefined;
  const assignedPermission = assignedCalendarShare?.permissions?.[currentUser]
    ?? assignedCalendarShare?.permission;
  if (
    assignedPermission === "freebusy"
    || assignedPermission === "details"
    || assignedPermission === "edit"
  ) {
    return assignedPermission;
  }

  const permissions = matchingShares
    .map((share) => {
      const permission = share.permissions?.[currentUser] ?? share.permission;
      return (
        eventKind(event) === "group"
        && share.owner !== event.organizer
        && permission === "edit"
      )
        ? "details"
        : permission;
    })
    .filter((permission): permission is CalendarSharePermission =>
      permission === "freebusy" || permission === "details" || permission === "edit"
    );
  const permissionRank: Record<CalendarSharePermission, number> = {
    freebusy: 0,
    details: 1,
    edit: 2
  };
  return permissions.reduce<CalendarSharePermission | null>(
    (effective, permission) =>
      effective === null || permissionRank[permission] < permissionRank[effective]
        ? permission
        : effective,
    null
  );
}

/**

 * Describe what eventSharedCalendarOwner function does.

 */

export function eventSharedCalendarOwner(
  event: GroupEvent,
  currentUser: string,
  visibleUsers: string[],
  calendarShares: CalendarShare[]
) {
  const visibleShares = eventCalendarShares(event, currentUser, calendarShares)
    .filter((share) => visibleUsers.includes(share.owner));
  if (event.maskedOwner && visibleShares.some((share) => share.owner === event.maskedOwner)) {
    return event.maskedOwner;
  }
  return visibleShares.find((share) => share.owner !== event.organizer)?.owner
    ?? visibleShares.find((share) => share.owner === event.organizer)?.owner;
}

/**

 * Describe what isEventCalendarVisible function does.

 */

export function isEventCalendarVisible(
  event: GroupEvent,
  customCalendars: CustomCalendar[],
  personalVisible: boolean,
  groupVisible: boolean,
  currentUser: string
) {
  const baseVisible = eventKind(event) === "personal"
    ? event.organizer !== currentUser || personalVisible
    : groupVisible;
  const customCalendarId = eventCustomCalendarId(event, customCalendars);
  const customVisible = customCalendarId
    ? customCalendars.find((calendar) => calendar.id === customCalendarId)?.visible ?? false
    : false;
  return baseVisible || customVisible;
}

/**

 * Describe what isEventVisibleToUser function does.

 */

export function isEventVisibleToUser(
  event: GroupEvent,
  currentUser: string,
  visibleUsers: string[],
  calendarShares: CalendarShare[],
  attendance: Record<string, Record<string, string>>
) {
  const response = attendance[event.uid]?.[currentUser];
  const hasAcceptedInvitation = response?.endsWith("ACCEPTED") === true;
  const hasPendingInvitation = eventKind(event) === "group"
    && event.organizer !== currentUser
    && event.participants.includes(currentUser)
    && event.state !== "CANCELLED"
    && event.state !== "EXPIRED"
    && (!response || response === "NEEDS_ACTION");
  const matchingShares = eventCalendarShares(event, currentUser, calendarShares);
  const effectivePermission = eventCalendarPermission(event, currentUser, calendarShares);
  const hasSharedCalendarAccess = effectivePermission === "details" || effectivePermission === "edit";
  const groupShareable = eventKind(event) !== "group"
    || (event.state !== "PROPOSED" && event.state !== "NOT_CONFIRMED");
  const hasVisibleSharedCalendarAccess = groupShareable && matchingShares.some((share) =>
    visibleUsers.includes(share.owner)
    && hasSharedCalendarAccess
  );
  const hasVisibleCalendarShare = groupShareable && matchingShares.some((share) =>
    visibleUsers.includes(share.owner)
  );
  if (
    eventKind(event) === "group"
    && event.organizer !== currentUser
    && event.participants.includes(currentUser)
    && response?.endsWith("DECLINED")
    && !hasSharedCalendarAccess
  ) {
    return false;
  }
  if (
    event.organizer !== currentUser
    && hasSharedCalendarAccess
    && !hasAcceptedInvitation
    && !hasPendingInvitation
    && !hasVisibleSharedCalendarAccess
  ) {
    return false;
  }
  return event.organizer === currentUser
    || event.participants.includes(currentUser)
    || (
      event.masked === true
      && hasVisibleCalendarShare
    )
    || hasVisibleSharedCalendarAccess;
}

/**

 * Describe what maskDeclinedSharedEvent function does.

 */

export function maskDeclinedSharedEvent(
  event: GroupEvent,
  currentUser: string,
  visibleUsers: string[],
  calendarShares: CalendarShare[],
  attendance: Record<string, Record<string, string>>
): GroupEvent {
  const response = attendance[event.uid]?.[currentUser];
  if (
    eventKind(event) !== "group"
    || event.organizer === currentUser
    || !event.participants.includes(currentUser)
    || !response?.endsWith("DECLINED")
    || event.state === "CANCELLED"
    || event.state === "EXPIRED"
    || event.state === "NOT_CONFIRMED"
    || typeof event.payload.start !== "string"
    || typeof event.payload.end !== "string"
  ) {
    return event;
  }

  const matchingShares = eventCalendarShares(event, currentUser, calendarShares);
  if (!matchingShares.some((share) => visibleUsers.includes(share.owner))) return event;
  if (eventCalendarPermission(event, currentUser, calendarShares) !== "freebusy") {
    return event;
  }

  return {
    uid: event.uid,
    sequence: 0,
    state: "CONFIRMED",
    organizer: event.organizer,
    kind: eventKind(event),
    participants: [],
    masked: true,
    maskedOwner: matchingShares.find((share) =>
      visibleUsers.includes(share.owner)
      && (share.permissions?.[currentUser] ?? share.permission) === "freebusy"
    )?.owner ?? event.organizer,
    maskedAvailability: event.payload.availability === "free" ? "available" : "busy",
    maskedPermission: "freebusy",
    ...(event.payload.hide_from_freebusy ? { availabilityHidden: true as const } : {}),
    payload: {
      start: event.payload.start,
      end: event.payload.end,
      ...(event.payload.calendar_id ? { calendar_id: event.payload.calendar_id } : {})
    }
  };
}
