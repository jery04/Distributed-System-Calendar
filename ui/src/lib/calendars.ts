/**
 * Calendars script.
 * Provides implementation and supporting behavior for the project.
 */
import type { CalendarShare, CustomCalendar, GroupEvent } from "../types/protocol";  // Imports implementation dependencies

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

/**

 * Describe what eventShareCalendarId function does.

 */

function eventShareCalendarId(event: GroupEvent) {
  return event.payload.calendar_id ?? event.kind;
}

/**

 * Describe what eventCalendarShares function does.

 */

function eventCalendarShares(
  event: GroupEvent,
  currentUser: string,
  calendarShares: CalendarShare[]
) {
  const calendarId = eventShareCalendarId(event);
  return calendarShares.filter((share) =>
    share.users.includes(currentUser)
    && share.calendar === calendarId
    && (
      share.owner === event.organizer
      || (
        event.kind === "group"
        && calendarId === "group"
        && (event.masked === true || event.participants.includes(share.owner))
      )
    )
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
  const baseVisible = event.kind === "personal"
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
  const hasPendingInvitation = event.kind === "group"
    && event.organizer !== currentUser
    && event.participants.includes(currentUser)
    && event.state !== "CANCELLED"
    && event.state !== "EXPIRED"
    && (!response || response === "NEEDS_ACTION");
  const matchingShares = eventCalendarShares(event, currentUser, calendarShares);
  const hasSharedCalendarAccess = matchingShares.some((share) =>
    (share.permissions?.[currentUser] ?? share.permission) === "details"
    || (share.permissions?.[currentUser] ?? share.permission) === "edit"
  );
  const hasVisibleSharedCalendarAccess = matchingShares.some((share) =>
    visibleUsers.includes(share.owner)
    && (
      (share.permissions?.[currentUser] ?? share.permission) === "details"
      || (share.permissions?.[currentUser] ?? share.permission) === "edit"
    )
  );
  const hasVisibleCalendarShare = matchingShares.some((share) =>
    visibleUsers.includes(share.owner)
  );
  if (
    event.kind === "group"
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
    event.kind !== "group"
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
  const permissions = matchingShares.map(
    (share) => share.permissions?.[currentUser] ?? share.permission
  );
  if (
    !permissions.includes("freebusy")
    || permissions.includes("details")
    || permissions.includes("edit")
  ) {
    return event;
  }

  return {
    uid: event.uid,
    sequence: 0,
    state: "CONFIRMED",
    organizer: event.organizer,
    kind: event.kind,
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
