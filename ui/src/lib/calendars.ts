import type { CalendarShare, CustomCalendar, GroupEvent } from "../types/protocol";

export function eventCustomCalendarId(event: GroupEvent, customCalendars: CustomCalendar[]) {
  const calendarId = event.payload.calendar_id;
  if (typeof calendarId === "string" && customCalendars.some((calendar) => calendar.id === calendarId)) {
    return calendarId;
  }
  return null;
}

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
  const hasSharedCalendarAccess = calendarShares.some((share) =>
    share.owner === event.organizer
    && share.users.includes(currentUser)
    && (
      share.calendar === event.kind
      || share.calendar === event.payload.calendar_id
    )
    && ((share.permissions?.[currentUser] ?? share.permission) === "details"
      || (share.permissions?.[currentUser] ?? share.permission) === "edit")
  );
  if (
    event.kind === "group"
    && event.organizer !== currentUser
    && event.participants.includes(currentUser)
    && response?.endsWith("DECLINED")
    && !hasSharedCalendarAccess
    && !visibleUsers.includes(event.organizer)
  ) {
    return false;
  }
  if (
    event.organizer !== currentUser
    && hasSharedCalendarAccess
    && !hasAcceptedInvitation
    && !hasPendingInvitation
    && !visibleUsers.includes(event.organizer)
  ) {
    return false;
  }
  return event.organizer === currentUser
    || event.participants.includes(currentUser)
    || (
      event.masked === true
      && visibleUsers.includes(event.organizer)
    )
    || (
      visibleUsers.includes(event.organizer)
      && calendarShares.some((share) =>
        share.owner === event.organizer
        && share.users.includes(currentUser)
        && (
          share.calendar === event.kind
          || share.calendar === event.payload.calendar_id
        )
        && ((share.permissions?.[currentUser] ?? share.permission) === "details"
          || (share.permissions?.[currentUser] ?? share.permission) === "edit")
      )
    );
}
