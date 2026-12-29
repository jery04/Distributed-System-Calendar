/**
 * TimeFormat script.
 * Provides implementation and supporting behavior for the project.
 */
export function formatAmPmTime(date: Date) {
  const hours = date.getHours();
  const minutes = date.getMinutes();
  const hour = hours % 12 || 12;
  const period = hours < 12 ? "AM" : "PM";
  return `${hour}:${String(minutes).padStart(2, "0")} ${period}`;
}

