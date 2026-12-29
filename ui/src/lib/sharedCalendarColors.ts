/**
 * SharedCalendarColors script.
 * Provides implementation and supporting behavior for the project.
 */
const sharedCalendarPalette = [
  "#ff7043",
  "#66bb6a",
  "#ab47bc",
  "#ffd54f",
  "#26a69a",
  "#ec407a",
  "#8d6e63",
  "#9ccc65",
  "#5c6bc0",
  "#ff8a65",
  "#26c6da",
  "#c0ca33"
];

/**

 * Describe what getSharedCalendarColors function does.

 */

export function getSharedCalendarColors(users: string[], currentUser: string) {
  const colors: Record<string, string> = {};
  const sharedUsers = [...new Set(users)]
    .filter((candidate) => candidate !== currentUser)
    .sort();

  sharedUsers.forEach((user, index) => {
    colors[user] = sharedCalendarPalette[index]
      ?? `hsl(${((index * 137.508) % 360).toFixed(3)} 70% 66%)`;
  });
  return colors;
}
