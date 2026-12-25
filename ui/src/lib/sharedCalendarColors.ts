export function getSharedCalendarColors(users: string[], currentUser: string) {
  const colors: Record<string, string> = {};
  for (const user of [...new Set(users)].filter((candidate) => candidate !== currentUser).sort()) {
    colors[user] = "#f5a6c9";
  }

  return colors;
}
