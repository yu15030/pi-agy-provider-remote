export function visibleWidth(value) {
  return String(value ?? "").replace(/\x1b\[[0-9;]*m/g, "").length;
}

export function truncateToWidth(value, maxWidth) {
  const str = String(value ?? "");
  if (str.length <= maxWidth) return str;
  return maxWidth <= 1 ? str.slice(0, Math.max(0, maxWidth)) : `${str.slice(0, maxWidth - 1)}…`;
}
