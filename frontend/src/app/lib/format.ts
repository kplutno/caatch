import { WeightedConnection } from '../types';

export const API_URL =
  process.env.NEXT_PUBLIC_API_URL || 'http://localhost:8000';

export function parseDate(iso?: string | null): Date | null {
  if (!iso) return null;
  const date = new Date(iso);
  return Number.isNaN(date.getTime()) ? null : date;
}

export function formatYear(iso?: string | null): string | null {
  const date = parseDate(iso);
  return date ? String(date.getFullYear()) : null;
}

export function formatFullDate(iso?: string | null): string | null {
  const date = parseDate(iso);
  if (!date) return null;
  return date.toLocaleDateString('en-US', {
    year: 'numeric',
    month: 'short',
    day: 'numeric',
  });
}

export function formatLifespan(
  birthIso?: string | null,
  deathIso?: string | null
): string | null {
  const born = formatYear(birthIso);
  const died = formatYear(deathIso);
  if (!born && !died) return null;
  if (born && died) return `${born}–${died}`;
  if (born) return `b. ${born}`;
  return `d. ${died}`;
}

export function formatConnectionYearRange(
  conn: WeightedConnection
): string | null {
  const start = parseDate(conn.start_time || conn.counterpart_occurred_at);
  const end = parseDate(conn.end_time || conn.counterpart_ended_at);

  if (conn.is_ongoing && start) {
    return `${start.getFullYear()}–present`;
  }
  if (!start && !end) return null;
  if (start && !end) return String(start.getFullYear());
  if (!start && end) return `–${end.getFullYear()}`;
  if (start && end) {
    const startYear = start.getFullYear();
    const endYear = end.getFullYear();
    return startYear === endYear ? String(startYear) : `${startYear}–${endYear}`;
  }
  return null;
}

export function formatDateSpan(
  startIso?: string | null,
  endIso?: string | null,
  isOngoing?: boolean
): string | null {
  const start = parseDate(startIso);
  const end = parseDate(endIso);
  if (isOngoing && start) {
    return `${start.getFullYear()}–present`;
  }
  if (!start && !end) return null;
  if (start && !end) return formatFullDate(startIso);
  if (!start && end) return `–${formatFullDate(endIso)}`;
  if (start && end) {
    const sameDay =
      start.getFullYear() === end.getFullYear() &&
      start.getMonth() === end.getMonth() &&
      start.getDate() === end.getDate();
    return sameDay
      ? formatFullDate(startIso)
      : `${formatFullDate(startIso)} – ${formatFullDate(endIso)}`;
  }
  return null;
}

export function formatRelationLabel(
  label: string,
  counterpartType?: string
): string {
  if (counterpartType === 'publication' || label === 'MENTIONS') {
    return 'Publication';
  }
  switch (label) {
    case 'ATTENDED':
      return 'Event';
    case 'MEMBER_OF':
      return 'Organization';
    case 'LOCATED_IN':
      return 'Place';
    default:
      return label;
  }
}

export function formatSourceLabel(
  sourceName: string,
  title?: string | null
): string {
  switch (sourceName.toLowerCase()) {
    case 'wikipedia':
      return 'Wikipedia';
    case 'wikidata':
      return 'Wikidata';
    case 'wikidata_reference':
      return 'Reference';
    case 'sejm_rp':
      return 'Sejm RP';
    case 'gdelt_news':
      if (title && title.includes(':')) {
        return title.split(':', 1)[0].trim() || 'News';
      }
      return 'News';
    default:
      return sourceName;
  }
}

export function formatEventCount(
  breakdown?: Record<string, number>
): string | null {
  if (!breakdown) return null;
  const count = breakdown.event || 0;
  if (count <= 0) return null;
  return `${count} ${count === 1 ? 'event' : 'events'}`;
}
