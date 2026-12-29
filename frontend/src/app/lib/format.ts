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

function isSameLocalDay(a: Date, b: Date): boolean {
  return (
    a.getFullYear() === b.getFullYear() &&
    a.getMonth() === b.getMonth() &&
    a.getDate() === b.getDate()
  );
}

function hasExplicitTime(iso?: string | null): boolean {
  if (!iso) return false;
  const match = /T(\d{2}):(\d{2})(?::(\d{2}))?/.exec(iso);
  if (!match) return false;
  return (
    Number(match[1]) !== 0 ||
    Number(match[2]) !== 0 ||
    Number(match[3] || 0) !== 0
  );
}

function parseTimestampAsUtcIfNaive(iso?: string | null): Date | null {
  if (!iso) return null;
  const trimmed = iso.trim();
  const hasZone = /(?:Z|[+-]\d{2}:?\d{2})$/i.test(trimmed);
  if (!hasZone && hasExplicitTime(trimmed)) {
    return parseDate(`${trimmed}Z`);
  }
  return parseDate(trimmed);
}

export function formatEventDateSpan(
  startIso?: string | null,
  endIso?: string | null,
  isOngoing?: boolean,
  now: Date = new Date()
): string | null {
  const start = parseTimestampAsUtcIfNaive(startIso);
  const end = parseTimestampAsUtcIfNaive(endIso);
  if (!start) {
    return formatDateSpan(startIso, endIso, isOngoing);
  }
  const singleDayToday =
    !isOngoing &&
    isSameLocalDay(start, now) &&
    (!end || isSameLocalDay(end, now));
  if (singleDayToday && hasExplicitTime(startIso)) {
    const timeStr = start.toLocaleTimeString('en-US', {
      hour: '2-digit',
      minute: '2-digit',
      hour12: false,
    });
    return `Today, ${timeStr}`;
  }
  return formatDateSpan(startIso, endIso, isOngoing);
}

export function formatRelationLabel(
  label: string,
  counterpartType?: string
): string {
  switch (counterpartType) {
    case 'person':
      return 'Person';
    case 'event':
      return 'Event';
    case 'publication':
      return 'Publication';
    case 'organization':
      return 'Organization';
    case 'place':
      return 'Place';
    default:
      break;
  }
  if (label === 'MENTIONS') {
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

export function getEntityDetailHref(
  entityType: string | undefined,
  entityId: string,
  fromPersonId?: string
): string | null {
  if (!entityType || !entityId) return null;
  const encodedId = encodeURIComponent(entityId);
  const fromSuffix = fromPersonId
    ? `&from_person=${encodeURIComponent(fromPersonId)}`
    : '';
  switch (entityType) {
    case 'person':
      return `/person?id=${encodedId}`;
    case 'event':
      return `/event?id=${encodedId}${fromSuffix}`;
    case 'publication':
      return `/publication?id=${encodedId}${fromSuffix}`;
    case 'organization':
      return `/organization?id=${encodedId}${fromSuffix}`;
    case 'place':
      return `/place?id=${encodedId}${fromSuffix}`;
    default:
      return null;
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
