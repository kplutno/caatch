import { WeightedConnection } from '../types';

export const API_URL =
  process.env.NEXT_PUBLIC_API_URL || 'http://localhost:8000';

/**
 * Allow ONLY http(s) URLs on external links to block javascript:/data:/vbscript: XSS.
 */
export function safeExternalUrl(raw?: string | null): string | null {
  if (!raw) return null;
  const trimmed = raw.trim();
  if (!trimmed) return null;
  try {
    const parsed = new URL(trimmed);
    if (parsed.protocol === 'http:' || parsed.protocol === 'https:') {
      return parsed.href;
    }
    return null;
  } catch {
    return null;
  }
}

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

const DOMAIN_OUTLET_NAMES: Record<string, string> = {
  'onet.pl': 'Onet',
  'tvn24.pl': 'TVN24',
  'rp.pl': 'Rzeczpospolita',
  'wyborcza.pl': 'Gazeta Wyborcza',
  'polsatnews.pl': 'Polsat News',
  'rmf24.pl': 'RMF24',
  'interia.pl': 'Interia',
  'oko.press': 'OKO.press',
  'wp.pl': 'Wirtualna Polska',
  'gazeta.pl': 'Gazeta.pl',
  'pap.pl': 'PAP',
  'tvp.info': 'TVP Info',
  'wpolityce.pl': 'wPolityce.pl',
  'dorzeczy.pl': 'Do Rzeczy',
  'niezalezna.pl': 'Niezależna.pl',
  'wprost.pl': 'Wprost',
  'bankier.pl': 'Bankier.pl',
  'money.pl': 'Money.pl',
  'notesfrompoland.com': 'Notes from Poland',
  'reuters.com': 'Reuters',
  'apnews.com': 'Associated Press',
  'bbc.com': 'BBC',
  'bbc.co.uk': 'BBC',
  'theguardian.com': 'The Guardian',
  'ft.com': 'Financial Times',
  'politico.eu': 'Politico Europe',
  'euractiv.com': 'Euractiv',
  'euronews.com': 'Euronews',
  'dw.com': 'Deutsche Welle',
  'tagesschau.de': 'Tagesschau',
  'spiegel.de': 'Der Spiegel',
  'zeit.de': 'Die Zeit',
  'faz.net': 'FAZ',
  'lemonde.fr': 'Le Monde',
  'lefigaro.fr': 'Le Figaro',
  'france24.com': 'France 24',
  'elpais.com': 'El País',
  'elmundo.es': 'El Mundo',
  'repubblica.it': 'La Repubblica',
  'corriere.it': 'Corriere della Sera',
  'ansa.it': 'ANSA',
  'pravda.com.ua': 'Ukrainska Pravda',
  'ukrinform.net': 'Ukrinform',
  'kyivindependent.com': 'The Kyiv Independent',
};

function extractOutletFromUrl(url?: string | null): string | null {
  if (!url) return null;
  try {
    let host = new URL(url).hostname.toLowerCase();
    for (const prefix of ['www.', 'm.', 'mobile.', 'amp.', 'wiadomosci.', 'wydarzenia.']) {
      if (host.startsWith(prefix)) {
        host = host.slice(prefix.length);
      }
    }
    if (!host) return null;
    if (DOMAIN_OUTLET_NAMES[host]) return DOMAIN_OUTLET_NAMES[host];
    const parts = host.split('.');
    if (parts.length >= 2) {
      const root2 = parts.slice(-2).join('.');
      if (DOMAIN_OUTLET_NAMES[root2]) return DOMAIN_OUTLET_NAMES[root2];
    }
    if (parts.length >= 3) {
      const root3 = parts.slice(-3).join('.');
      if (DOMAIN_OUTLET_NAMES[root3]) return DOMAIN_OUTLET_NAMES[root3];
    }
    return host;
  } catch {
    return null;
  }
}

export function formatSourceLabel(
  sourceName: string,
  title?: string | null,
  url?: string | null
): string {
  const key = sourceName.toLowerCase().trim();
  switch (key) {
    case 'wikipedia':
      return 'Wikipedia';
    case 'wikidata':
      return 'Wikidata';
    case 'wikidata_reference':
      return extractOutletFromUrl(url) || 'Reference';
    case 'sejm_rp':
      return 'Sejm RP';
    case 'wiki_current_events': {
      const fromUrl = extractOutletFromUrl(url);
      if (fromUrl && !fromUrl.includes('wikipedia.org')) {
        return fromUrl;
      }
      return 'Wikipedia Current Events';
    }
    case 'gdelt_news':
    case 'rss_feed': {
      if (title && title.includes(':')) {
        const prefix = title.split(':', 1)[0].trim();
        if (
          prefix &&
          prefix.length <= 40 &&
          !['rss', 'rss_feed', 'news', 'gdelt_news'].includes(
            prefix.toLowerCase()
          )
        ) {
          return prefix;
        }
      }
      return extractOutletFromUrl(url) || 'News';
    }
    default:
      return extractOutletFromUrl(url) || sourceName;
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

const NAMED_HTML_ENTITIES: Record<string, string> = {
  amp: '&',
  lt: '<',
  gt: '>',
  quot: '"',
  apos: "'",
  nbsp: ' ',
  ndash: '–',
  mdash: '—',
  hellip: '…',
  lsquo: '‘',
  rsquo: '’',
  ldquo: '“',
  rdquo: '”',
  laquo: '«',
  raquo: '»',
  copy: '©',
  reg: '®',
  euro: '€',
  pound: '£',
  middot: '·',
  bull: '•',
  shy: '',
};

function decodeHtmlEntitiesOnce(input: string): string {
  return input.replace(
    /&(?:#x([0-9a-fA-F]{1,6})|#([0-9]{1,7})|([a-zA-Z]{2,12}));/g,
    (match, hex: string | undefined, dec: string | undefined, named: string | undefined) => {
      if (hex) {
        const cp = Number.parseInt(hex, 16);
        if (Number.isFinite(cp) && cp >= 0x20 && cp <= 0x10ffff) {
          try {
            return String.fromCodePoint(cp);
          } catch {
            return match;
          }
        }
        return '';
      }
      if (dec) {
        const cp = Number.parseInt(dec, 10);
        if (Number.isFinite(cp) && cp >= 0x20 && cp <= 0x10ffff) {
          try {
            return String.fromCodePoint(cp);
          } catch {
            return match;
          }
        }
        return '';
      }
      if (named) {
        const key = named.toLowerCase();
        if (key in NAMED_HTML_ENTITIES) {
          return NAMED_HTML_ENTITIES[key];
        }
      }
      return match;
    }
  );
}

/**
 * Pure, XSS-safe display text cleaner (no DOM innerHTML).
 * Decodes nested HTML/XML entities, strips stray tags, fixes GDELT CSV quote runs,
 * removes truncated trailing entities and invisible Unicode characters.
 */
export function decodeDisplayText(raw?: string | null): string {
  if (!raw) return '';
  let text = raw.trim();
  if (!text) return '';

  // Fast path: plain clean ASCII/Unicode strings with no entities, HTML tags, CSV quotes, or invisible chars
  if (
    !text.includes('&') &&
    !text.includes('<') &&
    !text.includes('""') &&
    !/[\u00a0\u200b-\u200f\u202a-\u202e\u2060-\u2064\u00ad\ufeff]/.test(text)
  ) {
    return text;
  }

  // Unwrap GDELT CSV double quotes first
  if (text.includes('""')) {
    if (text.length >= 2 && text.startsWith('"') && text.endsWith('"')) {
      text = text.slice(1, -1);
    } else if (text.startsWith('"""')) {
      text = text.slice(1);
    }
    text = text.replace(/"{2,}/g, '"');
  }

  // Strip truncated trailing entities before decoding (e.g. `...&#x4…`)
  const hadEllipsis = text.endsWith('…') || text.endsWith('...');
  text = text
    .replace(/&#(?:x[0-9a-fA-F]{0,6}|[0-9]{0,7})?\s*(?=[….]*$)/, '')
    .replace(
      /&(?:amp|quot|apos|nbsp|lt|gt|mdash|ndash|hellip|rsquo|lsquo|rdquo|ldquo|[a-zA-Z]{2,10})?(?=(?:…|\.{3})$)/,
      ''
    )
    .replace(
      /&(?:amp|quot|apos|nbsp|lt|gt|mdash|ndash|hellip|rsquo|lsquo|rdquo|ldquo)$/i,
      ''
    );

  for (let i = 0; i < 4; i += 1) {
    const next = decodeHtmlEntitiesOnce(text);
    if (next === text) break;
    text = next;
  }

  // Strip stray HTML tags
  text = text
    .replace(/<iframe\b[^>]*>.*$/gi, ' ')
    .replace(/<\/?(?:p|div|br|li|ul|ol|tr|td|th|h[1-6])\b[^>]*>/gi, ' ')
    .replace(/<\/?[a-zA-Z][a-zA-Z0-9:_-]*(?:\s+[^<>]*)?\/?>/g, '');

  // Second trailing truncated-entity cleanup in case nested entities were decoded
  text = text
    .replace(/&#(?:x[0-9a-fA-F]{0,6}|[0-9]{0,7})?\s*(?=[….]*$)/, '')
    .replace(
      /&(?:amp|quot|apos|nbsp|lt|gt|mdash|ndash|hellip|rsquo|lsquo|rdquo|ldquo|[a-zA-Z]{2,10})?(?=(?:…|\.{3})$)/,
      ''
    );

  // Normalize spaces and remove invisible/control formatting characters
  text = text
    .replace(/[\u00a0\u1680\u2000-\u200a\u202f\u205f\u3000]/g, ' ')
    .replace(/[\u200b-\u200f\u202a-\u202e\u2060-\u2064\u00ad\ufeff\x00-\x1f\x7f]/g, '')
    .replace(/\s+/g, ' ')
    .trim();

  if (hadEllipsis && text && !text.endsWith('…') && !text.endsWith('...')) {
    text = `${text.replace(/[ .]+$/, '')}…`;
  }

  return text;
}
