'use client';

import { Suspense, useEffect, useMemo, useState } from 'react';
import Link from 'next/link';
import { useRouter, useSearchParams } from 'next/navigation';
import {
  ArrowLeftIcon,
  ArrowUpRightIcon,
  CheckIcon,
  LinkIcon,
  MapPinIcon,
} from '@heroicons/react/24/outline';
import { FeedPerson, WeightedConnection } from '../types';

const API_URL = process.env.NEXT_PUBLIC_API_URL || 'http://localhost:8000';

const TAB_OPTIONS: { id: string; label: string }[] = [
  { id: 'all', label: 'All' },
  { id: 'event', label: 'Events' },
  { id: 'organization', label: 'Organizations' },
  { id: 'place', label: 'Places' },
];

const VALID_TABS = new Set(TAB_OPTIONS.map((t) => t.id));

function parseDate(iso?: string | null): Date | null {
  if (!iso) return null;
  const date = new Date(iso);
  return Number.isNaN(date.getTime()) ? null : date;
}

function formatFullDate(iso?: string | null): string | null {
  const d = parseDate(iso);
  if (!d) return null;
  return d.toLocaleDateString('en-US', {
    year: 'numeric',
    month: 'short',
    day: 'numeric',
  });
}

function formatDateSpan(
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
    const sy = start.getFullYear();
    const ey = end.getFullYear();
    if (sy === ey && start.getMonth() === end.getMonth() && start.getDate() === end.getDate()) {
      return formatFullDate(startIso);
    }
    return `${formatFullDate(startIso)} – ${formatFullDate(endIso)}`;
  }
  return null;
}

function formatPersonLocation(person: FeedPerson): string | null {
  const parts = [person.city, person.region, person.country_name || person.country_code].filter(
    Boolean
  );
  return parts.length > 0 ? Array.from(new Set(parts)).join(', ') : null;
}

function formatCounterpartLocation(conn: WeightedConnection): string | null {
  const parts = [
    conn.counterpart_city,
    conn.counterpart_country_name || conn.counterpart_country_code,
  ].filter(Boolean);
  return parts.length > 0 ? Array.from(new Set(parts)).join(', ') : null;
}

function formatRelationLabel(label: string): string {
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

function formatSourceLabel(sourceName: string, title?: string | null): string {
  switch (sourceName.toLowerCase()) {
    case 'wikipedia':
      return 'Wikipedia';
    case 'wikidata':
      return 'Wikidata';
    case 'wikidata_reference':
      return 'Reference';
    case 'gdelt_news':
      if (title && title.includes(':')) {
        return title.split(':', 1)[0].trim() || 'News';
      }
      return 'News';
    default:
      return sourceName;
  }
}

function PersonDetailContent() {
  const router = useRouter();
  const searchParams = useSearchParams();
  const personId = searchParams.get('id')?.trim() || '';
  const tabRaw = (searchParams.get('tab') || 'all').toLowerCase();
  const activeTab = VALID_TABS.has(tabRaw) ? tabRaw : 'all';

  const [person, setPerson] = useState<FeedPerson | null>(null);
  const [isLoading, setIsLoading] = useState(Boolean(personId));
  const [error, setError] = useState<string | null>(
    personId ? null : 'Missing person ID in URL (?id=...)'
  );
  const [copied, setCopied] = useState(false);

  useEffect(() => {
    if (!personId) return;
    const controller = new AbortController();
    let cancelled = false;

    const loadPerson = async () => {
      try {
        const res = await fetch(
          `${API_URL}/api/persons/${encodeURIComponent(personId)}?include_sources=true&include_connections=true&max_connections=200`,
          { signal: controller.signal }
        );
        if (res.status === 404) {
          throw new Error('Person not found');
        }
        if (!res.ok) {
          throw new Error(`Unable to load person (${res.status})`);
        }
        const data: FeedPerson = await res.json();
        if (cancelled) return;
        setPerson(data);
        setError(null);
      } catch (err: unknown) {
        if (
          cancelled ||
          (err instanceof DOMException && err.name === 'AbortError')
        ) {
          return;
        }
        setError(err instanceof Error ? err.message : 'Failed to load person');
      } finally {
        if (!cancelled) {
          setIsLoading(false);
        }
      }
    };

    loadPerson();
    return () => {
      cancelled = true;
      controller.abort();
    };
  }, [personId]);

  const handleTabChange = (nextTab: string) => {
    const params = new URLSearchParams();
    if (personId) params.set('id', personId);
    if (nextTab !== 'all') params.set('tab', nextTab);
    router.replace(`/person?${params.toString()}`, { scroll: false });
  };

  const handleCopyLink = async () => {
    if (typeof window === 'undefined') return;
    try {
      await navigator.clipboard.writeText(window.location.href);
      setCopied(true);
      setTimeout(() => setCopied(false), 1800);
    } catch {
      setCopied(false);
    }
  };

  const connections = useMemo(
    () => person?.top_connections ?? [],
    [person]
  );

  const filteredConnections = useMemo(() => {
    if (activeTab === 'all') return connections;
    return connections.filter((c) => c.counterpart_type === activeTab);
  }, [connections, activeTab]);

  const tabCounts = useMemo(() => {
    const counts: Record<string, number> = {
      all: connections.length,
      event: 0,
      organization: 0,
      place: 0,
    };
    for (const c of connections) {
      if (counts[c.counterpart_type] !== undefined) {
        counts[c.counterpart_type] += 1;
      }
    }
    return counts;
  }, [connections]);

  const lifespan = person
    ? formatDateSpan(person.occurred_at, person.ended_at, false)
    : null;
  const location = person ? formatPersonLocation(person) : null;

  return (
    <div className="min-h-screen bg-[#F7F6F3] text-[#141413] flex flex-col selection:bg-[#E54D2E]/15">
      {/* Compact Header with Back Link + Shareable Copy Link */}
      <header className="sticky top-0 z-20 border-b border-[#E5E3DD] bg-white/90 backdrop-blur-md">
        <div className="max-w-3xl mx-auto px-4 py-2.5 flex items-center justify-between gap-3">
          <div className="flex items-center gap-2 min-w-0">
            <Link
              href="/"
              className="inline-flex items-center gap-1 text-xs font-medium text-[#6B6965] hover:text-[#141413] transition-colors shrink-0"
            >
              <ArrowLeftIcon className="w-3.5 h-3.5" />
              <span>People</span>
            </Link>
            <span className="text-[#D4D1C9] select-none">/</span>
            <span className="text-xs font-semibold text-[#141413] truncate">
              {person ? person.name : 'Person'}
            </span>
          </div>

          <button
            type="button"
            onClick={handleCopyLink}
            className="inline-flex items-center gap-1 px-2.5 py-1 rounded border border-[#E5E3DD] bg-white hover:bg-[#F5F4F0] text-[11px] font-medium text-[#141413] transition-colors cursor-pointer shrink-0"
          >
            {copied ? (
              <>
                <CheckIcon className="w-3 h-3 text-[#1D7A4C]" />
                <span>Copied</span>
              </>
            ) : (
              <>
                <LinkIcon className="w-3 h-3 text-[#6B6965]" />
                <span>Share</span>
              </>
            )}
          </button>
        </div>
      </header>

      <main className="flex-1 max-w-3xl w-full mx-auto px-4 py-4 space-y-3">
        {isLoading ? (
          <div
            className="rounded-lg border border-[#E5E3DD] bg-white p-5 space-y-3 animate-pulse"
            aria-label="Loading person details"
          >
            <div className="h-6 w-1/2 rounded bg-[#EFECE6]" />
            <div className="h-4 w-1/3 rounded bg-[#F5F4F0]" />
            <div className="h-16 w-full rounded bg-[#F5F4F0]" />
          </div>
        ) : error || !person ? (
          <div
            role="alert"
            className="rounded-lg border border-[#F2C6BC] bg-[#FFF5F2] p-5 space-y-2"
          >
            <p className="text-sm font-semibold text-[#A82B13]">
              {error || 'Person not found'}
            </p>
            <Link
              href="/"
              className="inline-flex items-center gap-1 text-xs font-medium text-[#141413] underline"
            >
              Return to People feed
            </Link>
          </div>
        ) : (
          <>
            {/* Person Profile Card */}
            <section className="rounded-lg border border-[#E5E3DD] bg-white p-4 sm:p-5 space-y-3 shadow-[0_1px_2px_rgba(20,20,19,0.03)]">
              <div className="flex flex-col sm:flex-row sm:items-start justify-between gap-2">
                <div className="space-y-1">
                  <h1 className="text-xl font-bold tracking-[-0.025em] text-[#141413] leading-tight">
                    {person.name}
                  </h1>
                  <div className="flex flex-wrap items-center gap-x-2.5 gap-y-1 text-xs text-[#6B6965]">
                    {lifespan && (
                      <span className="tabular-nums">{lifespan}</span>
                    )}
                    {location && (
                      <span className="inline-flex items-center gap-0.5">
                        <MapPinIcon className="w-3.5 h-3.5 text-[#9C988F]" />
                        {location}
                      </span>
                    )}
                    {person.external_id && (
                      <span className="font-mono text-[11px] text-[#8A8780]">
                        {person.external_id}
                      </span>
                    )}
                  </div>
                </div>

                <div className="flex items-center gap-2 shrink-0">
                  <span className="text-[11px] font-medium tabular-nums text-[#6B6965] bg-[#F5F4F0] border border-[#E5E3DD] px-2 py-0.5 rounded">
                    {person.connection_count}{' '}
                    {person.connection_count === 1 ? 'link' : 'links'}
                  </span>
                  <span
                    title="Freshness-weighted relevance score"
                    className="text-xs font-semibold tabular-nums text-[#C93B1E] bg-[#FFF1ED] border border-[#F2C6BC] px-2 py-0.5 rounded"
                  >
                    {person.relevance_score.toFixed(1)}
                  </span>
                </div>
              </div>

              {person.description && (
                <p className="text-[13.5px] text-[#3F3E3B] leading-relaxed">
                  {person.description}
                </p>
              )}

              {/* Provenance Sources */}
              {person.sources && person.sources.length > 0 && (
                <div className="pt-1 flex flex-wrap items-center gap-1.5">
                  {person.sources.map((src) => (
                    <a
                      key={src.id}
                      href={src.url}
                      target="_blank"
                      rel="noopener noreferrer"
                      className="inline-flex items-center gap-0.5 text-[11px] font-medium text-[#5E5C57] hover:text-[#E54D2E] bg-[#F5F4F0] hover:bg-[#FFF1ED] border border-[#E5E3DD] hover:border-[#F2C6BC] px-2 py-0.5 rounded transition-colors"
                    >
                      <span>{formatSourceLabel(src.source_name, src.title)}</span>
                      <ArrowUpRightIcon className="w-2.5 h-2.5" />
                    </a>
                  ))}
                </div>
              )}
            </section>

            {/* Attached Connections Section (Events, Organizations, Places) */}
            <section className="space-y-2">
              <div className="flex flex-wrap items-center justify-between gap-2">
                <div
                  role="tablist"
                  aria-label="Connection categories"
                  className="flex flex-wrap items-center gap-1"
                >
                  {TAB_OPTIONS.map((tab) => {
                    const isActive = activeTab === tab.id;
                    const count = tabCounts[tab.id] ?? 0;
                    return (
                      <button
                        key={tab.id}
                        type="button"
                        role="tab"
                        aria-selected={isActive}
                        onClick={() => handleTabChange(tab.id)}
                        className={`px-2.5 py-0.5 rounded text-[11px] font-medium border transition-colors cursor-pointer ${
                          isActive
                            ? 'bg-[#141413] text-white border-[#141413]'
                            : 'bg-white text-[#5E5C57] border-[#E5E3DD] hover:border-[#CFCBC2] hover:text-[#141413]'
                        }`}
                      >
                        {tab.label}{' '}
                        <span
                          className={`tabular-nums ${
                            isActive ? 'text-white/75' : 'text-[#8A8780]'
                          }`}
                        >
                          {count}
                        </span>
                      </button>
                    );
                  })}
                </div>
                <span className="text-[11px] text-[#8A8780]">
                  Sorted by freshness weight
                </span>
              </div>

              {filteredConnections.length === 0 ? (
                <div className="rounded-lg border border-[#E5E3DD] bg-white px-5 py-8 text-center text-xs text-[#6B6965]">
                  No connections in this category.
                </div>
              ) : (
                <ol className="rounded-lg border border-[#E5E3DD] bg-white divide-y divide-[#EFECE6] overflow-hidden shadow-[0_1px_2px_rgba(20,20,19,0.03)]">
                  {filteredConnections.map((conn) => {
                    const range = formatDateSpan(
                      conn.start_time || conn.counterpart_occurred_at,
                      conn.end_time || conn.counterpart_ended_at,
                      conn.is_ongoing
                    );
                    const cpLocation = formatCounterpartLocation(conn);
                    const isFresh = conn.freshness >= 0.55 || conn.is_ongoing;

                    return (
                      <li key={conn.id} className="px-4 py-3 space-y-1.5">
                        <div className="flex flex-col sm:flex-row sm:items-baseline justify-between gap-1 sm:gap-3">
                          <div className="flex flex-wrap items-center gap-1.5 min-w-0">
                            <span
                              className={`w-1.5 h-1.5 rounded-full shrink-0 ${
                                isFresh ? 'bg-[#E54D2E]' : 'bg-[#B7B3AA]'
                              }`}
                            />
                            <span className="text-[10px] uppercase tracking-wider font-semibold text-[#8A8780] bg-[#F5F4F0] border border-[#E5E3DD] px-1.5 py-0.5 rounded">
                              {formatRelationLabel(conn.label)}
                            </span>
                            <h2 className="text-[13.5px] font-semibold text-[#141413] leading-snug">
                              {conn.counterpart_name}
                            </h2>
                          </div>

                          <div className="flex items-center gap-2 shrink-0 text-[11px] tabular-nums">
                            {range && (
                              <span className="text-[#6B6965]">{range}</span>
                            )}
                            <span
                              title={`Freshness ${Math.round(conn.freshness * 100)}%`}
                              className={`font-semibold px-1.5 py-0.5 rounded border ${
                                isFresh
                                  ? 'text-[#C93B1E] bg-[#FFF1ED] border-[#F2C6BC]'
                                  : 'text-[#6B6965] bg-[#F5F4F0] border-[#E5E3DD]'
                              }`}
                            >
                              {conn.weight.toFixed(2)}
                            </span>
                          </div>
                        </div>

                        {(cpLocation || conn.description) && (
                          <div className="flex flex-wrap items-center gap-x-2 gap-y-0.5 text-[11.5px] text-[#6B6965]">
                            {conn.description && <span>{conn.description}</span>}
                            {cpLocation && (
                              <span className="inline-flex items-center gap-0.5">
                                <MapPinIcon className="w-3 h-3 text-[#9C988F]" />
                                {cpLocation}
                              </span>
                            )}
                          </div>
                        )}

                        {conn.counterpart_description && (
                          <p className="text-[12.5px] text-[#5E5C57] leading-snug line-clamp-2">
                            {conn.counterpart_description}
                          </p>
                        )}

                        {conn.sources && conn.sources.length > 0 && (
                          <div className="pt-0.5 flex flex-wrap items-center gap-1.5">
                            {conn.sources.map((src) => (
                              <a
                                key={src.id}
                                href={src.url}
                                target="_blank"
                                rel="noopener noreferrer"
                                className="inline-flex items-center gap-0.5 text-[10.5px] font-medium text-[#6B6965] hover:text-[#E54D2E] bg-[#F5F4F0] hover:bg-[#FFF1ED] border border-[#E5E3DD] hover:border-[#F2C6BC] px-1.5 py-0.5 rounded transition-colors"
                              >
                                <span>
                                  {formatSourceLabel(src.source_name, src.title)}
                                </span>
                                <ArrowUpRightIcon className="w-2.5 h-2.5" />
                              </a>
                            ))}
                          </div>
                        )}
                      </li>
                    );
                  })}
                </ol>
              )}
            </section>
          </>
        )}
      </main>
    </div>
  );
}

export default function PersonDetailPage() {
  return (
    <Suspense
      fallback={
        <div className="min-h-screen bg-[#F7F6F3] text-[#141413] flex items-center justify-center text-xs text-[#6B6965]">
          Loading...
        </div>
      }
    >
      <PersonDetailContent />
    </Suspense>
  );
}
