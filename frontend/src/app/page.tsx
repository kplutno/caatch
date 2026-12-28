'use client';

import { Suspense, useState, useEffect, useCallback } from 'react';
import Link from 'next/link';
import { useRouter, useSearchParams } from 'next/navigation';
import {
  MagnifyingGlassIcon,
  ArrowUpRightIcon,
  XMarkIcon,
  MapPinIcon,
} from '@heroicons/react/24/outline';
import {
  FeedPerson,
  PaginatedPeopleResponse,
  WeightedConnection,
} from './types';

const API_URL = process.env.NEXT_PUBLIC_API_URL || 'http://localhost:8000';
const PAGE_SIZE = 30;

const SCOPE_OPTIONS: { id: string; label: string }[] = [
  { id: '', label: 'World' },
  { id: 'EUROPE', label: 'Europe' },
  { id: 'US', label: 'US' },
  { id: 'POLAND', label: 'Poland' },
];

const VALID_SCOPES = new Set(SCOPE_OPTIONS.map((o) => o.id));

function parseDate(iso?: string | null): Date | null {
  if (!iso) return null;
  const date = new Date(iso);
  return Number.isNaN(date.getTime()) ? null : date;
}

function formatYear(iso?: string | null): string | null {
  const d = parseDate(iso);
  return d ? String(d.getFullYear()) : null;
}

function formatLifespan(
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

function formatLocation(person: FeedPerson): string | null {
  const parts: string[] = [];
  if (person.city) parts.push(person.city);
  if (person.country_name) parts.push(person.country_name);
  else if (person.country_code) parts.push(person.country_code);
  return parts.length > 0 ? parts.join(', ') : null;
}

function formatConnectionRange(conn: WeightedConnection): string | null {
  const start = parseDate(conn.start_time || conn.counterpart_occurred_at);
  const end = parseDate(conn.end_time || conn.counterpart_ended_at);

  if (conn.is_ongoing && start) {
    return `${start.getFullYear()}–present`;
  }
  if (!start && !end) return null;
  if (start && !end) return String(start.getFullYear());
  if (!start && end) return `–${end.getFullYear()}`;
  if (start && end) {
    const sy = start.getFullYear();
    const ey = end.getFullYear();
    if (sy === ey) return String(sy);
    return `${sy}–${ey}`;
  }
  return null;
}

function formatRelationPrefix(label: string): string {
  switch (label) {
    case 'ATTENDED':
      return 'Event';
    case 'MEMBER_OF':
      return 'Org';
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
      return 'Source';
    case 'gdelt_news':
      if (title && title.includes(':')) {
        return title.split(':', 1)[0].trim() || 'News';
      }
      return 'News';
    default:
      return sourceName;
  }
}

function formatBreakdown(breakdown?: Record<string, number>): string | null {
  if (!breakdown) return null;
  const parts: string[] = [];
  const order: [string, string, string][] = [
    ['event', 'event', 'events'],
    ['organization', 'org', 'orgs'],
    ['place', 'place', 'places'],
  ];
  for (const [key, singular, plural] of order) {
    const n = breakdown[key] || 0;
    if (n > 0) parts.push(`${n} ${n === 1 ? singular : plural}`);
  }
  return parts.length > 0 ? parts.join(' · ') : null;
}

function PeopleFeedContent() {
  const router = useRouter();
  const searchParams = useSearchParams();

  const initialScopeRaw = (searchParams.get('scope') || '').toUpperCase();
  const initialScope = VALID_SCOPES.has(initialScopeRaw) ? initialScopeRaw : '';
  const initialQuery = searchParams.get('q') || '';

  const [searchInput, setSearchInput] = useState(initialQuery);
  const [debouncedSearch, setDebouncedSearch] = useState(initialQuery.trim());
  const [activeScope, setActiveScope] = useState(initialScope);

  const [people, setPeople] = useState<FeedPerson[]>([]);
  const [total, setTotal] = useState(0);
  const [page, setPage] = useState(1);
  const [totalPages, setTotalPages] = useState(1);

  const [isLoading, setIsLoading] = useState(true);
  const [isLoadingMore, setIsLoadingMore] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [reloadTick, setReloadTick] = useState(0);

  useEffect(() => {
    const timer = setTimeout(() => {
      setDebouncedSearch(searchInput.trim());
    }, 200);
    return () => clearTimeout(timer);
  }, [searchInput]);

  // Keep feed URL query params in sync so filtered views are shareable
  useEffect(() => {
    const params = new URLSearchParams();
    if (activeScope) params.set('scope', activeScope);
    if (debouncedSearch) params.set('q', debouncedSearch);
    const qs = params.toString();
    const currentQs = searchParams.toString();
    if (qs !== currentQs) {
      router.replace(qs ? `/?${qs}` : '/', { scroll: false });
    }
  }, [activeScope, debouncedSearch, router, searchParams]);

  const buildUrl = useCallback(
    (targetPage: number, query: string, scope: string) => {
      const params = new URLSearchParams({
        sort: 'relevance',
        include_sources: 'true',
        include_connections: 'true',
        page: String(targetPage),
        page_size: String(PAGE_SIZE),
      });
      if (query) {
        params.set('search', query);
      }
      if (scope) {
        params.set('scope', scope);
      }
      return `${API_URL}/api/persons?${params.toString()}`;
    },
    []
  );

  useEffect(() => {
    const controller = new AbortController();
    let cancelled = false;

    const loadInitial = async () => {
      try {
        const res = await fetch(buildUrl(1, debouncedSearch, activeScope), {
          signal: controller.signal,
        });
        if (!res.ok) {
          throw new Error(`Unable to load people (${res.status})`);
        }
        const data: PaginatedPeopleResponse = await res.json();
        if (cancelled) return;
        setPeople(data.items);
        setTotal(data.total);
        setPage(data.page);
        setTotalPages(data.total_pages);
        setError(null);
      } catch (err: unknown) {
        if (
          cancelled ||
          (err instanceof DOMException && err.name === 'AbortError')
        ) {
          return;
        }
        const message =
          err instanceof Error ? err.message : 'Failed to load people';
        setError(message);
      } finally {
        if (!cancelled) {
          setIsLoading(false);
        }
      }
    };

    loadInitial();
    return () => {
      cancelled = true;
      controller.abort();
    };
  }, [debouncedSearch, activeScope, buildUrl, reloadTick]);

  const handleLoadMore = async () => {
    if (isLoadingMore || page >= totalPages) return;
    setIsLoadingMore(true);
    setError(null);
    try {
      const res = await fetch(buildUrl(page + 1, debouncedSearch, activeScope));
      if (!res.ok) {
        throw new Error(`Unable to load people (${res.status})`);
      }
      const data: PaginatedPeopleResponse = await res.json();
      setPeople((prev) => [...prev, ...data.items]);
      setTotal(data.total);
      setPage(data.page);
      setTotalPages(data.total_pages);
    } catch (err: unknown) {
      const message =
        err instanceof Error ? err.message : 'Failed to load people';
      setError(message);
    } finally {
      setIsLoadingMore(false);
    }
  };

  const handleRetry = () => {
    setIsLoading(true);
    setError(null);
    setReloadTick((t) => t + 1);
  };

  const hasMore = page < totalPages;

  return (
    <div className="min-h-screen bg-[#F7F6F3] text-[#141413] flex flex-col selection:bg-[#E54D2E]/15">
      {/* Compact Modern Top Header */}
      <header className="sticky top-0 z-20 border-b border-[#E5E3DD] bg-white/90 backdrop-blur-md">
        <div className="max-w-3xl mx-auto px-4 py-2.5 flex items-center justify-between gap-3">
          <div className="flex items-center gap-2">
            <h1 className="text-[17px] font-bold tracking-[-0.025em] text-[#141413] leading-none">
              catch
            </h1>
            <span className="text-[#D4D1C9] select-none">/</span>
            <span className="text-xs font-medium text-[#6B6965]">People</span>
          </div>

          <div className="flex items-center gap-2">
            <span className="text-[11px] font-medium tabular-nums text-[#6B6965] bg-[#F3F2EE] border border-[#E5E3DD] px-2 py-0.5 rounded">
              {total.toLocaleString()} {total === 1 ? 'person' : 'people'}
            </span>
          </div>
        </div>
      </header>

      {/* Tight Single-Column People Feed */}
      <main className="flex-1 max-w-3xl w-full mx-auto px-4 py-4 space-y-2.5">
        {/* Compact Search Bar */}
        <div className="relative">
          <MagnifyingGlassIcon className="w-3.5 h-3.5 text-[#8A8780] absolute left-3 top-1/2 -translate-y-1/2 pointer-events-none" />
          <input
            type="text"
            value={searchInput}
            onChange={(e) => setSearchInput(e.target.value)}
            placeholder="Filter people..."
            aria-label="Search people"
            className="w-full bg-white border border-[#E5E3DD] rounded-md pl-8 pr-8 py-1.5 text-[13px] text-[#141413] placeholder:text-[#9C988F] focus:outline-none focus:border-[#E54D2E] focus:ring-2 focus:ring-[#E54D2E]/15 transition-all"
          />
          {searchInput && (
            <button
              type="button"
              onClick={() => setSearchInput('')}
              aria-label="Clear search"
              className="absolute right-2.5 top-1/2 -translate-y-1/2 text-[#8A8780] hover:text-[#141413] cursor-pointer"
            >
              <XMarkIcon className="w-3.5 h-3.5" />
            </button>
          )}
        </div>

        {/* Simple Scope Filter Pills */}
        <div
          role="group"
          aria-label="Geographic scope filters"
          className="flex flex-wrap items-center gap-1"
        >
          {SCOPE_OPTIONS.map((opt) => {
            const isActive = activeScope === opt.id;
            return (
              <button
                key={opt.id || 'world'}
                type="button"
                aria-pressed={isActive}
                onClick={() => setActiveScope(opt.id)}
                className={`px-2.5 py-0.5 rounded text-[11px] font-medium border transition-colors cursor-pointer ${
                  isActive
                    ? 'bg-[#141413] text-white border-[#141413]'
                    : 'bg-white text-[#5E5C57] border-[#E5E3DD] hover:border-[#CFCBC2] hover:text-[#141413]'
                }`}
              >
                {opt.label}
              </button>
            );
          })}
        </div>

        {/* Error Banner */}
        {error && (
          <div
            role="alert"
            className="rounded-md border border-[#F2C6BC] bg-[#FFF5F2] px-3 py-2 text-xs text-[#A82B13] flex items-center justify-between gap-2"
          >
            <span>{error}</span>
            <button
              type="button"
              onClick={handleRetry}
              className="px-2.5 py-1 rounded bg-[#E54D2E] hover:bg-[#CF3E21] text-white text-[11px] font-semibold cursor-pointer transition-colors"
            >
              Retry
            </button>
          </div>
        )}

        {/* Loading Skeleton */}
        {isLoading ? (
          <div
            className="rounded-lg border border-[#E5E3DD] bg-white divide-y divide-[#EFECE6]"
            aria-label="Loading people"
          >
            {Array.from({ length: 6 }).map((_, idx) => (
              <div key={idx} className="px-4 py-3 space-y-2 animate-pulse">
                <div className="flex items-center justify-between gap-4">
                  <div className="h-4 w-2/5 rounded bg-[#EFECE6]" />
                  <div className="h-4 w-24 rounded bg-[#F3F2EE]" />
                </div>
                <div className="h-3 w-full rounded bg-[#F5F4F0]" />
                <div className="flex gap-1.5">
                  <div className="h-5 w-24 rounded bg-[#F5F4F0]" />
                  <div className="h-5 w-28 rounded bg-[#F5F4F0]" />
                </div>
              </div>
            ))}
          </div>
        ) : people.length === 0 ? (
          <div className="rounded-lg border border-[#E5E3DD] bg-white px-6 py-10 text-center space-y-1">
            <p className="text-sm font-semibold text-[#141413]">
              No people found
            </p>
            <p className="text-xs text-[#6B6965]">
              {debouncedSearch || activeScope
                ? 'Try another filter or search query.'
                : 'Ingest data to populate people.'}
            </p>
          </div>
        ) : (
          <ol className="rounded-lg border border-[#E5E3DD] bg-white divide-y divide-[#EFECE6] overflow-hidden shadow-[0_1px_2px_rgba(20,20,19,0.03)]">
            {people.map((person) => {
              const lifespan = formatLifespan(
                person.occurred_at,
                person.ended_at
              );
              const location = formatLocation(person);
              const breakdown = formatBreakdown(person.connection_breakdown);
              const topConnections = person.top_connections ?? [];
              const extraCount = Math.max(
                0,
                person.connection_count - topConnections.length
              );
              const sources = person.sources ?? [];
              const personHref = `/person?id=${encodeURIComponent(person.id)}`;

              return (
                <li
                  key={person.id}
                  className="px-4 py-3 hover:bg-[#FAF9F7] transition-colors"
                >
                  {/* Top row: Clickable Name + lifespan + location on left, score on right */}
                  <div className="flex flex-col sm:flex-row sm:items-baseline justify-between gap-1 sm:gap-3">
                    <div className="flex flex-wrap items-baseline gap-x-2 gap-y-0.5 min-w-0">
                      <Link
                        href={personHref}
                        className="text-[14px] font-semibold tracking-[-0.015em] text-[#141413] hover:text-[#E54D2E] leading-snug truncate transition-colors"
                      >
                        {person.name}
                      </Link>
                      {lifespan && (
                        <span className="text-[11px] font-medium tabular-nums text-[#8A8780] shrink-0">
                          {lifespan}
                        </span>
                      )}
                      {location && (
                        <span className="inline-flex items-center gap-0.5 text-[11px] text-[#6B6965] shrink-0">
                          <MapPinIcon className="w-3 h-3 text-[#9C988F]" />
                          {location}
                        </span>
                      )}
                    </div>

                    <div className="flex items-center gap-1.5 shrink-0 self-start sm:self-auto">
                      {breakdown && (
                        <span className="text-[11px] text-[#6B6965] tabular-nums">
                          {breakdown}
                        </span>
                      )}
                      <span
                        title={`Freshness-weighted score across ${person.connection_count} links`}
                        className="text-[11px] font-semibold tabular-nums text-[#C93B1E] bg-[#FFF1ED] border border-[#F2C6BC] px-1.5 py-0.5 rounded"
                      >
                        {person.relevance_score.toFixed(1)}
                      </span>
                    </div>
                  </div>

                  {person.description && (
                    <Link
                      href={personHref}
                      className="mt-1 block text-[13px] text-[#5E5C57] hover:text-[#141413] leading-snug line-clamp-2 transition-colors"
                    >
                      {person.description}
                    </Link>
                  )}

                  {/* Freshness-weighted attached connections */}
                  {topConnections.length > 0 && (
                    <div className="mt-2 flex flex-wrap items-center gap-1.5">
                      {topConnections.map((conn) => {
                        const range = formatConnectionRange(conn);
                        const isFresh =
                          conn.freshness >= 0.55 || conn.is_ongoing;
                        return (
                          <Link
                            key={conn.id}
                            href={`${personHref}&tab=${encodeURIComponent(conn.counterpart_type)}`}
                            title={`Weight ${conn.weight.toFixed(2)} · Freshness ${Math.round(conn.freshness * 100)}%`}
                            className={`inline-flex items-center gap-1 text-[11px] px-1.5 py-0.5 rounded border transition-colors ${
                              isFresh
                                ? 'bg-[#FFF5F2] border-[#F0C8BD] hover:border-[#E54D2E] text-[#141413] font-medium'
                                : 'bg-[#F5F4F0] border-[#E5E3DD] hover:border-[#CFCBC2] text-[#5E5C57]'
                            }`}
                          >
                            <span
                              className={`w-1.5 h-1.5 rounded-full shrink-0 ${
                                isFresh ? 'bg-[#E54D2E]' : 'bg-[#B7B3AA]'
                              }`}
                            />
                            <span className="text-[10px] uppercase tracking-wider text-[#8A8780]">
                              {formatRelationPrefix(conn.label)}
                            </span>
                            <span className="truncate max-w-[180px]">
                              {conn.counterpart_name}
                            </span>
                            {range && (
                              <span className="text-[10px] tabular-nums text-[#8A8780]">
                                {range}
                              </span>
                            )}
                          </Link>
                        );
                      })}
                      {extraCount > 0 && (
                        <Link
                          href={personHref}
                          className="text-[11px] text-[#8A8780] hover:text-[#E54D2E] tabular-nums px-1 transition-colors"
                        >
                          +{extraCount} more
                        </Link>
                      )}
                    </div>
                  )}

                  {/* Provenance source links */}
                  {sources.length > 0 && (
                    <div className="mt-2 flex flex-wrap items-center gap-1.5">
                      {sources.map((src) => (
                        <a
                          key={src.id}
                          href={src.url}
                          target="_blank"
                          rel="noopener noreferrer"
                          className="inline-flex items-center gap-0.5 text-[11px] font-medium text-[#6B6965] hover:text-[#E54D2E] bg-[#F5F4F0] hover:bg-[#FFF1ED] border border-[#E5E3DD] hover:border-[#F2C6BC] px-1.5 py-0.5 rounded transition-colors"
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

        {/* Compact Load More */}
        {!isLoading && hasMore && (
          <div className="pt-1 pb-4 flex justify-center">
            <button
              type="button"
              onClick={handleLoadMore}
              disabled={isLoadingMore}
              className="px-4 py-1.5 rounded-md bg-white hover:bg-[#F3F2EE] disabled:opacity-50 border border-[#D8D5CD] text-[#141413] text-xs font-semibold shadow-2xs cursor-pointer transition-colors"
            >
              {isLoadingMore
                ? 'Loading...'
                : `Load more (${people.length.toLocaleString()} / ${total.toLocaleString()})`}
            </button>
          </div>
        )}
      </main>
    </div>
  );
}

export default function PeopleFeedPage() {
  return (
    <Suspense
      fallback={
        <div className="min-h-screen bg-[#F7F6F3] text-[#141413] flex items-center justify-center text-xs text-[#6B6965]">
          Loading...
        </div>
      }
    >
      <PeopleFeedContent />
    </Suspense>
  );
}
