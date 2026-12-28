'use client';

import { Suspense, useState, useEffect, useCallback } from 'react';
import Link from 'next/link';
import { useRouter, useSearchParams } from 'next/navigation';
import {
  MagnifyingGlassIcon,
  ArrowUpRightIcon,
  XMarkIcon,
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

function formatEventCount(breakdown?: Record<string, number>): string | null {
  if (!breakdown) return null;
  const n = breakdown.event || 0;
  if (n <= 0) return null;
  return `${n} ${n === 1 ? 'event' : 'events'}`;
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
        connection_entity_type: 'event',
        dynamic_connections: 'true',
        max_connections_per_entity: '10',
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
          throw new Error('Unable to load people right now. Please try again.');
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
        setError('Unable to load people right now. Please try again.');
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
        throw new Error('Unable to load more people right now. Please try again.');
      }
      const data: PaginatedPeopleResponse = await res.json();
      setPeople((prev) => [...prev, ...data.items]);
      setTotal(data.total);
      setPage(data.page);
      setTotalPages(data.total_pages);
    } catch {
      setError('Unable to load more people right now. Please try again.');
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
      {/* Uniform Fixed-Height Top Header */}
      <header className="sticky top-0 z-20 h-12 border-b border-[#E5E3DD] bg-white/90 backdrop-blur-md">
        <div className="w-full max-w-3xl h-full mx-auto px-4 sm:px-6 flex items-center justify-between gap-4">
          <div className="flex items-center gap-2 min-w-0">
            <h1 className="text-[16px] font-bold tracking-[-0.025em] text-[#141413] leading-none">
              catch
            </h1>
            <span className="text-[#D4D1C9] text-xs leading-none select-none">
              /
            </span>
            <span className="text-xs font-medium text-[#6B6965] leading-none">
              People
            </span>
          </div>

          <span className="inline-flex items-center h-6 px-2 rounded bg-[#F3F2EE] border border-[#E5E3DD] text-[11px] font-medium tabular-nums text-[#6B6965] leading-none shrink-0">
            {total.toLocaleString()} {total === 1 ? 'person' : 'people'}
          </span>
        </div>
      </header>

      {/* Aligned Single-Column People Feed */}
      <main className="flex-1 w-full max-w-3xl mx-auto px-4 sm:px-6 py-5 space-y-4">
        {/* Search + Scope Controls */}
        <section className="space-y-2.5">
          <div className="relative">
            <MagnifyingGlassIcon className="w-4 h-4 text-[#8A8780] absolute left-3 top-1/2 -translate-y-1/2 pointer-events-none" />
            <input
              type="text"
              value={searchInput}
              onChange={(e) => setSearchInput(e.target.value)}
              placeholder="Filter people..."
              aria-label="Search people"
              className="w-full h-9 bg-white border border-[#E5E3DD] rounded-md pl-9 pr-9 text-[13px] text-[#141413] placeholder:text-[#9C988F] focus:outline-none focus:border-[#E54D2E] focus:ring-2 focus:ring-[#E54D2E]/15 transition-all"
            />
            {searchInput && (
              <button
                type="button"
                onClick={() => setSearchInput('')}
                aria-label="Clear search"
                className="absolute right-2.5 top-1/2 -translate-y-1/2 p-0.5 text-[#8A8780] hover:text-[#141413] cursor-pointer"
              >
                <XMarkIcon className="w-4 h-4" />
              </button>
            )}
          </div>

          <div
            role="group"
            aria-label="Geographic scope filters"
            className="flex flex-wrap items-center gap-1.5"
          >
            {SCOPE_OPTIONS.map((opt) => {
              const isActive = activeScope === opt.id;
              return (
                <button
                  key={opt.id || 'world'}
                  type="button"
                  aria-pressed={isActive}
                  onClick={() => setActiveScope(opt.id)}
                  className={`inline-flex items-center h-7 px-2.5 rounded-md text-xs font-medium leading-none border transition-colors cursor-pointer ${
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
        </section>

        {/* Error Banner */}
        {error && (
          <div
            role="alert"
            className="rounded-md border border-[#F2C6BC] bg-[#FFF5F2] px-4 py-2.5 text-xs text-[#A82B13] flex items-center justify-between gap-3"
          >
            <span>{error}</span>
            <button
              type="button"
              onClick={handleRetry}
              className="inline-flex items-center h-7 px-3 rounded bg-[#E54D2E] hover:bg-[#CF3E21] text-white text-[11px] font-semibold cursor-pointer transition-colors shrink-0"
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
              <div key={idx} className="px-4 py-3.5 space-y-2 animate-pulse">
                <div className="flex items-center justify-between gap-4">
                  <div className="h-4 w-2/5 rounded bg-[#EFECE6]" />
                  <div className="h-5 w-24 rounded bg-[#F3F2EE]" />
                </div>
                <div className="h-3.5 w-full rounded bg-[#F5F4F0]" />
                <div className="flex gap-1.5">
                  <div className="h-6 w-24 rounded bg-[#F5F4F0]" />
                  <div className="h-6 w-28 rounded bg-[#F5F4F0]" />
                </div>
              </div>
            ))}
          </div>
        ) : error && people.length === 0 ? null : people.length === 0 ? (
          <div className="rounded-lg border border-[#E5E3DD] bg-white px-4 py-10 text-center space-y-1">
            <p className="text-sm font-semibold text-[#141413]">
              No matching people
            </p>
            <p className="text-xs text-[#6B6965]">
              {debouncedSearch || activeScope
                ? 'Try a different filter or search term.'
                : 'Nothing to show right now. Please check back later.'}
            </p>
          </div>
        ) : (
          <ol className="rounded-lg border border-[#E5E3DD] bg-white divide-y divide-[#EFECE6] overflow-hidden shadow-[0_1px_2px_rgba(20,20,19,0.03)]">
            {people.map((person) => {
              const lifespan = formatLifespan(
                person.occurred_at,
                person.ended_at
              );
              const eventCountLabel = formatEventCount(
                person.connection_breakdown
              );
              const topConnections = (person.top_connections ?? []).filter(
                (c) => c.counterpart_type === 'event'
              );
              const totalEvents =
                person.connection_breakdown?.event ?? topConnections.length;
              const extraCount = Math.max(
                0,
                totalEvents - topConnections.length
              );
              const wikipediaSource = (person.sources ?? []).find(
                (s) => s.source_name.toLowerCase() === 'wikipedia'
              );
              const personHref = `/person?id=${encodeURIComponent(person.id)}`;

              return (
                <li
                  key={person.id}
                  className="px-4 py-3.5 hover:bg-[#FAF9F7] transition-colors space-y-2"
                >
                  {/* Top row: strictly aligned left block & right score block */}
                  <div className="flex items-start justify-between gap-3">
                    <div className="flex flex-wrap items-center gap-x-2 gap-y-1 min-w-0 flex-1">
                      <Link
                        href={personHref}
                        className="text-[14px] font-semibold tracking-[-0.015em] text-[#141413] hover:text-[#E54D2E] leading-5 truncate transition-colors"
                      >
                        {person.name}
                      </Link>
                      {lifespan && (
                        <span className="text-[11px] font-medium tabular-nums text-[#8A8780] leading-5 shrink-0">
                          {lifespan}
                        </span>
                      )}
                      {wikipediaSource && (
                        <a
                          href={wikipediaSource.url}
                          target="_blank"
                          rel="noopener noreferrer"
                          className="inline-flex items-center h-5 px-1.5 gap-0.5 rounded text-[11px] font-medium leading-none text-[#6B6965] hover:text-[#E54D2E] bg-[#F5F4F0] hover:bg-[#FFF1ED] border border-[#E5E3DD] hover:border-[#F2C6BC] transition-colors shrink-0"
                        >
                          <span>Wikipedia</span>
                          <ArrowUpRightIcon className="w-2.5 h-2.5 shrink-0" />
                        </a>
                      )}
                    </div>

                    <div className="flex items-center gap-2 shrink-0">
                      {eventCountLabel && (
                        <span className="hidden sm:inline text-[11px] text-[#6B6965] tabular-nums leading-5">
                          {eventCountLabel}
                        </span>
                      )}
                      <span
                        title={`Freshness-weighted score across ${person.connection_count} links`}
                        className="inline-flex items-center h-5 px-1.5 rounded text-[11px] font-semibold tabular-nums leading-none text-[#C93B1E] bg-[#FFF1ED] border border-[#F2C6BC]"
                      >
                        {person.relevance_score.toFixed(1)}
                      </span>
                    </div>
                  </div>

                  {person.description && (
                    <p className="text-[13px] text-[#5E5C57] leading-relaxed line-clamp-2">
                      {person.description}
                    </p>
                  )}

                  {/* Dynamic freshest events preview (events only, no external links) */}
                  {topConnections.length > 0 && (
                    <div className="flex flex-wrap items-center gap-1.5">
                      {topConnections.map((conn) => {
                        const range = formatConnectionRange(conn);
                        const isFresh = conn.freshness >= 0.30;
                        return (
                          <span
                            key={conn.id}
                            title={`Freshness ${Math.round(conn.freshness * 100)}%`}
                            className={`inline-flex items-center h-6 px-2 gap-1.5 rounded text-[11px] leading-none border ${
                              isFresh
                                ? 'bg-[#FFF5F2] border-[#F0C8BD] text-[#141413] font-medium'
                                : 'bg-[#F5F4F0] border-[#E5E3DD] text-[#5E5C57]'
                            }`}
                          >
                            <span
                              className={`w-1.5 h-1.5 rounded-full shrink-0 ${
                                isFresh ? 'bg-[#E54D2E]' : 'bg-[#B7B3AA]'
                              }`}
                            />
                            <span className="truncate max-w-[220px]">
                              {conn.counterpart_name}
                            </span>
                            {range && (
                              <span className="text-[10px] tabular-nums text-[#8A8780]">
                                {range}
                              </span>
                            )}
                          </span>
                        );
                      })}
                      {extraCount > 0 && (
                        <span className="inline-flex items-center h-6 px-1 text-[11px] text-[#8A8780] tabular-nums">
                          +{extraCount} more
                        </span>
                      )}
                    </div>
                  )}
                </li>
              );
            })}
          </ol>
        )}

        {/* Load More */}
        {!isLoading && hasMore && (
          <div className="pt-1 pb-4 flex justify-center">
            <button
              type="button"
              onClick={handleLoadMore}
              disabled={isLoadingMore}
              className="inline-flex items-center h-8 px-4 rounded-md bg-white hover:bg-[#F3F2EE] disabled:opacity-50 border border-[#D8D5CD] text-[#141413] text-xs font-semibold shadow-2xs cursor-pointer transition-colors"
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
