'use client';

import { Suspense, useState, useEffect, useCallback, useRef } from 'react';
import Link from 'next/link';
import { useRouter, useSearchParams } from 'next/navigation';
import { MagnifyingGlassIcon, XMarkIcon } from '@heroicons/react/24/outline';
import { LoadingSpinner } from './components/LoadingSpinner';
import { FeedPerson, PaginatedPeopleResponse } from './types';
import {
  API_URL,
  decodeDisplayText,
  formatEventDateSpan,
  formatFullDate,
} from './lib/format';
import { fetchWithTimeout, isAbortError } from './lib/fetch';
import {
  AuthUser,
  fetchCurrentUser,
  isAdminOrModerator,
} from './lib/auth';

const PAGE_SIZE = 30;
const MAX_EVENTS_SHOWN = 3;

const SCOPE_OPTIONS: { id: string; label: string }[] = [
  { id: '', label: 'World' },
  { id: 'EUROPE', label: 'Europe' },
  { id: 'US', label: 'US' },
  { id: 'POLAND', label: 'Poland' },
];

const VALID_SCOPES = new Set(SCOPE_OPTIONS.map((o) => o.id));

function PeopleFeedContent() {
  const router = useRouter();
  const searchParams = useSearchParams();

  const initialScopeRaw = (searchParams.get('scope') || '').toUpperCase();
  const initialScope = VALID_SCOPES.has(initialScopeRaw) ? initialScopeRaw : '';
  const initialQuery = searchParams.get('q') || '';

  const [currentUser, setCurrentUser] = useState<AuthUser | null>(null);
  const [searchInput, setSearchInput] = useState(initialQuery);
  const [debouncedSearch, setDebouncedSearch] = useState(initialQuery.trim());
  const [activeScope, setActiveScope] = useState(initialScope);

  const [people, setPeople] = useState<FeedPerson[]>([]);
  const [page, setPage] = useState(1);
  const [totalPages, setTotalPages] = useState(1);

  const [isLoading, setIsLoading] = useState(true);
  const [isUpdating, setIsUpdating] = useState(false);
  const [isLoadingMore, setIsLoadingMore] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [reloadTick, setReloadTick] = useState(0);
  const loadMoreControllerRef = useRef<AbortController | null>(null);
  const lastSyncedQueryRef = useRef<string | null>(null);

  const isSearchPending = searchInput.trim() !== debouncedSearch;
  const showFilterSpinner = !isLoading && (isUpdating || isSearchPending);

  useEffect(() => {
    let active = true;
    fetchCurrentUser().then((u) => {
      if (active) setCurrentUser(u);
    });
    return () => {
      active = false;
    };
  }, []);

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
    if (lastSyncedQueryRef.current === null) {
      lastSyncedQueryRef.current = qs;
      return;
    }
    if (qs !== lastSyncedQueryRef.current) {
      lastSyncedQueryRef.current = qs;
      router.replace(qs ? `/?${qs}` : '/', { scroll: false });
    }
  }, [activeScope, debouncedSearch, router]);

  const buildUrl = useCallback(
    (targetPage: number, query: string, scope: string) => {
      const params = new URLSearchParams({
        sort: 'relevance',
        include_connections: 'true',
        include_breakdown: 'false',
        connection_entity_type: 'event',
        dynamic_connections: 'true',
        max_connections_per_entity: String(MAX_EVENTS_SHOWN),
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
    loadMoreControllerRef.current?.abort();
    loadMoreControllerRef.current = null;
    const controller = new AbortController();
    let cancelled = false;

    const loadInitial = async () => {
      setIsUpdating(true);
      setIsLoadingMore(false);
      try {
        const res = await fetchWithTimeout(
          buildUrl(1, debouncedSearch, activeScope),
          {
            signal: controller.signal,
            cache: 'no-store',
          }
        );
        if (!res.ok) {
          throw new Error('Unable to load people right now. Please try again.');
        }
        const data: PaginatedPeopleResponse = await res.json();
        if (cancelled) return;
        setPeople(data.items);
        setPage(data.page);
        setTotalPages(data.total_pages);
        setError(null);
      } catch (err: unknown) {
        if (cancelled || isAbortError(err)) {
          return;
        }
        setError('Unable to load people right now. Please try again.');
      } finally {
        if (!cancelled) {
          setIsLoading(false);
          setIsUpdating(false);
        }
      }
    };

    loadInitial();
    return () => {
      cancelled = true;
      controller.abort();
      loadMoreControllerRef.current?.abort();
    };
  }, [debouncedSearch, activeScope, buildUrl, reloadTick]);

  const handleLoadMore = async () => {
    if (isLoadingMore || page >= totalPages) return;
    loadMoreControllerRef.current?.abort();
    const controller = new AbortController();
    loadMoreControllerRef.current = controller;
    setIsLoadingMore(true);
    setError(null);
    try {
      const res = await fetchWithTimeout(
        buildUrl(page + 1, debouncedSearch, activeScope),
        {
          signal: controller.signal,
          cache: 'no-store',
        }
      );
      if (!res.ok) {
        throw new Error('Unable to load more people right now. Please try again.');
      }
      const data: PaginatedPeopleResponse = await res.json();
      if (controller.signal.aborted) return;
      setPeople((prev) => [...prev, ...data.items]);
      setPage(data.page);
      setTotalPages(data.total_pages);
    } catch (err: unknown) {
      if (isAbortError(err)) return;
      setError('Unable to load more people right now. Please try again.');
    } finally {
      if (loadMoreControllerRef.current === controller) {
        loadMoreControllerRef.current = null;
        setIsLoadingMore(false);
      }
    }
  };

  const handleRetry = () => {
    setIsLoading(true);
    setError(null);
    setReloadTick((t) => t + 1);
  };

  const hasMore = page < totalPages;
  const showAdminLink = isAdminOrModerator(currentUser);

  return (
    <div className="min-h-screen bg-[#F7F6F3] text-[#141413] flex flex-col selection:bg-[#E54D2E]/15">
      {/* Minimal Fixed-Height Top Header */}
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

          <div className="flex items-center gap-3 shrink-0">
            {showAdminLink && (
              <Link
                href="/admin"
                className="text-xs font-medium text-[#E54D2E] hover:text-[#C93B1E] transition-colors"
              >
                Admin
              </Link>
            )}
            <Link
              href="/account"
              className="text-xs font-medium text-[#5E5C57] hover:text-[#141413] transition-colors"
            >
              {currentUser ? currentUser.name : 'Log in'}
            </Link>
          </div>
        </div>
      </header>

      {/* Simplified Single-Column People Feed */}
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
            {showFilterSpinner && (
              <LoadingSpinner label="Updating results" className="ml-1" />
            )}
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
              <div key={idx} className="px-4 py-4 space-y-2 animate-pulse">
                <div className="h-4 w-1/3 rounded bg-[#EFECE6]" />
                <div className="h-3.5 w-full rounded bg-[#F5F4F0]" />
                <div className="space-y-1.5 pt-1">
                  <div className="h-3 w-3/4 rounded bg-[#F5F4F0]" />
                  <div className="h-3 w-2/3 rounded bg-[#F5F4F0]" />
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
          <ol
            className={`rounded-lg border border-[#E5E3DD] bg-white divide-y divide-[#EFECE6] overflow-hidden shadow-[0_1px_2px_rgba(20,20,19,0.03)] transition-opacity ${
              isUpdating ? 'opacity-60' : 'opacity-100'
            }`}
          >
            {people.map((person) => {
              const birthday = formatFullDate(person.occurred_at);
              const deathDate = formatFullDate(person.ended_at);
              const lifeLabel =
                birthday && deathDate
                  ? `Born ${birthday} · Died ${deathDate}`
                  : birthday
                    ? `Born ${birthday}`
                    : deathDate
                      ? `Died ${deathDate}`
                      : null;
              const pastEvents = (person.top_connections ?? [])
                .filter((c) => c.counterpart_type === 'event')
                .slice(0, MAX_EVENTS_SHOWN);
              const personHref = `/person?id=${encodeURIComponent(person.id)}`;

              return (
                <li key={person.id}>
                  {/* Entire person tile is clickable to open the detail page */}
                  <Link
                    href={personHref}
                    prefetch={false}
                    aria-label={person.name}
                    className="group block px-4 py-3.5 hover:bg-[#FAF9F7] focus:outline-none focus:bg-[#FAF9F7] transition-colors space-y-2 cursor-pointer"
                  >
                    {/* Name + Fiction badge + Birthday (and Date of Death if deceased) */}
                    <div className="flex items-baseline justify-between gap-3">
                      <span className="flex items-center gap-2 min-w-0">
                        <span className="text-[14px] font-semibold tracking-[-0.015em] text-[#141413] group-hover:text-[#E54D2E] leading-5 truncate transition-colors">
                          {decodeDisplayText(person.name)}
                        </span>
                        {person.is_fictional && (
                          <span className="inline-flex items-center h-4 px-1.5 rounded text-[10px] uppercase tracking-wider font-semibold leading-none bg-amber-50 text-amber-800 border border-amber-200 shrink-0">
                            Fiction
                          </span>
                        )}
                      </span>
                      {lifeLabel && (
                        <span className="text-[11px] font-medium tabular-nums text-[#8A8780] leading-5 shrink-0">
                          {lifeLabel}
                        </span>
                      )}
                    </div>

                    {/* Description */}
                    {person.description && (
                      <p className="text-[13px] text-[#5E5C57] leading-relaxed line-clamp-2">
                        {decodeDisplayText(person.description)}
                      </p>
                    )}

                    {/* Up to 3 past events in a clean vertical list */}
                    {pastEvents.length > 0 && (
                      <ul
                        aria-label={`Recent events for ${person.name}`}
                        className="pt-0.5 space-y-1 border-t border-[#F3F2EE]"
                      >
                        {pastEvents.map((conn) => {
                          const dateLabel = formatEventDateSpan(
                            conn.start_time || conn.counterpart_occurred_at,
                            conn.end_time || conn.counterpart_ended_at,
                            conn.is_ongoing
                          );
                          const eventHref = `/event?id=${encodeURIComponent(conn.counterpart_id)}&from_person=${encodeURIComponent(person.id)}`;
                          return (
                            <li
                              key={conn.id}
                              onClick={(e) => {
                                e.preventDefault();
                                e.stopPropagation();
                                router.push(eventHref);
                              }}
                              className="flex items-start justify-between gap-3 pt-1 text-[12px] leading-snug rounded hover:text-[#E54D2E] transition-colors cursor-pointer"
                            >
                              <span className="flex items-start gap-2 min-w-0 text-[#2E2D2A] hover:text-[#E54D2E] hover:underline">
                                <span className="w-1.5 h-1.5 mt-1.5 rounded-full bg-[#D4D1C9] shrink-0" />
                                <span className="line-clamp-2">
                                  {decodeDisplayText(conn.counterpart_name)}
                                </span>
                              </span>
                              {dateLabel && (
                                <span className="text-[11px] tabular-nums text-[#8A8780] shrink-0">
                                  {dateLabel}
                                </span>
                              )}
                            </li>
                          );
                        })}
                      </ul>
                    )}
                  </Link>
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
              className="inline-flex items-center gap-2 h-8 px-4 rounded-md bg-white hover:bg-[#F3F2EE] disabled:opacity-50 border border-[#D8D5CD] text-[#141413] text-xs font-semibold shadow-2xs cursor-pointer transition-colors"
            >
              {isLoadingMore ? (
                <LoadingSpinner label="Loading more..." showLabel />
              ) : (
                'Load more'
              )}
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
