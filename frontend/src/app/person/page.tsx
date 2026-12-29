'use client';

import { Suspense, useCallback, useEffect, useRef, useState } from 'react';
import Link from 'next/link';
import { useRouter, useSearchParams } from 'next/navigation';
import {
  ArrowLeftIcon,
  ArrowUpRightIcon,
  ChevronLeftIcon,
  ChevronRightIcon,
} from '@heroicons/react/24/outline';
import {
  FeedPerson,
  PaginatedConnectionsResponse,
  WeightedConnection,
} from '../types';
import {
  API_URL,
  formatDateSpan,
  formatFullDate,
  formatRelationLabel,
  formatSourceLabel,
} from '../lib/format';

const CONNECTIONS_PAGE_SIZE = 15;

const TAB_OPTIONS: { id: string; label: string }[] = [
  { id: 'all', label: 'All' },
  { id: 'event', label: 'Events' },
  { id: 'publication', label: 'Publications' },
  { id: 'organization', label: 'Organizations' },
  { id: 'place', label: 'Places' },
];

const VALID_TABS = new Set(TAB_OPTIONS.map((t) => t.id));

function PersonDetailContent() {
  const router = useRouter();
  const searchParams = useSearchParams();
  const personId = searchParams.get('id')?.trim() || '';
  const tabRaw = (searchParams.get('tab') || 'all').toLowerCase();
  const activeTab = VALID_TABS.has(tabRaw) ? tabRaw : 'all';
  const pageRaw = Number.parseInt(searchParams.get('page') || '1', 10);
  const currentPage = Number.isFinite(pageRaw) && pageRaw >= 1 ? pageRaw : 1;

  const [person, setPerson] = useState<FeedPerson | null>(null);
  const [isLoadingPerson, setIsLoadingPerson] = useState(Boolean(personId));
  const [personError, setPersonError] = useState<string | null>(
    personId
      ? null
      : 'This person could not be found. Select someone from the People list.'
  );
  const [reloadTick, setReloadTick] = useState(0);

  const [connections, setConnections] = useState<WeightedConnection[]>([]);
  const [totalPages, setTotalPages] = useState(1);
  const [isLoadingConnections, setIsLoadingConnections] = useState(
    Boolean(personId)
  );
  const [connectionsError, setConnectionsError] = useState<string | null>(null);
  const [connectionsReloadTick, setConnectionsReloadTick] = useState(0);
  const connectionsCacheRef = useRef<Map<string, PaginatedConnectionsResponse>>(
    new Map()
  );
  const prefetchingKeysRef = useRef<Set<string>>(new Set());

  const buildConnectionsUrl = useCallback(
    (targetPersonId: string, tab: string, page: number) => {
      const params = new URLSearchParams({
        page: String(page),
        page_size: String(CONNECTIONS_PAGE_SIZE),
        include_sources: 'true',
      });
      if (tab !== 'all') {
        params.set('entity_type', tab);
      }
      return `${API_URL}/api/persons/${encodeURIComponent(targetPersonId)}/connections?${params.toString()}`;
    },
    []
  );

  const prefetchConnections = useCallback(
    (tab: string, page: number) => {
      if (!personId) return;
      const cacheKey = `${personId}:${tab}:${page}`;
      if (
        connectionsCacheRef.current.has(cacheKey) ||
        prefetchingKeysRef.current.has(cacheKey)
      ) {
        return;
      }
      prefetchingKeysRef.current.add(cacheKey);
      fetch(buildConnectionsUrl(personId, tab, page))
        .then((res) => (res.ok ? res.json() : null))
        .then((data: PaginatedConnectionsResponse | null) => {
          if (data && Array.isArray(data.items)) {
            connectionsCacheRef.current.set(cacheKey, data);
          }
        })
        .catch(() => {
          // Best-effort hover prefetch; ignore transient errors
        })
        .finally(() => {
          prefetchingKeysRef.current.delete(cacheKey);
        });
    },
    [personId, buildConnectionsUrl]
  );

  useEffect(() => {
    if (!personId) return;
    const controller = new AbortController();
    let cancelled = false;

    const loadPerson = async () => {
      try {
        const res = await fetch(
          `${API_URL}/api/persons/${encodeURIComponent(personId)}`,
          { signal: controller.signal }
        );
        if (res.status === 404) {
          throw new Error('not_found');
        }
        if (!res.ok) {
          throw new Error('server_error');
        }
        const data: FeedPerson = await res.json();
        if (cancelled) return;
        setPerson(data);
        setPersonError(null);
      } catch (err: unknown) {
        if (
          cancelled ||
          (err instanceof DOMException && err.name === 'AbortError')
        ) {
          return;
        }
        if (err instanceof Error && err.message === 'not_found') {
          setPersonError('Person not found.');
        } else {
          setPersonError(
            'Unable to load person details right now. Please try again.'
          );
        }
      } finally {
        if (!cancelled) {
          setIsLoadingPerson(false);
        }
      }
    };

    loadPerson();
    return () => {
      cancelled = true;
      controller.abort();
    };
  }, [personId, reloadTick]);

  useEffect(() => {
    if (!personId) return;
    const cacheKey = `${personId}:${activeTab}:${currentPage}`;
    const cached = connectionsCacheRef.current.get(cacheKey);
    if (cached) {
      setConnections(cached.items);
      setTotalPages(cached.total_pages);
      setConnectionsError(null);
      setIsLoadingConnections(false);
      return;
    }

    const controller = new AbortController();
    let cancelled = false;

    const loadConnections = async () => {
      try {
        const res = await fetch(
          buildConnectionsUrl(personId, activeTab, currentPage),
          { signal: controller.signal }
        );
        if (!res.ok) {
          throw new Error('server_error');
        }
        const data: PaginatedConnectionsResponse = await res.json();
        if (cancelled) return;
        connectionsCacheRef.current.set(cacheKey, data);
        setConnections(data.items);
        setTotalPages(data.total_pages);
        setConnectionsError(null);
      } catch (err: unknown) {
        if (
          cancelled ||
          (err instanceof DOMException && err.name === 'AbortError')
        ) {
          return;
        }
        setConnectionsError(
          'Unable to load linked items right now. Please try again.'
        );
      } finally {
        if (!cancelled) {
          setIsLoadingConnections(false);
        }
      }
    };

    loadConnections();
    return () => {
      cancelled = true;
      controller.abort();
    };
  }, [
    personId,
    activeTab,
    currentPage,
    connectionsReloadTick,
    buildConnectionsUrl,
  ]);

  const navigateWithParams = (nextTab: string, nextPage: number) => {
    const params = new URLSearchParams();
    if (personId) params.set('id', personId);
    if (nextTab !== 'all') params.set('tab', nextTab);
    if (nextPage > 1) params.set('page', String(nextPage));
    const nextCacheKey = `${personId}:${nextTab}:${nextPage}`;
    if (!connectionsCacheRef.current.has(nextCacheKey)) {
      setIsLoadingConnections(true);
    }
    router.replace(`/person?${params.toString()}`, { scroll: false });
  };

  return (
    <div className="min-h-screen bg-[#F7F6F3] text-[#141413] flex flex-col selection:bg-[#E54D2E]/15">
      {/* Uniform Fixed-Height Top Header (exact match with People Feed) */}
      <header className="sticky top-0 z-20 h-12 border-b border-[#E5E3DD] bg-white/90 backdrop-blur-md">
        <div className="w-full max-w-3xl h-full mx-auto px-4 sm:px-6 flex items-center gap-2 min-w-0">
          <Link
            href="/"
            className="inline-flex items-center gap-1.5 text-xs font-medium text-[#6B6965] hover:text-[#141413] leading-none transition-colors shrink-0"
          >
            <ArrowLeftIcon className="w-3.5 h-3.5 shrink-0" />
            <span>People</span>
          </Link>
          <span className="text-[#D4D1C9] text-xs leading-none select-none">
            /
          </span>
          <span className="text-xs font-semibold text-[#141413] leading-none truncate">
            {person ? person.name : 'Person'}
          </span>
        </div>
      </header>

      <main className="flex-1 w-full max-w-3xl mx-auto px-4 sm:px-6 py-5 space-y-4">
        {isLoadingPerson ? (
          <div
            className="rounded-lg border border-[#E5E3DD] bg-white px-4 py-4 space-y-2.5 animate-pulse"
            aria-label="Loading person details"
          >
            <div className="h-6 w-1/2 rounded bg-[#EFECE6]" />
            <div className="h-14 w-full rounded bg-[#F5F4F0]" />
          </div>
        ) : personError || !person ? (
          <div
            role="alert"
            className="rounded-lg border border-[#F2C6BC] bg-[#FFF5F2] px-4 py-4 space-y-2.5"
          >
            <p className="text-sm font-semibold text-[#A82B13]">
              {personError || 'Person not found.'}
            </p>
            <div className="flex items-center gap-3">
              {personId && personError !== 'Person not found.' && (
                <button
                  type="button"
                  onClick={() => {
                    setIsLoadingPerson(true);
                    setPersonError(null);
                    setReloadTick((t) => t + 1);
                  }}
                  className="inline-flex items-center h-7 px-3 rounded bg-[#E54D2E] hover:bg-[#CF3E21] text-white text-[11px] font-semibold cursor-pointer transition-colors"
                >
                  Retry
                </button>
              )}
              <Link
                href="/"
                className="inline-flex items-center gap-1 text-xs font-medium text-[#141413] underline"
              >
                Return to People
              </Link>
            </div>
          </div>
        ) : (
          <>
            {/* Person Profile Card: Name & Description aligned to the exact 16px card grid */}
            <section className="rounded-lg border border-[#E5E3DD] bg-white px-4 py-4 space-y-2 shadow-[0_1px_2px_rgba(20,20,19,0.03)]">
              <div className="flex flex-wrap items-center gap-2">
                <h1 className="text-lg font-bold tracking-[-0.025em] text-[#141413] leading-snug">
                  {person.name}
                </h1>
                {person.is_fictional && (
                  <span className="inline-flex items-center h-5 px-2 rounded text-[10px] uppercase tracking-wider font-semibold leading-none bg-amber-50 text-amber-800 border border-amber-200">
                    Fiction
                  </span>
                )}
              </div>
              {person.description && (
                <p className="text-[13.5px] text-[#3F3E3B] leading-relaxed">
                  {person.description}
                </p>
              )}
            </section>

            {/* Database-Paginated Linked Items */}
            <section className="space-y-2.5">
              <div
                role="tablist"
                aria-label="Linked item categories"
                className="flex flex-wrap items-center gap-1.5"
              >
                {TAB_OPTIONS.map((tab) => {
                  const isActive = activeTab === tab.id;
                  return (
                    <button
                      key={tab.id}
                      type="button"
                      role="tab"
                      aria-selected={isActive}
                      onMouseEnter={() => prefetchConnections(tab.id, 1)}
                      onFocus={() => prefetchConnections(tab.id, 1)}
                      onClick={() => navigateWithParams(tab.id, 1)}
                      className={`inline-flex items-center h-7 px-2.5 rounded-md text-xs font-medium leading-none border transition-colors cursor-pointer ${
                        isActive
                          ? 'bg-[#141413] text-white border-[#141413]'
                          : 'bg-white text-[#5E5C57] border-[#E5E3DD] hover:border-[#CFCBC2] hover:text-[#141413]'
                      }`}
                    >
                      {tab.label}
                    </button>
                  );
                })}
              </div>

              {connectionsError && (
                <div
                  role="alert"
                  className="rounded-md border border-[#F2C6BC] bg-[#FFF5F2] px-4 py-2.5 text-xs text-[#A82B13] flex items-center justify-between gap-3"
                >
                  <span>{connectionsError}</span>
                  <button
                    type="button"
                    onClick={() => {
                      connectionsCacheRef.current.delete(
                        `${personId}:${activeTab}:${currentPage}`
                      );
                      setIsLoadingConnections(true);
                      setConnectionsError(null);
                      setConnectionsReloadTick((t) => t + 1);
                    }}
                    className="inline-flex items-center h-7 px-3 rounded bg-[#E54D2E] hover:bg-[#CF3E21] text-white text-[11px] font-semibold cursor-pointer transition-colors shrink-0"
                  >
                    Retry
                  </button>
                </div>
              )}

              {isLoadingConnections ? (
                <div
                  className="rounded-lg border border-[#E5E3DD] bg-white divide-y divide-[#EFECE6]"
                  aria-label="Loading linked items"
                >
                  {Array.from({ length: 5 }).map((_, idx) => (
                    <div
                      key={idx}
                      className="px-4 py-3.5 space-y-2 animate-pulse"
                    >
                      <div className="h-4 w-2/5 rounded bg-[#EFECE6]" />
                      <div className="h-3.5 w-3/4 rounded bg-[#F5F4F0]" />
                    </div>
                  ))}
                </div>
              ) : connectionsError && connections.length === 0 ? null : connections.length === 0 ? (
                <div className="rounded-lg border border-[#E5E3DD] bg-white px-4 py-10 text-center text-xs text-[#6B6965]">
                  No linked items yet.
                </div>
              ) : (
                <ol className="rounded-lg border border-[#E5E3DD] bg-white divide-y divide-[#EFECE6] overflow-hidden shadow-[0_1px_2px_rgba(20,20,19,0.03)]">
                  {connections.map((conn) => {
                    const isEvent = conn.counterpart_type === 'event';
                    const isPublication =
                      conn.counterpart_type === 'publication';
                    const eventHref = isEvent
                      ? `/event?id=${encodeURIComponent(conn.counterpart_id)}${personId ? `&from_person=${encodeURIComponent(personId)}` : ''}`
                      : null;
                    const publishedDate = formatFullDate(
                      conn.counterpart_published_at
                    );
                    const updatedDate = formatFullDate(
                      conn.counterpart_source_updated_at
                    );
                    const range = isPublication
                      ? publishedDate ||
                        formatFullDate(conn.counterpart_occurred_at)
                      : formatDateSpan(
                          conn.start_time || conn.counterpart_occurred_at,
                          conn.end_time || conn.counterpart_ended_at,
                          conn.is_ongoing
                        );

                    return (
                      <li
                        key={conn.id}
                        onClick={
                          eventHref
                            ? (e) => {
                                const target = e.target as HTMLElement | null;
                                if (target?.closest('a, button')) {
                                  return;
                                }
                                router.push(eventHref);
                              }
                            : undefined
                        }
                        className={`px-4 py-3.5 space-y-2${
                          eventHref
                            ? ' cursor-pointer hover:bg-[#FAF9F7] transition-colors'
                            : ''
                        }`}
                      >
                        <div className="flex items-start justify-between gap-3">
                          <div className="flex flex-wrap items-center gap-2 min-w-0 flex-1">
                            {activeTab === 'all' && (
                              <span className="inline-flex items-center h-5 px-1.5 rounded text-[10px] uppercase tracking-wider font-semibold leading-none text-[#8A8780] bg-[#F5F4F0] border border-[#E5E3DD] shrink-0">
                                {formatRelationLabel(
                                  conn.label,
                                  conn.counterpart_type
                                )}
                              </span>
                            )}
                            {eventHref ? (
                              <Link
                                href={eventHref}
                                className="text-[13.5px] font-semibold text-[#141413] hover:text-[#E54D2E] leading-5 transition-colors"
                              >
                                {conn.counterpart_name}
                              </Link>
                            ) : conn.counterpart_url ? (
                              <a
                                href={conn.counterpart_url}
                                target="_blank"
                                rel="noopener noreferrer"
                                className="inline-flex items-center gap-1 text-[13.5px] font-semibold text-[#141413] hover:text-[#E54D2E] leading-5 transition-colors"
                              >
                                <span>{conn.counterpart_name}</span>
                                <ArrowUpRightIcon className="w-3 h-3 text-[#8A8780] shrink-0" />
                              </a>
                            ) : (
                              <h2 className="text-[13.5px] font-semibold text-[#141413] leading-5">
                                {conn.counterpart_name}
                              </h2>
                            )}
                            {conn.counterpart_publisher && (
                              <span className="text-[11px] font-medium text-[#8A8780] leading-5 shrink-0">
                                {conn.counterpart_publisher}
                              </span>
                            )}
                          </div>

                          {(range || updatedDate) && (
                            <div className="flex flex-col items-end gap-0.5 shrink-0">
                              {range && (
                                <span className="text-[11px] tabular-nums text-[#6B6965] leading-5">
                                  {isPublication && publishedDate
                                    ? `Published ${publishedDate}`
                                    : range}
                                </span>
                              )}
                              {updatedDate && (
                                <span className="text-[10px] tabular-nums text-[#8A8780] leading-4">
                                  Updated {updatedDate}
                                </span>
                              )}
                            </div>
                          )}
                        </div>

                        {conn.counterpart_description && (
                          <p className="text-[13px] text-[#5E5C57] leading-relaxed line-clamp-2">
                            {conn.counterpart_description}
                          </p>
                        )}

                        {conn.sources && conn.sources.length > 0 && (
                          <div className="flex flex-wrap items-center gap-1.5">
                            {conn.sources.map((src) => {
                              const srcPub = formatFullDate(src.published_at);
                              const srcUpd = formatFullDate(
                                src.source_updated_at
                              );
                              const metaParts = [
                                srcPub ? `Published ${srcPub}` : null,
                                srcUpd ? `Updated ${srcUpd}` : null,
                              ].filter(Boolean);
                              return (
                                <a
                                  key={src.id}
                                  href={src.url}
                                  target="_blank"
                                  rel="noopener noreferrer"
                                  title={
                                    metaParts.length > 0
                                      ? metaParts.join(' · ')
                                      : undefined
                                  }
                                  className="inline-flex items-center h-6 px-2 gap-1 rounded text-[11px] font-medium leading-none text-[#6B6965] hover:text-[#E54D2E] bg-[#F5F4F0] hover:bg-[#FFF1ED] border border-[#E5E3DD] hover:border-[#F2C6BC] transition-colors"
                                >
                                  <span>
                                    {formatSourceLabel(
                                      src.source_name,
                                      src.title
                                    )}
                                  </span>
                                  {srcPub && (
                                    <span className="text-[10px] tabular-nums text-[#8A8780]">
                                      · {srcPub}
                                    </span>
                                  )}
                                  {srcUpd && (
                                    <span className="text-[10px] tabular-nums text-[#8A8780]">
                                      (upd. {srcUpd})
                                    </span>
                                  )}
                                  <ArrowUpRightIcon className="w-2.5 h-2.5 shrink-0" />
                                </a>
                              );
                            })}
                          </div>
                        )}
                      </li>
                    );
                  })}
                </ol>
              )}

              {/* Flush-Aligned Database Pagination Controls */}
              {!isLoadingConnections && totalPages > 1 && (
                <nav
                  aria-label="Linked items pagination"
                  className="pt-1 pb-4 flex items-center justify-between gap-3"
                >
                  <button
                    type="button"
                    disabled={currentPage <= 1}
                    onMouseEnter={() => {
                      if (currentPage > 1) {
                        prefetchConnections(activeTab, currentPage - 1);
                      }
                    }}
                    onClick={() =>
                      navigateWithParams(
                        activeTab,
                        Math.max(1, currentPage - 1)
                      )
                    }
                    className="inline-flex items-center h-8 px-3 gap-1.5 rounded-md bg-white hover:bg-[#F3F2EE] disabled:opacity-40 disabled:cursor-not-allowed border border-[#D8D5CD] text-[#141413] text-xs font-medium leading-none cursor-pointer transition-colors"
                  >
                    <ChevronLeftIcon className="w-3.5 h-3.5 shrink-0" />
                    <span>Previous</span>
                  </button>

                  <span className="text-xs tabular-nums text-[#6B6965] leading-none">
                    Page {currentPage} of {totalPages}
                  </span>

                  <button
                    type="button"
                    disabled={currentPage >= totalPages}
                    onMouseEnter={() => {
                      if (currentPage < totalPages) {
                        prefetchConnections(activeTab, currentPage + 1);
                      }
                    }}
                    onClick={() =>
                      navigateWithParams(
                        activeTab,
                        Math.min(totalPages, currentPage + 1)
                      )
                    }
                    className="inline-flex items-center h-8 px-3 gap-1.5 rounded-md bg-white hover:bg-[#F3F2EE] disabled:opacity-40 disabled:cursor-not-allowed border border-[#D8D5CD] text-[#141413] text-xs font-medium leading-none cursor-pointer transition-colors"
                  >
                    <span>Next</span>
                    <ChevronRightIcon className="w-3.5 h-3.5 shrink-0" />
                  </button>
                </nav>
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
