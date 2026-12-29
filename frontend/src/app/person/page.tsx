'use client';

import { Suspense, useCallback, useEffect, useRef, useState } from 'react';
import Link from 'next/link';
import { useRouter, useSearchParams } from 'next/navigation';
import {
  ArrowLeftIcon,
  ArrowUpRightIcon,
  ChevronDownIcon,
  ChevronLeftIcon,
  ChevronRightIcon,
  ChevronUpIcon,
} from '@heroicons/react/24/outline';
import { LoadingSpinner } from '../components/LoadingSpinner';
import {
  EventDetail,
  FeedPerson,
  PaginatedConnectionsResponse,
  PaginatedEventsResponse,
  WeightedConnection,
} from '../types';
import {
  API_URL,
  decodeDisplayText,
  formatDateSpan,
  formatEventDateSpan,
  formatFullDate,
  formatSourceLabel,
  getEntityDetailHref,
  safeExternalUrl,
} from '../lib/format';

const CONNECTIONS_PAGE_SIZE = 15;
const UNWRAP_SUBEVENTS_PAGE_SIZE = 8;
const UNWRAP_PUBLICATIONS_PAGE_SIZE = 5;

const TAB_OPTIONS: { id: string; label: string }[] = [
  { id: 'event', label: 'Events' },
  { id: 'publication', label: 'Publications' },
  { id: 'organization', label: 'Organizations' },
  { id: 'place', label: 'Places' },
];

const VALID_TABS = new Set(TAB_OPTIONS.map((t) => t.id));

interface ExpandedEventDrawer {
  open: boolean;
  loading: boolean;
  loadingMore: boolean;
  loaded: boolean;
  kind: 'subevents' | 'publications';
  error: string | null;
  subevents: EventDetail[];
  publications: WeightedConnection[];
  total: number;
  page: number;
  totalPages: number;
}

function PersonDetailContent() {
  const router = useRouter();
  const searchParams = useSearchParams();
  const personId = searchParams.get('id');
  const tabRaw = searchParams.get('tab') || 'event';
  const activeTab = VALID_TABS.has(tabRaw) ? tabRaw : 'event';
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
  const [expandedEvents, setExpandedEvents] = useState<
    Record<string, ExpandedEventDrawer>
  >({});

  const buildConnectionsUrl = useCallback(
    (targetPersonId: string, tab: string, page: number) => {
      const params = new URLSearchParams({
        page: String(page),
        page_size: String(CONNECTIONS_PAGE_SIZE),
        entity_type: tab,
      });
      if (tab === 'event') {
        params.set('sort', 'smart');
        params.set('major_only', 'true');
        params.set('include_sources', 'false');
      } else {
        params.set('include_sources', 'true');
      }
      return `${API_URL}/api/persons/${encodeURIComponent(targetPersonId)}/connections?${params.toString()}`;
    },
    []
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
    const controller = new AbortController();
    let cancelled = false;

    const loadConnections = async () => {
      try {
        const res = await fetch(
          buildConnectionsUrl(personId, activeTab, currentPage),
          { signal: controller.signal, cache: 'no-store' }
        );
        if (!res.ok) {
          throw new Error('server_error');
        }
        const data: PaginatedConnectionsResponse = await res.json();
        if (cancelled) return;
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
    if (nextTab !== 'event') params.set('tab', nextTab);
    if (nextPage > 1) params.set('page', String(nextPage));
    setExpandedEvents({});
    setIsLoadingConnections(true);
    router.replace(`/person?${params.toString()}`, { scroll: false });
  };

  const fetchUnwrappedEventPage = useCallback(
    async (
      eventId: string,
      kind: 'subevents' | 'publications',
      pageNum: number,
      append: boolean
    ) => {
      setExpandedEvents((prev) => {
        const curr = prev[eventId];
        return {
          ...prev,
          [eventId]: {
            open: true,
            loading: !append,
            loadingMore: append,
            loaded: curr?.loaded || false,
            kind,
            error: null,
            subevents: curr?.subevents || [],
            publications: curr?.publications || [],
            total: curr?.total || 0,
            page: curr?.page || 1,
            totalPages: curr?.totalPages || 1,
          },
        };
      });

      try {
        if (kind === 'subevents') {
          const params = new URLSearchParams({
            page: String(pageNum),
            page_size: String(UNWRAP_SUBEVENTS_PAGE_SIZE),
          });
          if (personId) {
            params.set('person_id', personId);
          }
          const res = await fetch(
            `${API_URL}/api/events/${encodeURIComponent(eventId)}/subevents?${params.toString()}`,
            { cache: 'no-store' }
          );
          if (!res.ok) throw new Error('server_error');
          const data: PaginatedEventsResponse = await res.json();
          setExpandedEvents((prev) => {
            const existing = prev[eventId]?.subevents || [];
            const seen = new Set(existing.map((e) => e.id));
            const merged = append
              ? [...existing, ...data.items.filter((e) => !seen.has(e.id))]
              : data.items;
            return {
              ...prev,
              [eventId]: {
                open: true,
                loading: false,
                loadingMore: false,
                loaded: true,
                kind: 'subevents',
                error: null,
                subevents: merged,
                publications: [],
                total: data.total,
                page: data.page,
                totalPages: data.total_pages,
              },
            };
          });
        } else {
          const params = new URLSearchParams({
            page: String(pageNum),
            page_size: String(UNWRAP_PUBLICATIONS_PAGE_SIZE),
            group_duplicates: 'true',
          });
          const res = await fetch(
            `${API_URL}/api/events/${encodeURIComponent(eventId)}/publications?${params.toString()}`,
            { cache: 'no-store' }
          );
          if (!res.ok) throw new Error('server_error');
          const data: PaginatedConnectionsResponse = await res.json();
          setExpandedEvents((prev) => ({
            ...prev,
            [eventId]: {
              open: true,
              loading: false,
              loadingMore: false,
              loaded: true,
              kind: 'publications',
              error: null,
              subevents: [],
              publications: append
                ? [...(prev[eventId]?.publications || []), ...data.items]
                : data.items,
              total: data.total,
              page: data.page,
              totalPages: data.total_pages,
            },
          }));
        }
      } catch {
        setExpandedEvents((prev) => ({
          ...prev,
          [eventId]: {
            ...(prev[eventId] || {
              subevents: [],
              publications: [],
              total: 0,
              page: 1,
              totalPages: 1,
            }),
            open: true,
            loading: false,
            loadingMore: false,
            loaded: false,
            kind,
            error: 'Unable to load details right now.',
          },
        }));
      }
    },
    [personId]
  );

  const handleToggleUnwrapEvent = (conn: WeightedConnection) => {
    const eventId = conn.counterpart_id;
    const existing = expandedEvents[eventId];
    if (existing?.open) {
      setExpandedEvents((prev) => ({
        ...prev,
        [eventId]: { ...existing, open: false },
      }));
      return;
    }
    if (existing?.loaded) {
      setExpandedEvents((prev) => ({
        ...prev,
        [eventId]: { ...existing, open: true },
      }));
      return;
    }
    const kind: 'subevents' | 'publications' =
      conn.counterpart_is_parent_event &&
      (conn.counterpart_subevent_count || 0) > 0
        ? 'subevents'
        : 'publications';
    void fetchUnwrappedEventPage(eventId, kind, 1, false);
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
            className="rounded-lg border border-[#E5E3DD] bg-white p-5 space-y-2.5 animate-pulse"
            aria-label="Loading person details"
          >
            <div className="h-6 w-48 rounded bg-[#EFECE6]" />
            <div className="h-4 w-5/6 rounded bg-[#F5F4F0]" />
            <div className="h-4 w-2/3 rounded bg-[#F5F4F0]" />
          </div>
        ) : personError ? (
          <div
            role="alert"
            className="rounded-lg border border-[#F2C6BC] bg-[#FFF5F2] px-4 py-4 space-y-3 text-xs text-[#A82B13]"
          >
            <p>{personError}</p>
            <div className="flex items-center gap-2">
              {personId && (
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
                className="inline-flex items-center h-7 px-3 rounded bg-white hover:bg-[#F3F2EE] border border-[#D8D5CD] text-[#141413] text-[11px] font-medium transition-colors"
              >
                Back to People
              </Link>
            </div>
          </div>
        ) : person ? (
          <>
            {/* Minimal Profile Header: Name + Description */}
            <section className="rounded-lg border border-[#E5E3DD] bg-white p-5 space-y-2 shadow-[0_1px_2px_rgba(20,20,19,0.03)]">
              <div className="flex items-center gap-2 flex-wrap">
                <h1 className="text-lg font-bold tracking-[-0.025em] text-[#141413] leading-snug">
                  {person.name}
                </h1>
                {person.is_fictional && (
                  <span className="inline-flex items-center h-5 px-2 rounded text-[11px] font-medium leading-none text-[#7C3AED] bg-[#F5F3FF] border border-[#DDD6FE]">
                    Fiction
                  </span>
                )}
                {person.is_journalist && (
                  <span className="inline-flex items-center h-5 px-2 rounded text-[11px] font-medium leading-none text-[#1D4ED8] bg-[#EFF6FF] border border-[#BFDBFE]">
                    Journalist
                  </span>
                )}
              </div>
              {person.description && (
                <p className="text-[13.5px] text-[#3F3E3B] leading-relaxed">
                  {decodeDisplayText(person.description)}
                </p>
              )}
            </section>

            {/* Category Filter Tabs */}
            <div className="flex flex-wrap items-center justify-between gap-2">
              <div
                role="tablist"
                aria-label="Filter linked items by type"
                className="flex flex-wrap items-center gap-1.5"
              >
                {TAB_OPTIONS.map((tab) => {
                  const selected = activeTab === tab.id;
                  return (
                    <button
                      key={tab.id}
                      type="button"
                      role="tab"
                      aria-selected={selected}
                      onClick={() => navigateWithParams(tab.id, 1)}
                      className={`inline-flex items-center h-7 px-3 rounded-md text-xs font-medium leading-none transition-all cursor-pointer ${
                        selected
                          ? 'bg-[#141413] text-white shadow-2xs'
                          : 'bg-white text-[#5E5C57] border border-[#E5E3DD] hover:border-[#CBC7BE] hover:text-[#141413]'
                      }`}
                    >
                      {tab.label}
                    </button>
                  );
                })}
              </div>

              {isLoadingConnections && (
                <LoadingSpinner label="Loading linked items" />
              )}
            </div>

            {/* Linked Items List */}
            <section className="space-y-3">
              {connectionsError && (
                <div
                  role="alert"
                  className="rounded-lg border border-[#F2C6BC] bg-[#FFF5F2] px-4 py-3 flex items-center justify-between gap-3 text-xs text-[#A82B13]"
                >
                  <span>{connectionsError}</span>
                  <button
                    type="button"
                    onClick={() => {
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
                    const isPublication =
                      conn.counterpart_type === 'publication';
                    const isEvent = conn.counterpart_type === 'event';
                    const detailHref = getEntityDetailHref(
                      conn.counterpart_type,
                      conn.counterpart_id,
                      personId || undefined
                    );
                    const publishedDate = formatFullDate(
                      conn.counterpart_published_at
                    );
                    const updatedDate = formatFullDate(
                      conn.counterpart_source_updated_at
                    );
                    const range = isPublication
                      ? publishedDate ||
                        formatFullDate(conn.counterpart_occurred_at)
                      : isEvent
                        ? formatEventDateSpan(
                            conn.start_time || conn.counterpart_occurred_at,
                            conn.end_time || conn.counterpart_ended_at,
                            conn.is_ongoing
                          )
                        : formatDateSpan(
                            conn.start_time || conn.counterpart_occurred_at,
                            conn.end_time || conn.counterpart_ended_at,
                            conn.is_ongoing
                          );
                    const drawer = isEvent
                      ? expandedEvents[conn.counterpart_id]
                      : undefined;
                    const isExpanded = Boolean(drawer?.open);

                    return (
                      <li
                        key={conn.id}
                        onClick={
                          detailHref
                            ? (e) => {
                                const target = e.target as HTMLElement | null;
                                if (target?.closest('a, button')) {
                                  return;
                                }
                                router.push(detailHref);
                              }
                            : undefined
                        }
                        className={`px-4 py-3.5 space-y-2${
                          detailHref
                            ? ' cursor-pointer hover:bg-[#FAF9F7] transition-colors'
                            : ''
                        }`}
                      >
                        <div className="flex items-start justify-between gap-3">
                          <div className="flex flex-wrap items-center gap-2 min-w-0 flex-1">
                            {conn.counterpart_is_parent_event && (
                              <span className="inline-flex items-center h-5 px-1.5 rounded text-[10px] uppercase tracking-wider font-medium leading-none text-[#5E5C57] bg-[#F5F4F0] border border-[#E5E3DD] shrink-0">
                                Storyline
                              </span>
                            )}
                            {detailHref ? (
                              <Link
                                href={detailHref}
                                className="text-[13.5px] font-semibold text-[#141413] hover:text-[#E54D2E] leading-5 transition-colors"
                              >
                                {decodeDisplayText(conn.counterpart_name)}
                              </Link>
                            ) : (
                              <h2 className="text-[13.5px] font-semibold text-[#141413] leading-5">
                                {decodeDisplayText(conn.counterpart_name)}
                              </h2>
                            )}
                            {isEvent &&
                              (conn.counterpart_is_parent_event ||
                                conn.counterpart_event_size ||
                                conn.counterpart_event_scope) && (
                                <span className="text-[11px] tabular-nums text-[#8A8780] leading-5 shrink-0">
                                  {[
                                    conn.counterpart_event_size
                                      ? conn.counterpart_event_size[0].toUpperCase() +
                                        conn.counterpart_event_size.slice(1)
                                      : null,
                                    conn.counterpart_event_scope
                                      ? conn.counterpart_event_scope[0].toUpperCase() +
                                        conn.counterpart_event_scope.slice(1)
                                      : null,
                                    conn.counterpart_is_parent_event &&
                                    (conn.counterpart_subevent_count || 0) > 0
                                      ? `${conn.counterpart_subevent_count} events`
                                      : null,
                                  ]
                                    .filter(Boolean)
                                    .join(' · ')}
                                </span>
                              )}
                            {conn.counterpart_publisher && (
                              <span className="text-[11px] font-medium text-[#8A8780] leading-5 shrink-0">
                                {conn.counterpart_publisher}
                              </span>
                            )}
                          </div>

                          <div className="flex items-center gap-2 shrink-0">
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

                            {isEvent && (
                              <button
                                type="button"
                                aria-expanded={isExpanded}
                                aria-label={
                                  isExpanded
                                    ? `Collapse ${decodeDisplayText(conn.counterpart_name)}`
                                    : `Expand ${decodeDisplayText(conn.counterpart_name)}`
                                }
                                onClick={(e) => {
                                  e.stopPropagation();
                                  handleToggleUnwrapEvent(conn);
                                }}
                                className="inline-flex items-center justify-center w-7 h-7 rounded-md border border-[#E5E3DD] bg-white hover:bg-[#F3F2EE] hover:border-[#CBC7BE] text-[#5E5C57] hover:text-[#141413] cursor-pointer transition-colors shrink-0"
                              >
                                {isExpanded ? (
                                  <ChevronUpIcon className="w-3.5 h-3.5" />
                                ) : (
                                  <ChevronDownIcon className="w-3.5 h-3.5" />
                                )}
                              </button>
                            )}
                          </div>
                        </div>

                        {conn.counterpart_description && (
                          <p className="text-[13px] text-[#5E5C57] leading-relaxed line-clamp-2">
                            {decodeDisplayText(conn.counterpart_description)}
                          </p>
                        )}

                        {/* Dynamically loaded unwrap drawer for big events */}
                        {isEvent && isExpanded && drawer && (
                          <div
                            onClick={(e) => e.stopPropagation()}
                            className="mt-2 pt-2.5 border-t border-[#EFECE6] space-y-2"
                          >
                            {drawer.loading ? (
                              <div className="py-1">
                                <LoadingSpinner
                                  label="Loading details…"
                                  showLabel
                                />
                              </div>
                            ) : drawer.error ? (
                              <p className="text-xs text-[#A82B13]">
                                {drawer.error}
                              </p>
                            ) : drawer.kind === 'subevents' ? (
                              drawer.subevents.length === 0 ? (
                                <p className="text-xs text-[#8A8780]">
                                  No individual events linked yet.
                                </p>
                              ) : (
                                <div className="space-y-2">
                                  <ul className="space-y-1.5 pl-3 border-l-2 border-[#E5E3DD]">
                                    {drawer.subevents.map((sub) => {
                                      const subDate = formatEventDateSpan(
                                        sub.occurred_at,
                                        sub.ended_at,
                                        false
                                      );
                                      const subHref = `/event?id=${encodeURIComponent(sub.id)}${personId ? `&from_person=${encodeURIComponent(personId)}` : ''}`;
                                      return (
                                        <li
                                          key={sub.id}
                                          className="flex items-baseline justify-between gap-3 text-xs leading-snug"
                                        >
                                          <Link
                                            href={subHref}
                                            className="text-[#2E2D2A] hover:text-[#E54D2E] hover:underline min-w-0"
                                          >
                                            {decodeDisplayText(sub.name)}
                                          </Link>
                                          {(sub.country_code || subDate) && (
                                            <span className="text-[11px] tabular-nums text-[#8A8780] shrink-0">
                                              {[sub.country_code, subDate]
                                                .filter(Boolean)
                                                .join(' · ')}
                                            </span>
                                          )}
                                        </li>
                                      );
                                    })}
                                  </ul>
                                  <div className="flex items-center justify-between gap-3 pt-0.5 text-[11px]">
                                    {drawer.page < drawer.totalPages ? (
                                      <button
                                        type="button"
                                        disabled={drawer.loadingMore}
                                        onClick={() =>
                                          void fetchUnwrappedEventPage(
                                            conn.counterpart_id,
                                            'subevents',
                                            drawer.page + 1,
                                            true
                                          )
                                        }
                                        className="inline-flex items-center gap-1.5 font-medium text-[#141413] hover:text-[#E54D2E] cursor-pointer disabled:opacity-40"
                                      >
                                        {drawer.loadingMore && (
                                          <LoadingSpinner label="Loading more" />
                                        )}
                                        <span>
                                          Show more ({drawer.subevents.length}{' '}
                                          of {drawer.total})
                                        </span>
                                      </button>
                                    ) : (
                                      <span className="text-[#8A8780] tabular-nums">
                                        {drawer.total}{' '}
                                        {drawer.total === 1
                                          ? 'event'
                                          : 'events'}
                                      </span>
                                    )}
                                    {detailHref && (
                                      <Link
                                        href={detailHref}
                                        className="font-medium text-[#5E5C57] hover:text-[#141413] hover:underline"
                                      >
                                        Open storyline
                                      </Link>
                                    )}
                                  </div>
                                </div>
                              )
                            ) : drawer.publications.length === 0 ? (
                              <p className="text-xs text-[#8A8780]">
                                No articles attached yet.
                              </p>
                            ) : (
                              <div className="space-y-2">
                                <ul className="space-y-1.5 pl-3 border-l-2 border-[#E5E3DD]">
                                  {drawer.publications.map((pub) => {
                                    const pubUrl = safeExternalUrl(
                                      pub.counterpart_url ||
                                        pub.sources?.[0]?.url
                                    );
                                    const pubDate = formatFullDate(
                                      pub.counterpart_published_at ||
                                        pub.counterpart_occurred_at
                                    );
                                    const pubMeta = [
                                      pub.counterpart_publisher,
                                      pubDate,
                                    ]
                                      .filter(Boolean)
                                      .join(' · ');
                                    return (
                                      <li
                                        key={pub.id}
                                        className="flex items-baseline justify-between gap-3 text-xs leading-snug"
                                      >
                                        {pubUrl ? (
                                          <a
                                            href={pubUrl}
                                            target="_blank"
                                            rel="noopener noreferrer"
                                            className="text-[#2E2D2A] hover:text-[#E54D2E] hover:underline min-w-0"
                                          >
                                            {decodeDisplayText(
                                              pub.counterpart_name
                                            )}
                                          </a>
                                        ) : (
                                          <span className="text-[#2E2D2A] min-w-0">
                                            {decodeDisplayText(
                                              pub.counterpart_name
                                            )}
                                          </span>
                                        )}
                                        {pubMeta && (
                                          <span className="text-[11px] tabular-nums text-[#8A8780] shrink-0">
                                            {pubMeta}
                                          </span>
                                        )}
                                      </li>
                                    );
                                  })}
                                </ul>
                                {detailHref && (
                                  <div className="flex justify-end pt-0.5 text-[11px]">
                                    <Link
                                      href={detailHref}
                                      className="font-medium text-[#5E5C57] hover:text-[#141413] hover:underline"
                                    >
                                      All mentions ({drawer.total})
                                    </Link>
                                  </div>
                                )}
                              </div>
                            )}
                          </div>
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
                              const safeSrcUrl = safeExternalUrl(src.url);
                              if (!safeSrcUrl) return null;
                              return (
                                <a
                                  key={src.id}
                                  href={safeSrcUrl}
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
                                      src.title,
                                      src.url
                                    )}
                                  </span>
                                  {srcPub && (
                                    <span className="text-[10px] text-[#8A8780] tabular-nums">
                                      · {srcPub}
                                    </span>
                                  )}
                                  <ArrowUpRightIcon className="w-2.5 h-2.5 opacity-60 shrink-0" />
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

              {/* Pagination Controls */}
              {!isLoadingConnections && totalPages > 1 && (
                <nav
                  aria-label="Connections pagination"
                  className="pt-1 pb-4 flex items-center justify-between gap-3"
                >
                  <button
                    type="button"
                    disabled={currentPage <= 1}
                    onClick={() =>
                      navigateWithParams(activeTab, Math.max(1, currentPage - 1))
                    }
                    className="inline-flex items-center h-8 px-3 gap-1 rounded-md bg-white hover:bg-[#F3F2EE] disabled:opacity-40 disabled:cursor-not-allowed border border-[#D8D5CD] text-[#141413] text-xs font-medium leading-none cursor-pointer transition-colors"
                  >
                    <ChevronLeftIcon className="w-3.5 h-3.5 shrink-0" />
                    <span>Previous</span>
                  </button>

                  <span className="text-xs tabular-nums text-[#6B6965]">
                    Page {currentPage} of {totalPages}
                  </span>

                  <button
                    type="button"
                    disabled={currentPage >= totalPages}
                    onClick={() =>
                      navigateWithParams(
                        activeTab,
                        Math.min(totalPages, currentPage + 1)
                      )
                    }
                    className="inline-flex items-center h-8 px-3 gap-1 rounded-md bg-white hover:bg-[#F3F2EE] disabled:opacity-40 disabled:cursor-not-allowed border border-[#D8D5CD] text-[#141413] text-xs font-medium leading-none cursor-pointer transition-colors"
                  >
                    <span>Next</span>
                    <ChevronRightIcon className="w-3.5 h-3.5 shrink-0" />
                  </button>
                </nav>
              )}
            </section>
          </>
        ) : null}
      </main>
    </div>
  );
}

export default function PersonDetailPage() {
  const fallbackRef = useRef<HTMLDivElement>(null);
  return (
    <Suspense
      fallback={
        <div
          ref={fallbackRef}
          className="min-h-screen bg-[#F7F6F3] flex items-center justify-center text-xs text-[#6B6965]"
        >
          Loading person details...
        </div>
      }
    >
      <PersonDetailContent />
    </Suspense>
  );
}
