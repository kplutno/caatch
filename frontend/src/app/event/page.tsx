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
  EventDetail,
  PaginatedConnectionsResponse,
  WeightedConnection,
} from '../types';
import {
  API_URL,
  formatDateSpan,
  formatFullDate,
  formatSourceLabel,
} from '../lib/format';

const MENTIONS_PAGE_SIZE = 15;

function EventDetailContent() {
  const router = useRouter();
  const searchParams = useSearchParams();
  const eventId = searchParams.get('id')?.trim() || '';
  const fromPersonId = searchParams.get('from_person')?.trim() || '';
  const pageRaw = Number.parseInt(searchParams.get('page') || '1', 10);
  const currentPage = Number.isFinite(pageRaw) && pageRaw >= 1 ? pageRaw : 1;

  const [event, setEvent] = useState<EventDetail | null>(null);
  const [isLoadingEvent, setIsLoadingEvent] = useState(Boolean(eventId));
  const [eventError, setEventError] = useState<string | null>(
    eventId
      ? null
      : 'This event could not be found. Select an event from the People feed or a person page.'
  );
  const [reloadTick, setReloadTick] = useState(0);

  const [mentions, setMentions] = useState<WeightedConnection[]>([]);
  const [totalMentions, setTotalMentions] = useState(0);
  const [totalPages, setTotalPages] = useState(1);
  const [isLoadingMentions, setIsLoadingMentions] = useState(Boolean(eventId));
  const [mentionsError, setMentionsError] = useState<string | null>(null);
  const [mentionsReloadTick, setMentionsReloadTick] = useState(0);

  const mentionsCacheRef = useRef<Map<string, PaginatedConnectionsResponse>>(
    new Map()
  );
  const prefetchingKeysRef = useRef<Set<string>>(new Set());

  const buildMentionsUrl = useCallback(
    (targetEventId: string, page: number) => {
      const params = new URLSearchParams({
        page: String(page),
        page_size: String(MENTIONS_PAGE_SIZE),
        include_sources: 'true',
      });
      return `${API_URL}/api/events/${encodeURIComponent(targetEventId)}/publications?${params.toString()}`;
    },
    []
  );

  const prefetchMentionsPage = useCallback(
    (page: number) => {
      if (!eventId) return;
      const cacheKey = `${eventId}:${page}`;
      if (
        mentionsCacheRef.current.has(cacheKey) ||
        prefetchingKeysRef.current.has(cacheKey)
      ) {
        return;
      }
      prefetchingKeysRef.current.add(cacheKey);
      fetch(buildMentionsUrl(eventId, page))
        .then((res) => (res.ok ? res.json() : null))
        .then((data: PaginatedConnectionsResponse | null) => {
          if (data && Array.isArray(data.items)) {
            mentionsCacheRef.current.set(cacheKey, data);
          }
        })
        .catch(() => {
          // Best-effort hover prefetch
        })
        .finally(() => {
          prefetchingKeysRef.current.delete(cacheKey);
        });
    },
    [eventId, buildMentionsUrl]
  );

  useEffect(() => {
    if (!eventId) return;
    const controller = new AbortController();
    let cancelled = false;

    const loadEvent = async () => {
      try {
        const res = await fetch(
          `${API_URL}/api/events/${encodeURIComponent(eventId)}?include_sources=true`,
          { signal: controller.signal }
        );
        if (res.status === 404) {
          throw new Error('not_found');
        }
        if (!res.ok) {
          throw new Error('server_error');
        }
        const data: EventDetail = await res.json();
        if (cancelled) return;
        setEvent(data);
        setEventError(null);
      } catch (err: unknown) {
        if (
          cancelled ||
          (err instanceof DOMException && err.name === 'AbortError')
        ) {
          return;
        }
        if (err instanceof Error && err.message === 'not_found') {
          setEventError('Event not found.');
        } else {
          setEventError(
            'Unable to load event details right now. Please try again.'
          );
        }
      } finally {
        if (!cancelled) {
          setIsLoadingEvent(false);
        }
      }
    };

    loadEvent();
    return () => {
      cancelled = true;
      controller.abort();
    };
  }, [eventId, reloadTick]);

  useEffect(() => {
    if (!eventId) return;
    const cacheKey = `${eventId}:${currentPage}`;
    const cached = mentionsCacheRef.current.get(cacheKey);
    if (cached) {
      setMentions(cached.items);
      setTotalMentions(cached.total);
      setTotalPages(cached.total_pages);
      setMentionsError(null);
      setIsLoadingMentions(false);
      return;
    }

    const controller = new AbortController();
    let cancelled = false;

    const loadMentions = async () => {
      try {
        const res = await fetch(buildMentionsUrl(eventId, currentPage), {
          signal: controller.signal,
        });
        if (!res.ok) {
          throw new Error('server_error');
        }
        const data: PaginatedConnectionsResponse = await res.json();
        if (cancelled) return;
        mentionsCacheRef.current.set(cacheKey, data);
        setMentions(data.items);
        setTotalMentions(data.total);
        setTotalPages(data.total_pages);
        setMentionsError(null);
      } catch (err: unknown) {
        if (
          cancelled ||
          (err instanceof DOMException && err.name === 'AbortError')
        ) {
          return;
        }
        setMentionsError(
          'Unable to load mentions right now. Please try again.'
        );
      } finally {
        if (!cancelled) {
          setIsLoadingMentions(false);
        }
      }
    };

    loadMentions();
    return () => {
      cancelled = true;
      controller.abort();
    };
  }, [eventId, currentPage, mentionsReloadTick, buildMentionsUrl]);

  const navigateToPage = (nextPage: number) => {
    const params = new URLSearchParams();
    if (eventId) params.set('id', eventId);
    if (fromPersonId) params.set('from_person', fromPersonId);
    if (nextPage > 1) params.set('page', String(nextPage));
    const nextCacheKey = `${eventId}:${nextPage}`;
    if (!mentionsCacheRef.current.has(nextCacheKey)) {
      setIsLoadingMentions(true);
    }
    router.replace(`/event?${params.toString()}`, { scroll: false });
  };

  const backHref = fromPersonId
    ? `/person?id=${encodeURIComponent(fromPersonId)}`
    : '/';
  const backLabel = fromPersonId ? 'Back to Person' : 'People';

  const eventDateSpan = event
    ? formatDateSpan(event.occurred_at, event.ended_at, false)
    : null;
  const eventLocation = event
    ? [event.city, event.country_name].filter(Boolean).join(', ')
    : '';
  const eventSummary =
    event?.description?.trim() ||
    (event
      ? [
          eventDateSpan ? `Recorded ${eventDateSpan}` : null,
          eventLocation ? `in ${eventLocation}` : null,
        ]
          .filter(Boolean)
          .join(' ') || null
      : null);

  const fallbackSources =
    mentions.length === 0 && event?.sources ? event.sources : [];
  const effectiveMentionCount =
    totalMentions > 0 ? totalMentions : fallbackSources.length;

  return (
    <div className="min-h-screen bg-[#F7F6F3] text-[#141413] flex flex-col selection:bg-[#E54D2E]/15">
      {/* Uniform Fixed-Height Top Header */}
      <header className="sticky top-0 z-20 h-12 border-b border-[#E5E3DD] bg-white/90 backdrop-blur-md">
        <div className="w-full max-w-3xl h-full mx-auto px-4 sm:px-6 flex items-center gap-2 min-w-0">
          <Link
            href={backHref}
            className="inline-flex items-center gap-1.5 text-xs font-medium text-[#6B6965] hover:text-[#141413] leading-none transition-colors shrink-0"
          >
            <ArrowLeftIcon className="w-3.5 h-3.5 shrink-0" />
            <span>{backLabel}</span>
          </Link>
          <span className="text-[#D4D1C9] text-xs leading-none select-none">
            /
          </span>
          <span className="text-xs font-semibold text-[#141413] leading-none truncate">
            {event ? event.name : 'Event'}
          </span>
        </div>
      </header>

      <main className="flex-1 w-full max-w-3xl mx-auto px-4 sm:px-6 py-5 space-y-4">
        {isLoadingEvent ? (
          <div
            className="rounded-lg border border-[#E5E3DD] bg-white px-4 py-4 space-y-2.5 animate-pulse"
            aria-label="Loading event details"
          >
            <div className="h-6 w-2/3 rounded bg-[#EFECE6]" />
            <div className="h-12 w-full rounded bg-[#F5F4F0]" />
          </div>
        ) : eventError || !event ? (
          <div
            role="alert"
            className="rounded-lg border border-[#F2C6BC] bg-[#FFF5F2] px-4 py-4 space-y-2.5"
          >
            <p className="text-sm font-semibold text-[#A82B13]">
              {eventError || 'Event not found.'}
            </p>
            <div className="flex items-center gap-3">
              {eventId && eventError !== 'Event not found.' && (
                <button
                  type="button"
                  onClick={() => {
                    setIsLoadingEvent(true);
                    setEventError(null);
                    setReloadTick((t) => t + 1);
                  }}
                  className="inline-flex items-center h-7 px-3 rounded bg-[#E54D2E] hover:bg-[#CF3E21] text-white text-[11px] font-semibold cursor-pointer transition-colors"
                >
                  Retry
                </button>
              )}
              <Link
                href={backHref}
                className="inline-flex items-center gap-1 text-xs font-medium text-[#141413] underline"
              >
                {fromPersonId ? 'Return to Person' : 'Return to People'}
              </Link>
            </div>
          </div>
        ) : (
          <>
            {/* Event Overview Card: Title + Short Description */}
            <section className="rounded-lg border border-[#E5E3DD] bg-white px-4 py-4 space-y-2 shadow-[0_1px_2px_rgba(20,20,19,0.03)]">
              <div className="flex items-start justify-between gap-3">
                <h1 className="text-lg font-bold tracking-[-0.025em] text-[#141413] leading-snug">
                  {event.name}
                </h1>
                {eventDateSpan && (
                  <span className="text-[11px] font-medium tabular-nums text-[#8A8780] leading-6 shrink-0">
                    {eventDateSpan}
                  </span>
                )}
              </div>
              {eventSummary && (
                <p className="text-[13.5px] text-[#3F3E3B] leading-relaxed">
                  {eventSummary}
                </p>
              )}
            </section>

            {/* Mentions Section */}
            <section className="space-y-2.5">
              <div className="flex items-center justify-between gap-2">
                <h2 className="text-xs font-semibold uppercase tracking-wider text-[#6B6965]">
                  Mentions
                </h2>
                {!isLoadingMentions && effectiveMentionCount > 0 && (
                  <span className="text-[11px] tabular-nums text-[#8A8780]">
                    {effectiveMentionCount}{' '}
                    {effectiveMentionCount === 1 ? 'mention' : 'mentions'}
                  </span>
                )}
              </div>

              {mentionsError && (
                <div
                  role="alert"
                  className="rounded-md border border-[#F2C6BC] bg-[#FFF5F2] px-4 py-2.5 text-xs text-[#A82B13] flex items-center justify-between gap-3"
                >
                  <span>{mentionsError}</span>
                  <button
                    type="button"
                    onClick={() => {
                      mentionsCacheRef.current.delete(
                        `${eventId}:${currentPage}`
                      );
                      setIsLoadingMentions(true);
                      setMentionsError(null);
                      setMentionsReloadTick((t) => t + 1);
                    }}
                    className="inline-flex items-center h-7 px-3 rounded bg-[#E54D2E] hover:bg-[#CF3E21] text-white text-[11px] font-semibold cursor-pointer transition-colors shrink-0"
                  >
                    Retry
                  </button>
                </div>
              )}

              {isLoadingMentions ? (
                <div
                  className="rounded-lg border border-[#E5E3DD] bg-white divide-y divide-[#EFECE6]"
                  aria-label="Loading mentions"
                >
                  {Array.from({ length: 4 }).map((_, idx) => (
                    <div
                      key={idx}
                      className="px-4 py-3.5 space-y-2 animate-pulse"
                    >
                      <div className="h-4 w-3/5 rounded bg-[#EFECE6]" />
                      <div className="h-3.5 w-4/5 rounded bg-[#F5F4F0]" />
                    </div>
                  ))}
                </div>
              ) : mentionsError &&
                mentions.length === 0 &&
                fallbackSources.length === 0 ? null : mentions.length > 0 ? (
                <ol className="rounded-lg border border-[#E5E3DD] bg-white divide-y divide-[#EFECE6] overflow-hidden shadow-[0_1px_2px_rgba(20,20,19,0.03)]">
                  {mentions.map((mention) => {
                    const publishedDate = formatFullDate(
                      mention.counterpart_published_at ||
                        mention.counterpart_occurred_at
                    );
                    const updatedDate = formatFullDate(
                      mention.counterpart_source_updated_at
                    );

                    return (
                      <li key={mention.id} className="px-4 py-3.5 space-y-1.5">
                        <div className="flex items-start justify-between gap-3">
                          <div className="flex flex-wrap items-center gap-2 min-w-0 flex-1">
                            {mention.counterpart_url ? (
                              <a
                                href={mention.counterpart_url}
                                target="_blank"
                                rel="noopener noreferrer"
                                className="inline-flex items-center gap-1 text-[13.5px] font-semibold text-[#141413] hover:text-[#E54D2E] leading-5 transition-colors"
                              >
                                <span>{mention.counterpart_name}</span>
                                <ArrowUpRightIcon className="w-3 h-3 text-[#8A8780] shrink-0" />
                              </a>
                            ) : (
                              <h3 className="text-[13.5px] font-semibold text-[#141413] leading-5">
                                {mention.counterpart_name}
                              </h3>
                            )}
                            {mention.counterpart_publisher && (
                              <span className="text-[11px] font-medium text-[#8A8780] leading-5 shrink-0">
                                {mention.counterpart_publisher}
                              </span>
                            )}
                          </div>

                          {(publishedDate || updatedDate) && (
                            <div className="flex flex-col items-end gap-0.5 shrink-0">
                              {publishedDate && (
                                <span className="text-[11px] tabular-nums text-[#6B6965] leading-5">
                                  Published {publishedDate}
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

                        {mention.counterpart_description && (
                          <p className="text-[13px] text-[#5E5C57] leading-relaxed line-clamp-2">
                            {mention.counterpart_description}
                          </p>
                        )}
                      </li>
                    );
                  })}
                </ol>
              ) : fallbackSources.length > 0 ? (
                <ol className="rounded-lg border border-[#E5E3DD] bg-white divide-y divide-[#EFECE6] overflow-hidden shadow-[0_1px_2px_rgba(20,20,19,0.03)]">
                  {fallbackSources.map((src) => {
                    const pubDate = formatFullDate(src.published_at);
                    const updDate = formatFullDate(src.source_updated_at);
                    return (
                      <li key={src.id} className="px-4 py-3.5 space-y-1">
                        <div className="flex items-start justify-between gap-3">
                          <div className="flex flex-wrap items-center gap-2 min-w-0 flex-1">
                            <a
                              href={src.url}
                              target="_blank"
                              rel="noopener noreferrer"
                              className="inline-flex items-center gap-1 text-[13.5px] font-semibold text-[#141413] hover:text-[#E54D2E] leading-5 transition-colors"
                            >
                              <span>
                                {src.title ||
                                  formatSourceLabel(src.source_name, src.title)}
                              </span>
                              <ArrowUpRightIcon className="w-3 h-3 text-[#8A8780] shrink-0" />
                            </a>
                            <span className="text-[11px] font-medium text-[#8A8780] leading-5 shrink-0">
                              {formatSourceLabel(src.source_name, src.title)}
                            </span>
                          </div>
                          {(pubDate || updDate) && (
                            <div className="flex flex-col items-end gap-0.5 shrink-0">
                              {pubDate && (
                                <span className="text-[11px] tabular-nums text-[#6B6965] leading-5">
                                  Published {pubDate}
                                </span>
                              )}
                              {updDate && (
                                <span className="text-[10px] tabular-nums text-[#8A8780] leading-4">
                                  Updated {updDate}
                                </span>
                              )}
                            </div>
                          )}
                        </div>
                      </li>
                    );
                  })}
                </ol>
              ) : (
                <div className="rounded-lg border border-[#E5E3DD] bg-white px-4 py-10 text-center text-xs text-[#6B6965]">
                  No mentions yet.
                </div>
              )}

              {/* Pagination Controls */}
              {!isLoadingMentions && totalPages > 1 && (
                <nav
                  aria-label="Mentions pagination"
                  className="pt-1 pb-4 flex items-center justify-between gap-3"
                >
                  <button
                    type="button"
                    disabled={currentPage <= 1}
                    onMouseEnter={() => {
                      if (currentPage > 1) {
                        prefetchMentionsPage(currentPage - 1);
                      }
                    }}
                    onClick={() => navigateToPage(Math.max(1, currentPage - 1))}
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
                        prefetchMentionsPage(currentPage + 1);
                      }
                    }}
                    onClick={() =>
                      navigateToPage(Math.min(totalPages, currentPage + 1))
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

export default function EventDetailPage() {
  return (
    <Suspense
      fallback={
        <div className="min-h-screen bg-[#F7F6F3] text-[#141413] flex items-center justify-center text-xs text-[#6B6965]">
          Loading...
        </div>
      }
    >
      <EventDetailContent />
    </Suspense>
  );
}
