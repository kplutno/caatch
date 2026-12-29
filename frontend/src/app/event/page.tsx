'use client';

import { Suspense, useCallback, useEffect, useState } from 'react';
import Link from 'next/link';
import { useRouter, useSearchParams } from 'next/navigation';
import {
  ArrowLeftIcon,
  ChevronLeftIcon,
  ChevronRightIcon,
} from '@heroicons/react/24/outline';
import { LoadingSpinner } from '../components/LoadingSpinner';
import {
  EventDetail,
  PaginatedConnectionsResponse,
  PaginatedEventsResponse,
  WeightedConnection,
} from '../types';
import {
  API_URL,
  decodeDisplayText,
  formatDateSpan,
  formatFullDate,
  formatSourceLabel,
  safeExternalUrl,
} from '../lib/format';
import { fetchWithTimeout, isAbortError } from '../lib/fetch';

const MENTIONS_PAGE_SIZE = 15;
const SUBEVENTS_PAGE_SIZE = 10;

function formatMetaWord(value: string | null | undefined): string | null {
  if (!value) return null;
  const clean = value.trim();
  if (!clean) return null;
  return clean[0].toUpperCase() + clean.slice(1).toLowerCase();
}

function EventDetailContent() {
  const router = useRouter();
  const searchParams = useSearchParams();
  const eventId = searchParams.get('id')?.trim() || '';
  const fromPersonId = searchParams.get('from_person')?.trim() || '';
  const fromTab = searchParams.get('from_tab')?.trim() || '';
  const fromGranularity = searchParams.get('from_granularity')?.trim() || '';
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

  const [subevents, setSubevents] = useState<EventDetail[]>([]);
  const [subeventsTotal, setSubeventsTotal] = useState(0);
  const [subeventsPage, setSubeventsPage] = useState(1);
  const [subeventsTotalPages, setSubeventsTotalPages] = useState(1);
  const [isLoadingSubevents, setIsLoadingSubevents] = useState(false);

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

  useEffect(() => {
    if (!eventId) return;
    const controller = new AbortController();
    let cancelled = false;

    const loadEvent = async () => {
      try {
        const res = await fetchWithTimeout(
          `${API_URL}/api/events/${encodeURIComponent(eventId)}?include_sources=true`,
          { signal: controller.signal, cache: 'no-store' }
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
        if (cancelled || isAbortError(err)) {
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
    const controller = new AbortController();
    let cancelled = false;

    const loadMentions = async () => {
      try {
        const res = await fetchWithTimeout(
          buildMentionsUrl(eventId, currentPage),
          {
            signal: controller.signal,
            cache: 'no-store',
          }
        );
        if (!res.ok) {
          throw new Error('server_error');
        }
        const data: PaginatedConnectionsResponse = await res.json();
        if (cancelled) return;
        setMentions(data.items);
        setTotalMentions(data.total);
        setTotalPages(data.total_pages);
        setMentionsError(null);
      } catch (err: unknown) {
        if (cancelled || isAbortError(err)) {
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

  useEffect(() => {
    if (!eventId || !event?.is_parent_event) {
      return;
    }
    const controller = new AbortController();
    let cancelled = false;

    const loadSubevents = async () => {
      try {
        const params = new URLSearchParams({
          page: String(subeventsPage),
          page_size: String(SUBEVENTS_PAGE_SIZE),
        });
        const res = await fetchWithTimeout(
          `${API_URL}/api/events/${encodeURIComponent(eventId)}/subevents?${params.toString()}`,
          { signal: controller.signal, cache: 'no-store' }
        );
        if (!res.ok) return;
        const data: PaginatedEventsResponse = await res.json();
        if (cancelled) return;
        setSubevents(data.items);
        setSubeventsTotal(data.total);
        setSubeventsTotalPages(data.total_pages);
      } catch {
        // Non-fatal: mentions still render
      } finally {
        if (!cancelled) {
          setIsLoadingSubevents(false);
        }
      }
    };

    loadSubevents();
    return () => {
      cancelled = true;
      controller.abort();
    };
  }, [eventId, event?.is_parent_event, subeventsPage]);

  const navigateToPage = (nextPage: number) => {
    if (nextPage === currentPage) {
      return;
    }
    const params = new URLSearchParams();
    if (eventId) params.set('id', eventId);
    if (fromPersonId) params.set('from_person', fromPersonId);
    if (nextPage > 1) params.set('page', String(nextPage));
    setIsLoadingMentions(true);
    router.replace(`/event?${params.toString()}`, { scroll: false });
  };

  const backHref = (() => {
    if (!fromPersonId) return '/';
    const p = new URLSearchParams({ id: fromPersonId });
    if (fromTab === 'timeline') {
      p.set('tab', 'timeline');
      if (fromGranularity === 'daily' || fromGranularity === 'weekly') {
        p.set('granularity', fromGranularity);
      }
    }
    return `/person?${p.toString()}`;
  })();
  const backLabel = fromPersonId
    ? fromTab === 'timeline'
      ? 'Back to Historical'
      : 'Back to Person'
    : 'People';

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
            {event ? decodeDisplayText(event.name) : 'Event'}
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
            {/* Event Overview Card: Title + Size/Scope/Parent Meta + Short Description */}
            <section className="rounded-lg border border-[#E5E3DD] bg-white px-4 py-4 space-y-2 shadow-[0_1px_2px_rgba(20,20,19,0.03)]">
              {(event.is_parent_event ||
                event.event_size ||
                event.event_scope) && (
                <div className="flex flex-wrap items-center gap-2 text-[11px] text-[#6B6965]">
                  {event.is_parent_event && (
                    <span className="inline-flex items-center h-5 px-1.5 rounded text-[10px] uppercase tracking-wider font-medium leading-none text-[#5E5C57] bg-[#F5F4F0] border border-[#E5E3DD]">
                      Storyline
                    </span>
                  )}
                  <span className="tabular-nums">
                    {[
                      formatMetaWord(event.event_size),
                      formatMetaWord(event.event_scope),
                      event.is_parent_event && (event.subevent_count || subeventsTotal) > 0
                        ? `${event.subevent_count || subeventsTotal} events`
                        : null,
                    ]
                      .filter(Boolean)
                      .join(' · ')}
                  </span>
                </div>
              )}

              <div className="flex items-start justify-between gap-3">
                <h1 className="text-lg font-bold tracking-[-0.025em] text-[#141413] leading-snug">
                  {decodeDisplayText(event.name)}
                </h1>
                {eventDateSpan && (
                  <span className="text-[11px] font-medium tabular-nums text-[#8A8780] leading-6 shrink-0">
                    {eventDateSpan}
                  </span>
                )}
              </div>

              {event.parent_event_id && !event.is_parent_event && (
                <div className="text-xs text-[#6B6965]">
                  <span>Part of storyline: </span>
                  <Link
                    href={`/event?id=${encodeURIComponent(event.parent_event_id)}${fromPersonId ? `&from_person=${encodeURIComponent(fromPersonId)}` : ''}`}
                    className="font-medium text-[#141413] hover:text-[#E54D2E] underline decoration-[#D4D1C9] underline-offset-2 transition-colors"
                  >
                    {decodeDisplayText(
                      event.parent_event_name || 'View storyline'
                    )}
                  </Link>
                </div>
              )}

              {eventSummary && (
                <p className="text-[13.5px] text-[#3F3E3B] leading-relaxed">
                  {decodeDisplayText(eventSummary)}
                </p>
              )}
            </section>

            {/* Grouped Events Section (Storylines only) */}
            {event.is_parent_event && (
              <section className="space-y-2.5" aria-label="Events in this storyline">
                <div className="flex items-center justify-between gap-2">
                  <div className="flex items-center gap-2">
                    <h2 className="text-xs font-semibold uppercase tracking-wider text-[#6B6965]">
                      Events in this storyline
                    </h2>
                    {isLoadingSubevents && (
                      <LoadingSpinner label="Loading storyline events" />
                    )}
                  </div>
                  {!isLoadingSubevents && subeventsTotal > 0 && (
                    <span className="text-[11px] tabular-nums text-[#8A8780]">
                      {subeventsTotal}{' '}
                      {subeventsTotal === 1 ? 'event' : 'events'}
                    </span>
                  )}
                </div>

                {subevents.length > 0 && (
                  <ol
                    className={`rounded-lg border border-[#E5E3DD] bg-white divide-y divide-[#EFECE6] overflow-hidden shadow-[0_1px_2px_rgba(20,20,19,0.03)] transition-opacity ${
                      isLoadingSubevents ? 'opacity-60' : 'opacity-100'
                    }`}
                  >
                    {subevents.map((sub) => {
                      const subDate = formatDateSpan(
                        sub.occurred_at,
                        sub.ended_at,
                        false
                      );
                      const subHref = `/event?id=${encodeURIComponent(sub.id)}${fromPersonId ? `&from_person=${encodeURIComponent(fromPersonId)}` : ''}`;
                      return (
                        <li key={sub.id}>
                          <Link
                            href={subHref}
                            prefetch={false}
                            className="group block px-4 py-2.5 hover:bg-[#FAF9F7] focus:outline-none focus:bg-[#FAF9F7] transition-colors"
                          >
                            <div className="flex items-baseline justify-between gap-3">
                              <span className="text-[13px] font-medium text-[#141413] group-hover:text-[#E54D2E] leading-snug transition-colors">
                                {decodeDisplayText(sub.name)}
                              </span>
                              {(subDate || sub.country_code) && (
                                <span className="text-[11px] tabular-nums text-[#8A8780] shrink-0">
                                  {[sub.country_code, subDate]
                                    .filter(Boolean)
                                    .join(' · ')}
                                </span>
                              )}
                            </div>
                          </Link>
                        </li>
                      );
                    })}
                  </ol>
                )}

                {subeventsTotalPages > 1 && (
                  <nav
                    aria-label="Sub-events pagination"
                    className="pt-0.5 flex items-center justify-between gap-3"
                  >
                    <button
                      type="button"
                      disabled={subeventsPage <= 1 || isLoadingSubevents}
                      onClick={() => {
                        setIsLoadingSubevents(true);
                        setSubeventsPage((p) => Math.max(1, p - 1));
                      }}
                      className="inline-flex items-center h-7 px-2.5 gap-1 rounded-md bg-white hover:bg-[#F3F2EE] disabled:opacity-40 disabled:cursor-not-allowed border border-[#D8D5CD] text-[#141413] text-xs font-medium leading-none cursor-pointer transition-colors"
                    >
                      <ChevronLeftIcon className="w-3.5 h-3.5 shrink-0" />
                      <span>Previous</span>
                    </button>
                    <span className="text-xs tabular-nums text-[#6B6965]">
                      Page {subeventsPage} of {subeventsTotalPages}
                    </span>
                    <button
                      type="button"
                      disabled={
                        subeventsPage >= subeventsTotalPages ||
                        isLoadingSubevents
                      }
                      onClick={() => {
                        setIsLoadingSubevents(true);
                        setSubeventsPage((p) =>
                          Math.min(subeventsTotalPages, p + 1)
                        );
                      }}
                      className="inline-flex items-center h-7 px-2.5 gap-1 rounded-md bg-white hover:bg-[#F3F2EE] disabled:opacity-40 disabled:cursor-not-allowed border border-[#D8D5CD] text-[#141413] text-xs font-medium leading-none cursor-pointer transition-colors"
                    >
                      <span>Next</span>
                      <ChevronRightIcon className="w-3.5 h-3.5 shrink-0" />
                    </button>
                  </nav>
                )}
              </section>
            )}

            {/* Mentions Section */}
            <section className="space-y-2.5">
              <div className="flex items-center justify-between gap-2">
                <div className="flex items-center gap-2">
                  <h2 className="text-xs font-semibold uppercase tracking-wider text-[#6B6965]">
                    Mentions
                  </h2>
                  {isLoadingMentions && (
                    <LoadingSpinner label="Loading mentions" />
                  )}
                </div>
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
                    const mentionDate = formatFullDate(
                      mention.counterpart_published_at ||
                        mention.counterpart_occurred_at
                    );
                    const mentionUrl = safeExternalUrl(
                      mention.counterpart_url || mention.sources?.[0]?.url
                    );
                    const alsoOn = mention.also_published_on || [];
                    const meta = [mention.counterpart_publisher, mentionDate]
                      .filter(Boolean)
                      .join(' · ');

                    const headerContent = (
                      <div className="min-w-0 space-y-0.5">
                        <div className="text-[13.5px] font-semibold text-[#141413] group-hover:text-[#E54D2E] leading-snug transition-colors">
                          {decodeDisplayText(mention.counterpart_name)}
                        </div>
                        {meta && (
                          <div className="text-[11px] tabular-nums text-[#8A8780] leading-4">
                            {meta}
                          </div>
                        )}
                      </div>
                    );

                    return (
                      <li key={mention.id}>
                        {mentionUrl ? (
                          <a
                            href={mentionUrl}
                            target="_blank"
                            rel="noopener noreferrer"
                            className="group block px-4 pt-3 pb-2.5 hover:bg-[#FAF9F7] focus:outline-none focus:bg-[#FAF9F7] transition-colors cursor-pointer"
                          >
                            {headerContent}
                          </a>
                        ) : (
                          <div className="px-4 pt-3 pb-2.5">
                            {headerContent}
                          </div>
                        )}
                        {alsoOn.length > 0 && (
                          <div className="px-4 pb-3 -mt-0.5 flex flex-wrap items-center gap-x-2 gap-y-1 text-[11px] text-[#6B6965]">
                            <span className="text-[#8A8780]">
                              Also shared on:
                            </span>
                            {alsoOn.map((copy) => {
                              const safeCopyUrl = safeExternalUrl(copy.url);
                              return safeCopyUrl ? (
                                <a
                                  key={copy.publication_id}
                                  href={safeCopyUrl}
                                  target="_blank"
                                  rel="noopener noreferrer"
                                  className="font-medium text-[#3F3E3B] hover:text-[#E54D2E] underline decoration-[#D4D1C9] underline-offset-2 transition-colors"
                                >
                                  {copy.publisher || 'Source'}
                                </a>
                              ) : (
                                <span
                                  key={copy.publication_id}
                                  className="font-medium text-[#3F3E3B]"
                                >
                                  {copy.publisher || 'Source'}
                                </span>
                              );
                            })}
                          </div>
                        )}
                      </li>
                    );
                  })}
                </ol>
              ) : fallbackSources.length > 0 ? (
                <ol className="rounded-lg border border-[#E5E3DD] bg-white divide-y divide-[#EFECE6] overflow-hidden shadow-[0_1px_2px_rgba(20,20,19,0.03)]">
                  {fallbackSources.map((src) => {
                    const pubDate = formatFullDate(src.published_at);
                    const sourceLabel = formatSourceLabel(
                      src.source_name,
                      src.title,
                      src.url
                    );
                    const meta = [sourceLabel, pubDate]
                      .filter(Boolean)
                      .join(' · ');

                    const safeSrcUrl = safeExternalUrl(src.url);
                    return (
                      <li key={src.id}>
                        {safeSrcUrl ? (
                          <a
                            href={safeSrcUrl}
                            target="_blank"
                            rel="noopener noreferrer"
                            className="group block px-4 py-3 hover:bg-[#FAF9F7] focus:outline-none focus:bg-[#FAF9F7] transition-colors cursor-pointer"
                          >
                            <div className="min-w-0 space-y-0.5">
                              <div className="text-[13.5px] font-semibold text-[#141413] group-hover:text-[#E54D2E] leading-snug transition-colors">
                                {decodeDisplayText(src.title || sourceLabel)}
                              </div>
                              {meta && (
                                <div className="text-[11px] tabular-nums text-[#8A8780] leading-4">
                                  {meta}
                                </div>
                              )}
                            </div>
                          </a>
                        ) : (
                          <div className="px-4 py-3">
                            <div className="min-w-0 space-y-0.5">
                              <div className="text-[13.5px] font-semibold text-[#141413] leading-snug">
                                {decodeDisplayText(src.title || sourceLabel)}
                              </div>
                              {meta && (
                                <div className="text-[11px] tabular-nums text-[#8A8780] leading-4">
                                  {meta}
                                </div>
                              )}
                            </div>
                          </div>
                        )}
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
