'use client';

import { useCallback, useEffect, useRef, useState } from 'react';
import Link from 'next/link';
import { LoadingSpinner } from './LoadingSpinner';
import {
  PersonTimelineResponse,
  TimelineBucket,
  TimelineGranularity,
} from '../types';
import {
  API_URL,
  decodeDisplayText,
  formatEventDateSpan,
} from '../lib/format';
import { fetchWithTimeout, isAbortError } from '../lib/fetch';

const GRANULARITY_OPTIONS: { id: TimelineGranularity; label: string }[] = [
  { id: 'monthly', label: 'Monthly' },
  { id: 'weekly', label: 'Weekly' },
  { id: 'daily', label: 'Daily' },
];

const BUCKETS_PER_SCROLL = 10;
const MAX_EVENTS_PER_BUCKET: Record<TimelineGranularity, number> = {
  monthly: 4,
  weekly: 3,
  daily: 3,
};

interface PersonTimelineFeedProps {
  personId: string;
  granularity: TimelineGranularity;
  onGranularityChange: (next: TimelineGranularity) => void;
}

export function PersonTimelineFeed({
  personId,
  granularity,
  onGranularityChange,
}: PersonTimelineFeedProps) {
  const [buckets, setBuckets] = useState<TimelineBucket[]>([]);
  const [nextBefore, setNextBefore] = useState<string | null>(null);
  const [hasMore, setHasMore] = useState(false);
  const [totalBuckets, setTotalBuckets] = useState(0);
  const [isLoadingInitial, setIsLoadingInitial] = useState(true);
  const [isLoadingMore, setIsLoadingMore] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [reloadTick, setReloadTick] = useState(0);

  const sentinelRef = useRef<HTMLDivElement | null>(null);
  const loadingMoreRef = useRef(false);
  const loadMoreControllerRef = useRef<AbortController | null>(null);
  const mountedRef = useRef(true);

  useEffect(() => {
    mountedRef.current = true;
    return () => {
      mountedRef.current = false;
      loadMoreControllerRef.current?.abort();
    };
  }, []);

  const buildUrl = useCallback(
    (beforeCursor: string | null) => {
      const params = new URLSearchParams({
        granularity,
        major_only: 'true',
        max_per_bucket: String(MAX_EVENTS_PER_BUCKET[granularity]),
        limit: String(BUCKETS_PER_SCROLL),
      });
      if (beforeCursor) {
        params.set('before', beforeCursor);
      }
      return `${API_URL}/api/persons/${encodeURIComponent(personId)}/timeline?${params.toString()}`;
    },
    [personId, granularity]
  );

  // Initial load (parent keys this component by personId:granularity for clean resets)
  useEffect(() => {
    const controller = new AbortController();
    let cancelled = false;
    loadingMoreRef.current = false;

    const loadInitial = async () => {
      try {
        const res = await fetchWithTimeout(buildUrl(null), {
          signal: controller.signal,
          cache: 'no-store',
        });
        if (!res.ok) throw new Error('server_error');
        const data: PersonTimelineResponse = await res.json();
        if (cancelled) return;
        setBuckets(data.buckets);
        setNextBefore(data.next_before || null);
        setHasMore(Boolean(data.has_more && data.next_before));
        setTotalBuckets(data.total_buckets);
        setError(null);
      } catch (err: unknown) {
        if (cancelled || isAbortError(err)) {
          return;
        }
        setError(
          'Unable to load the historical timeline right now. Please try again.'
        );
      } finally {
        if (!cancelled) {
          setIsLoadingInitial(false);
        }
      }
    };

    void loadInitial();
    return () => {
      cancelled = true;
      controller.abort();
    };
  }, [personId, granularity, reloadTick, buildUrl]);

  const loadOlderBuckets = useCallback(async () => {
    if (!hasMore || !nextBefore || loadingMoreRef.current || isLoadingInitial) {
      return;
    }
    loadMoreControllerRef.current?.abort();
    const controller = new AbortController();
    loadMoreControllerRef.current = controller;
    loadingMoreRef.current = true;
    setIsLoadingMore(true);
    setError(null);
    try {
      const res = await fetchWithTimeout(buildUrl(nextBefore), {
        signal: controller.signal,
        cache: 'no-store',
      });
      if (!res.ok) throw new Error('server_error');
      const data: PersonTimelineResponse = await res.json();
      if (!mountedRef.current || controller.signal.aborted) return;
      setBuckets((prev) => {
        const seen = new Set(prev.map((b) => b.bucket_key));
        const fresh = data.buckets.filter((b) => !seen.has(b.bucket_key));
        return [...prev, ...fresh];
      });
      setNextBefore(data.next_before || null);
      setHasMore(Boolean(data.has_more && data.next_before));
      setTotalBuckets(data.total_buckets);
    } catch (err: unknown) {
      if (!mountedRef.current || isAbortError(err)) return;
      setError('Unable to load earlier events. Tap Retry to try again.');
    } finally {
      if (loadMoreControllerRef.current === controller) {
        loadMoreControllerRef.current = null;
        loadingMoreRef.current = false;
        if (mountedRef.current) {
          setIsLoadingMore(false);
        }
      }
    }
  }, [hasMore, nextBefore, isLoadingInitial, buildUrl]);

  // Infinite scroll: trigger `loadOlderBuckets` when bottom sentinel approaches viewport.
  // Pauses auto-triggering while an error banner is displayed so retries remain explicit.
  useEffect(() => {
    const node = sentinelRef.current;
    if (
      !node ||
      !hasMore ||
      Boolean(error) ||
      typeof IntersectionObserver === 'undefined'
    ) {
      return;
    }
    const observer = new IntersectionObserver(
      (entries) => {
        if (entries.some((entry) => entry.isIntersecting)) {
          void loadOlderBuckets();
        }
      },
      { rootMargin: '240px 0px' }
    );
    observer.observe(node);
    return () => observer.disconnect();
  }, [hasMore, error, loadOlderBuckets]);

  return (
    <section aria-label="Historical timeline" className="space-y-4">
      {/* Granularity Controls & Summary */}
      <div className="flex flex-wrap items-center justify-between gap-2">
        <div className="flex items-center gap-2">
          <div
            role="group"
            aria-label="Timeline granularity"
            className="inline-flex items-center rounded-md border border-[#E5E3DD] bg-white p-0.5"
          >
            {GRANULARITY_OPTIONS.map((opt) => {
              const active = granularity === opt.id;
              return (
                <button
                  key={opt.id}
                  type="button"
                  aria-pressed={active}
                  onClick={() => onGranularityChange(opt.id)}
                  className={`h-6 px-2.5 rounded text-[11px] font-medium leading-none transition-colors cursor-pointer ${
                    active
                      ? 'bg-[#141413] text-white'
                      : 'text-[#5E5C57] hover:text-[#141413]'
                  }`}
                >
                  {opt.label}
                </button>
              );
            })}
          </div>
          {!isLoadingInitial && totalBuckets > 0 && (
            <span className="text-[11px] tabular-nums text-[#8A8780]">
              {totalBuckets}{' '}
              {granularity === 'daily'
                ? totalBuckets === 1
                  ? 'day'
                  : 'days'
                : granularity === 'weekly'
                  ? totalBuckets === 1
                    ? 'week'
                    : 'weeks'
                  : totalBuckets === 1
                    ? 'month'
                    : 'months'}
            </span>
          )}
        </div>

        {(isLoadingInitial || isLoadingMore) && (
          <LoadingSpinner label="Loading timeline" />
        )}
      </div>

      {error && (
        <div
          role="alert"
          className="rounded-lg border border-[#F2C6BC] bg-[#FFF5F2] px-4 py-3 flex items-center justify-between gap-3 text-xs text-[#A82B13]"
        >
          <span>{error}</span>
          <button
            type="button"
            onClick={() => {
              if (buckets.length === 0) {
                setIsLoadingInitial(true);
                setError(null);
                setReloadTick((t) => t + 1);
              } else {
                void loadOlderBuckets();
              }
            }}
            className="inline-flex items-center h-7 px-3 rounded bg-[#E54D2E] hover:bg-[#CF3E21] text-white text-[11px] font-semibold cursor-pointer transition-colors shrink-0"
          >
            Retry
          </button>
        </div>
      )}

      {isLoadingInitial ? (
        <div
          className="rounded-lg border border-[#E5E3DD] bg-white p-5 space-y-4 animate-pulse"
          aria-label="Loading historical timeline"
        >
          {Array.from({ length: 4 }).map((_, idx) => (
            <div key={idx} className="space-y-2 pl-4 border-l-2 border-[#EFECE6]">
              <div className="h-3.5 w-28 rounded bg-[#EFECE6]" />
              <div className="h-4 w-3/4 rounded bg-[#F5F4F0]" />
              <div className="h-3.5 w-5/6 rounded bg-[#F5F4F0]" />
            </div>
          ))}
        </div>
      ) : buckets.length === 0 && !error ? (
        <div className="rounded-lg border border-[#E5E3DD] bg-white px-4 py-10 text-center text-xs text-[#6B6965]">
          No dated major historical events recorded yet.
        </div>
      ) : (
        <div className="relative pl-5 border-l-2 border-[#E5E3DD] space-y-6">
          {buckets.map((bucket) => (
            <div key={bucket.bucket_key} className="relative space-y-2.5">
              {/* Timeline Period Node */}
              <span
                aria-hidden="true"
                className="absolute -left-[25px] top-1 w-2.5 h-2.5 rounded-full bg-[#141413] ring-4 ring-[#F7F6F3]"
              />
              <div className="flex items-baseline justify-between gap-3">
                <h2 className="text-xs font-semibold uppercase tracking-[0.06em] text-[#5E5C57]">
                  {bucket.bucket_label}
                </h2>
                {bucket.total_events_in_bucket > bucket.events.length && (
                  <span className="text-[11px] tabular-nums text-[#8A8780]">
                    Top {bucket.events.length} of {bucket.total_events_in_bucket}{' '}
                    events
                  </span>
                )}
              </div>

              <ol className="rounded-lg border border-[#E5E3DD] bg-white divide-y divide-[#EFECE6] overflow-hidden">
                {bucket.events.map((ev) => {
                  const dateLabel = formatEventDateSpan(
                    ev.occurred_at,
                    ev.ended_at,
                    false
                  );
                  const meta = [
                    ev.event_size
                      ? ev.event_size[0].toUpperCase() + ev.event_size.slice(1)
                      : null,
                    ev.country_name || ev.country_code || null,
                    ev.subevent_count > 1
                      ? `${ev.subevent_count} events`
                      : null,
                  ]
                    .filter(Boolean)
                    .join(' · ');
                  const eventHref = `/event?id=${encodeURIComponent(ev.id)}&from_person=${encodeURIComponent(personId)}&from_tab=timeline${granularity !== 'monthly' ? `&from_granularity=${encodeURIComponent(granularity)}` : ''}`;

                  return (
                    <li key={ev.id}>
                      <Link
                        href={eventHref}
                        prefetch={false}
                        className="block px-4 py-3.5 space-y-1.5 hover:bg-[#FAF9F7] transition-colors"
                      >
                        <div className="flex items-baseline justify-between gap-3">
                          <h3 className="text-[13.5px] font-semibold text-[#141413] leading-5">
                            {decodeDisplayText(ev.name)}
                          </h3>
                          {dateLabel && (
                            <span className="text-[11px] tabular-nums text-[#6B6965] leading-5 shrink-0">
                              {dateLabel}
                            </span>
                          )}
                        </div>
                        {meta && (
                          <div className="text-[11px] tabular-nums text-[#8A8780] leading-4">
                            {meta}
                          </div>
                        )}
                        {ev.description && (
                          <p className="text-[13px] text-[#5E5C57] leading-relaxed line-clamp-3">
                            {decodeDisplayText(ev.description)}
                          </p>
                        )}
                      </Link>
                    </li>
                  );
                })}
              </ol>
            </div>
          ))}

          {/* Infinite Scroll Sentinel + Manual Fallback */}
          <div ref={sentinelRef} className="pt-2 flex items-center justify-center">
            {isLoadingMore ? (
              <LoadingSpinner label="Loading earlier events…" showLabel />
            ) : hasMore ? (
              <button
                type="button"
                onClick={() => void loadOlderBuckets()}
                className="inline-flex items-center h-8 px-3.5 rounded-md border border-[#E5E3DD] bg-white hover:bg-[#F3F2EE] text-xs font-medium text-[#3F3E3B] cursor-pointer transition-colors"
              >
                Load earlier events
              </button>
            ) : (
              <p className="text-[11px] text-[#8A8780]">
                End of recorded timeline
              </p>
            )}
          </div>
        </div>
      )}
    </section>
  );
}
