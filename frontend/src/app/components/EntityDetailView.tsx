'use client';

import { Suspense, useCallback, useEffect, useRef, useState } from 'react';
import Link from 'next/link';
import { useRouter, useSearchParams } from 'next/navigation';
import {
  ArrowLeftIcon,
  ChevronLeftIcon,
  ChevronRightIcon,
} from '@heroicons/react/24/outline';
import {
  EntityDetail,
  PaginatedConnectionsResponse,
  WeightedConnection,
} from '../types';
import {
  API_URL,
  decodeDisplayText,
  formatDateSpan,
  formatFullDate,
  formatRelationLabel,
  getEntityDetailHref,
} from '../lib/format';

export type SupportedDetailKind = 'publication' | 'organization' | 'place';

interface TabOption {
  id: string;
  label: string;
}

interface DetailKindConfig {
  routeBase: string;
  apiBase: string;
  connectionsSuffix: string;
  singularLabel: string;
  sectionHeading: string;
  emptyConnectionsLabel: string;
  missingIdMessage: string;
  tabs: TabOption[];
}

const KIND_CONFIG: Record<SupportedDetailKind, DetailKindConfig> = {
  publication: {
    routeBase: '/publication',
    apiBase: '/api/publications',
    connectionsSuffix: 'mentions',
    singularLabel: 'Publication',
    sectionHeading: 'Mentioned in this publication',
    emptyConnectionsLabel: 'No linked entities yet.',
    missingIdMessage:
      'This publication could not be found. Select a publication from a person or event page.',
    tabs: [
      { id: 'all', label: 'All' },
      { id: 'person', label: 'People' },
      { id: 'event', label: 'Events' },
      { id: 'organization', label: 'Organizations' },
      { id: 'place', label: 'Places' },
    ],
  },
  organization: {
    routeBase: '/organization',
    apiBase: '/api/organizations',
    connectionsSuffix: 'connections',
    singularLabel: 'Organization',
    sectionHeading: 'Linked items',
    emptyConnectionsLabel: 'No linked items yet.',
    missingIdMessage:
      'This organization could not be found. Select an organization from a person or publication page.',
    tabs: [
      { id: 'all', label: 'All' },
      { id: 'person', label: 'People' },
      { id: 'publication', label: 'Publications' },
      { id: 'place', label: 'Places' },
      { id: 'event', label: 'Events' },
    ],
  },
  place: {
    routeBase: '/place',
    apiBase: '/api/places',
    connectionsSuffix: 'connections',
    singularLabel: 'Place',
    sectionHeading: 'Linked items',
    emptyConnectionsLabel: 'No linked items yet.',
    missingIdMessage:
      'This place could not be found. Select a place from a person, event, or organization page.',
    tabs: [
      { id: 'all', label: 'All' },
      { id: 'person', label: 'People' },
      { id: 'event', label: 'Events' },
      { id: 'organization', label: 'Organizations' },
      { id: 'publication', label: 'Publications' },
    ],
  },
};

const PAGE_SIZE = 15;

function EntityDetailInner({ kind }: { kind: SupportedDetailKind }) {
  const cfg = KIND_CONFIG[kind];
  const validTabs = new Set(cfg.tabs.map((t) => t.id));

  const router = useRouter();
  const searchParams = useSearchParams();
  const entityId = searchParams.get('id')?.trim() || '';
  const fromPersonId = searchParams.get('from_person')?.trim() || '';
  const tabRaw = (searchParams.get('tab') || 'all').toLowerCase();
  const activeTab = validTabs.has(tabRaw) ? tabRaw : 'all';
  const pageRaw = Number.parseInt(searchParams.get('page') || '1', 10);
  const currentPage = Number.isFinite(pageRaw) && pageRaw >= 1 ? pageRaw : 1;

  const [entity, setEntity] = useState<EntityDetail | null>(null);
  const [isLoadingEntity, setIsLoadingEntity] = useState(Boolean(entityId));
  const [entityError, setEntityError] = useState<string | null>(
    entityId ? null : cfg.missingIdMessage
  );
  const [reloadTick, setReloadTick] = useState(0);

  const [connections, setConnections] = useState<WeightedConnection[]>([]);
  const [totalConnections, setTotalConnections] = useState(0);
  const [totalPages, setTotalPages] = useState(1);
  const [isLoadingConnections, setIsLoadingConnections] = useState(
    Boolean(entityId)
  );
  const [connectionsError, setConnectionsError] = useState<string | null>(null);
  const [connectionsReloadTick, setConnectionsReloadTick] = useState(0);

  const cacheRef = useRef<Map<string, PaginatedConnectionsResponse>>(new Map());
  const prefetchingRef = useRef<Set<string>>(new Set());

  const buildConnectionsUrl = useCallback(
    (targetId: string, tab: string, page: number) => {
      const params = new URLSearchParams({
        page: String(page),
        page_size: String(PAGE_SIZE),
        include_sources: 'true',
      });
      if (tab !== 'all') {
        params.set('entity_type', tab);
      }
      return `${API_URL}${cfg.apiBase}/${encodeURIComponent(targetId)}/${cfg.connectionsSuffix}?${params.toString()}`;
    },
    [cfg.apiBase, cfg.connectionsSuffix]
  );

  const prefetchConnections = useCallback(
    (tab: string, page: number) => {
      if (!entityId) return;
      const cacheKey = `${entityId}:${tab}:${page}`;
      if (cacheRef.current.has(cacheKey) || prefetchingRef.current.has(cacheKey)) {
        return;
      }
      prefetchingRef.current.add(cacheKey);
      fetch(buildConnectionsUrl(entityId, tab, page))
        .then((res) => (res.ok ? res.json() : null))
        .then((data: PaginatedConnectionsResponse | null) => {
          if (data && Array.isArray(data.items)) {
            cacheRef.current.set(cacheKey, data);
          }
        })
        .catch(() => {
          // Best-effort hover prefetch
        })
        .finally(() => {
          prefetchingRef.current.delete(cacheKey);
        });
    },
    [entityId, buildConnectionsUrl]
  );

  useEffect(() => {
    if (!entityId) return;
    const controller = new AbortController();
    let cancelled = false;

    const loadEntity = async () => {
      try {
        const res = await fetch(
          `${API_URL}${cfg.apiBase}/${encodeURIComponent(entityId)}?include_sources=true`,
          { signal: controller.signal }
        );
        if (res.status === 404) {
          throw new Error('not_found');
        }
        if (!res.ok) {
          throw new Error('server_error');
        }
        const data: EntityDetail = await res.json();
        if (cancelled) return;
        setEntity(data);
        setEntityError(null);
      } catch (err: unknown) {
        if (
          cancelled ||
          (err instanceof DOMException && err.name === 'AbortError')
        ) {
          return;
        }
        if (err instanceof Error && err.message === 'not_found') {
          setEntityError(`${cfg.singularLabel} not found.`);
        } else {
          setEntityError(
            `Unable to load ${cfg.singularLabel.toLowerCase()} details right now. Please try again.`
          );
        }
      } finally {
        if (!cancelled) {
          setIsLoadingEntity(false);
        }
      }
    };

    loadEntity();
    return () => {
      cancelled = true;
      controller.abort();
    };
  }, [entityId, reloadTick, cfg.apiBase, cfg.singularLabel]);

  useEffect(() => {
    if (!entityId) return;
    const cacheKey = `${entityId}:${activeTab}:${currentPage}`;
    const cached = cacheRef.current.get(cacheKey);
    if (cached) {
      setConnections(cached.items);
      setTotalConnections(cached.total);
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
          buildConnectionsUrl(entityId, activeTab, currentPage),
          { signal: controller.signal }
        );
        if (!res.ok) {
          throw new Error('server_error');
        }
        const data: PaginatedConnectionsResponse = await res.json();
        if (cancelled) return;
        cacheRef.current.set(cacheKey, data);
        setConnections(data.items);
        setTotalConnections(data.total);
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
    entityId,
    activeTab,
    currentPage,
    connectionsReloadTick,
    buildConnectionsUrl,
  ]);

  const navigateWithParams = (nextTab: string, nextPage: number) => {
    const params = new URLSearchParams();
    if (entityId) params.set('id', entityId);
    if (fromPersonId) params.set('from_person', fromPersonId);
    if (nextTab !== 'all') params.set('tab', nextTab);
    if (nextPage > 1) params.set('page', String(nextPage));
    const nextCacheKey = `${entityId}:${nextTab}:${nextPage}`;
    if (!cacheRef.current.has(nextCacheKey)) {
      setIsLoadingConnections(true);
    }
    router.replace(`${cfg.routeBase}?${params.toString()}`, { scroll: false });
  };

  const backHref = fromPersonId
    ? `/person?id=${encodeURIComponent(fromPersonId)}`
    : '/';
  const backLabel = fromPersonId ? 'Back to Person' : 'People';

  const publishedDate = formatFullDate(
    entity?.published_at || entity?.occurred_at
  );
  const updatedDate = formatFullDate(entity?.source_updated_at);
  const locationParts =
    kind === 'place'
      ? [
          entity?.region && entity.region !== entity.name
            ? entity.region
            : null,
          entity?.country_name && entity.country_name !== entity.name
            ? entity.country_name
            : null,
        ].filter(Boolean)
      : [entity?.city, entity?.country_name].filter(Boolean);
  const locationLabel = locationParts.join(', ');

  const subtitleParts =
    kind === 'publication'
      ? [
          entity?.publisher,
          publishedDate ? `Published ${publishedDate}` : null,
          updatedDate ? `Updated ${updatedDate}` : null,
          entity?.country_name,
        ].filter(Boolean)
      : [locationLabel || null].filter(Boolean);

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
            {entity ? decodeDisplayText(entity.name) : cfg.singularLabel}
          </span>
        </div>
      </header>

      <main className="flex-1 w-full max-w-3xl mx-auto px-4 sm:px-6 py-5 space-y-4">
        {isLoadingEntity ? (
          <div
            className="rounded-lg border border-[#E5E3DD] bg-white px-4 py-4 space-y-2.5 animate-pulse"
            aria-label={`Loading ${cfg.singularLabel.toLowerCase()} details`}
          >
            <div className="h-6 w-2/3 rounded bg-[#EFECE6]" />
            <div className="h-12 w-full rounded bg-[#F5F4F0]" />
          </div>
        ) : entityError || !entity ? (
          <div
            role="alert"
            className="rounded-lg border border-[#F2C6BC] bg-[#FFF5F2] px-4 py-4 space-y-2.5"
          >
            <p className="text-sm font-semibold text-[#A82B13]">
              {entityError || `${cfg.singularLabel} not found.`}
            </p>
            <div className="flex items-center gap-3">
              {entityId && entityError !== `${cfg.singularLabel} not found.` && (
                <button
                  type="button"
                  onClick={() => {
                    setIsLoadingEntity(true);
                    setEntityError(null);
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
            {/* Overview Card */}
            <section className="rounded-lg border border-[#E5E3DD] bg-white px-4 py-4 space-y-2 shadow-[0_1px_2px_rgba(20,20,19,0.03)]">
              <div className="flex flex-wrap items-center gap-2">
                <span className="inline-flex items-center h-5 px-1.5 rounded text-[10px] uppercase tracking-wider font-semibold leading-none text-[#8A8780] bg-[#F5F4F0] border border-[#E5E3DD] shrink-0">
                  {kind === 'place' && entity.place_kind
                    ? entity.place_kind
                    : cfg.singularLabel}
                </span>
                {subtitleParts.length > 0 && (
                  <span className="text-[11px] font-medium text-[#8A8780] leading-5">
                    {subtitleParts.join(' · ')}
                  </span>
                )}
              </div>

              <h1 className="text-lg font-bold tracking-[-0.025em] text-[#141413] leading-snug">
                {decodeDisplayText(entity.name)}
              </h1>

              {entity.description && (
                <p className="text-[13.5px] text-[#3F3E3B] leading-relaxed">
                  {decodeDisplayText(entity.description)}
                </p>
              )}

              {kind === 'publication' && entity.url && (
                <div className="pt-1">
                  <a
                    href={entity.url}
                    target="_blank"
                    rel="noopener noreferrer"
                    className="inline-flex items-center h-7 px-3 rounded-md bg-[#141413] hover:bg-[#E54D2E] text-white text-xs font-medium leading-none transition-colors"
                  >
                    Read original article
                  </a>
                </div>
              )}
            </section>

            {/* Linked Items Section */}
            <section className="space-y-2.5">
              <div className="flex items-center justify-between gap-2">
                <h2 className="text-xs font-semibold uppercase tracking-wider text-[#6B6965]">
                  {cfg.sectionHeading}
                </h2>
                {!isLoadingConnections && totalConnections > 0 && (
                  <span className="text-[11px] tabular-nums text-[#8A8780]">
                    {totalConnections}{' '}
                    {totalConnections === 1 ? 'item' : 'items'}
                  </span>
                )}
              </div>

              <div
                role="tablist"
                aria-label="Linked item categories"
                className="flex flex-wrap items-center gap-1.5"
              >
                {cfg.tabs.map((tab) => {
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
                      cacheRef.current.delete(
                        `${entityId}:${activeTab}:${currentPage}`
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
              ) : connectionsError && connections.length === 0 ? null : connections.length === 0 ? (
                <div className="rounded-lg border border-[#E5E3DD] bg-white px-4 py-10 text-center text-xs text-[#6B6965]">
                  {cfg.emptyConnectionsLabel}
                </div>
              ) : (
                <ol className="rounded-lg border border-[#E5E3DD] bg-white divide-y divide-[#EFECE6] overflow-hidden shadow-[0_1px_2px_rgba(20,20,19,0.03)]">
                  {connections.map((conn) => {
                    const detailHref = getEntityDetailHref(
                      conn.counterpart_type,
                      conn.counterpart_id,
                      fromPersonId || undefined
                    );
                    const isPub = conn.counterpart_type === 'publication';
                    const pubDate = formatFullDate(
                      conn.counterpart_published_at
                    );
                    const range = isPub
                      ? pubDate || formatFullDate(conn.counterpart_occurred_at)
                      : formatDateSpan(
                          conn.start_time || conn.counterpart_occurred_at,
                          conn.end_time || conn.counterpart_ended_at,
                          conn.is_ongoing
                        );

                    const tileContent = (
                      <div className="space-y-1">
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
                            <span className="text-[13.5px] font-semibold text-[#141413] group-hover:text-[#E54D2E] leading-5 transition-colors">
                              {decodeDisplayText(conn.counterpart_name)}
                            </span>
                            {conn.counterpart_publisher && (
                              <span className="text-[11px] font-medium text-[#8A8780] leading-5 shrink-0">
                                {conn.counterpart_publisher}
                              </span>
                            )}
                          </div>
                          {range && (
                            <span className="text-[11px] tabular-nums text-[#8A8780] leading-5 shrink-0">
                              {range}
                            </span>
                          )}
                        </div>
                        {conn.counterpart_description && (
                          <p className="text-[13px] text-[#5E5C57] leading-relaxed line-clamp-2">
                            {decodeDisplayText(conn.counterpart_description)}
                          </p>
                        )}
                      </div>
                    );

                    return (
                      <li key={conn.id}>
                        {detailHref ? (
                          <Link
                            href={detailHref}
                            className="group block px-4 py-3 hover:bg-[#FAF9F7] focus:outline-none focus:bg-[#FAF9F7] transition-colors cursor-pointer"
                          >
                            {tileContent}
                          </Link>
                        ) : (
                          <div className="px-4 py-3">{tileContent}</div>
                        )}
                      </li>
                    );
                  })}
                </ol>
              )}

              {/* Pagination Controls */}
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

export function EntityDetailView({ kind }: { kind: SupportedDetailKind }) {
  return (
    <Suspense
      fallback={
        <div className="min-h-screen bg-[#F7F6F3] text-[#141413] flex items-center justify-center text-xs text-[#6B6965]">
          Loading...
        </div>
      }
    >
      <EntityDetailInner kind={kind} />
    </Suspense>
  );
}
