'use client';

import { useState, useEffect, useCallback, useRef } from 'react';
import Link from 'next/link';
import { LoadingSpinner } from '../components/LoadingSpinner';
import {
  AuthUser,
  apiFetch,
  fetchCurrentUser,
  isAdminOrModerator,
} from '../lib/auth';
import { safeExternalUrl } from '../lib/format';

type AdminTab = 'health' | 'feedback' | 'pipelines';
type MediaVisibilityFilter = 'visible' | 'filtered' | 'all';

const CHECKS_PAGE_SIZE = 8;
const BIOS_PAGE_SIZE = 8;
const DUPLICATES_PAGE_SIZE = 6;
const MEDIA_PAGE_SIZE = 15;
const PIPELINE_RUN_HISTORY_LIMIT = 5;

interface QualityCheck {
  name: string;
  category: string;
  status: 'pass' | 'warn' | 'fail';
  weight: number;
  score: number;
  summary: string;
  sample_failures: string[];
}

interface QualitySummary {
  overall_status: 'pass' | 'warn' | 'fail';
  overall_score: number;
  evaluated_at: string;
  duration_ms: number;
  passed_checks: number;
  warned_checks: number;
  failed_checks: number;
  checks: QualityCheck[];
}

interface PipelineRunItem {
  id: string;
  pipeline_name: string;
  status: string;
  started_at: string;
  finished_at: string | null;
  duration_ms: number | null;
  summary: QualitySummary | Record<string, unknown> | null;
  error_message: string | null;
  error_traceback?: string | null;
  kibana_logs_url?: string | null;
  kibana_dashboard_url?: string | null;
}

interface PipelineCatalogItem {
  pipeline_name: string;
  label: string;
  description: string;
  schedule?: string | null;
  k8s_cronjob?: string | null;
  execution_mode?: string | null;
  trigger_endpoint: string | null;
  trigger_method: string;
  total_runs: number;
  latest_run: PipelineRunItem | null;
}

interface AdminOverview {
  graph: {
    total_entities: number;
    entities_by_type: Record<string, number>;
    total_connections: number;
    total_media_outlets: number;
  };
  media_distribution: {
    total_publications: number;
    rated_publications: number;
    visible_publications?: number;
    hidden_publications?: number;
    avg_reliability: number;
    by_leaning: Record<string, number>;
  };
  latest_quality: PipelineRunItem | null;
  recent_runs: PipelineRunItem[];
}

interface MissingBioItem {
  id: string;
  name: string;
  country_code: string | null;
  description: string | null;
  connection_count: number;
  relevance_score?: number;
}

interface MissingBiosResponse {
  items: MissingBioItem[];
  page: number;
  page_size: number;
  has_more: boolean;
  total: number | null;
  total_pages: number | null;
}

interface DuplicatePersonSummary {
  id: string;
  name: string;
  description?: string | null;
  country_code?: string | null;
  external_id?: string | null;
  connection_count?: number;
  relevance_score?: number;
  missing?: boolean;
}

interface DuplicateCandidateItem {
  id: string;
  status: string;
  similarity_score: number;
  description_similarity: number;
  name_similarity: number;
  shared_neighbors: number;
  reasons: string[];
  person_a: DuplicatePersonSummary;
  person_b: DuplicatePersonSummary;
  created_at: string;
}

interface DuplicateCandidatesResponse {
  items: DuplicateCandidateItem[];
  total: number;
  page: number;
  page_size: number;
  total_pages: number;
}

interface MediaOutletItem {
  domain: string;
  name: string;
  country_code: string | null;
  political_leaning: string;
  leaning_score: number;
  reliability_tier: string;
  reliability_score: number;
  is_visible?: boolean;
  is_filtered_out: boolean;
  visibility_reason?: string;
  publication_count: number;
  human_verified: boolean;
  notes: string | null;
}

interface PaginatedMediaOutletsResponse {
  items: MediaOutletItem[];
  counts?: {
    all: number;
    visible: number;
    filtered: number;
    unrated?: number;
  };
  total: number;
  page: number;
  page_size: number;
  total_pages: number;
}

const ADMIN_TABS: { id: AdminTab; label: string }[] = [
  { id: 'health', label: 'Data Health' },
  { id: 'feedback', label: 'Human Feedback' },
  { id: 'pipelines', label: 'Pipelines & Evaluations' },
];

const MEDIA_VISIBILITY_TABS: { id: MediaVisibilityFilter; label: string }[] = [
  { id: 'visible', label: 'Visible' },
  { id: 'filtered', label: 'Filtered out' },
  { id: 'all', label: 'All' },
];

const VISIBILITY_COLUMN_INFO =
  'Controls whether articles from this outlet appear in the public UI. When Visible, articles are shown; when Filtered out, articles are still ingested, weighted, and stored, but hidden from public pages.';

function resolveOutletVisible(outlet: MediaOutletItem): boolean {
  if (typeof outlet.is_visible === 'boolean') return outlet.is_visible;
  return !outlet.is_filtered_out;
}

function resolveOutletVisibilityReason(outlet: MediaOutletItem): string {
  if (outlet.visibility_reason) return outlet.visibility_reason;
  const visible = resolveOutletVisible(outlet);
  if (visible) {
    if (outlet.human_verified) {
      return outlet.reliability_tier === 'unrated'
        ? 'Visible: manually enabled by a moderator (reliability not yet rated).'
        : `Visible: rated ${outlet.reliability_tier} reliability and approved by a moderator.`;
    }
    return `Visible: curated ${outlet.reliability_tier}-reliability source shown in the public UI.`;
  }
  if (outlet.reliability_tier === 'unrated' && !outlet.human_verified) {
    return 'Filtered out: unrated source (hidden by default until enabled or rated). Articles are still ingested and weighted.';
  }
  if (outlet.human_verified) {
    return 'Filtered out: manually hidden by a moderator. Articles are still ingested, weighted, and stored.';
  }
  return 'Filtered out: excluded from public UI display (articles remain stored and weighted).';
}

function InfoTooltipButton({
  label,
  text,
}: {
  label: string;
  text: string;
}) {
  return (
    <span className="relative inline-flex items-center group">
      <button
        type="button"
        aria-label={label}
        title={text}
        className="w-4 h-4 rounded-full border border-[#C8C5BD] bg-[#FAF9F6] text-[10px] font-semibold leading-none text-[#5E5C57] hover:text-[#181817] hover:border-[#181817] inline-flex items-center justify-center cursor-help focus:outline-none focus:border-[#181817]"
      >
        i
      </button>
      <span
        role="tooltip"
        className="pointer-events-none hidden group-hover:block group-focus-within:block absolute right-0 top-full mt-1.5 z-30 w-64 rounded border border-[#D4D1C9] bg-[#181817] px-2.5 py-2 text-left text-[11px] font-normal leading-snug text-[#FAF9F6] whitespace-normal"
      >
        {text}
      </span>
    </span>
  );
}

const FRIENDLY_CHECK_LABELS: Record<string, string> = {
  golden_links: 'Key political connections',
  domain_schema_compliance: 'Valid relationship types',
  ner_person_hygiene: 'Clean people names',
  description_quality: 'Complete biographies',
  regional_coverage: 'Regional coverage',
  top_people_completeness: 'Rich profiles for top people',
  publication_timestamp_separation: 'Separate article & event dates',
  provenance_coverage: 'Verified sources attached',
  weight_freshness_consistency: 'Up-to-date relevance rankings',
  duplicate_rate: 'Minimal duplicate entries',
  temporal_validity: 'Accurate dates & timelines',
  ingestion_recency: 'Fresh incoming data',
  media_source_diversity: 'Balanced & rated news outlets',
};

const LEANING_SCORE_DEFAULT: Record<string, number> = {
  left: -0.75,
  center_left: -0.35,
  center: 0.0,
  center_right: 0.35,
  right: 0.75,
  unknown: 0.0,
};

const RELIABILITY_SCORE_DEFAULT: Record<string, number> = {
  high: 0.9,
  medium: 0.72,
  low: 0.4,
  unrated: 0.5,
};

function StatusLabel({ status }: { status: string }) {
  if (status === 'pass' || status === 'succeeded') {
    return (
      <span className="text-[11px] font-medium text-[#3F5F4A]">Healthy</span>
    );
  }
  if (status === 'warn' || status === 'running') {
    return (
      <span className="text-[11px] font-medium text-[#7C5A1E]">
        {status === 'running' ? 'Running' : 'Attention'}
      </span>
    );
  }
  if (status === 'none') {
    return (
      <span className="text-[11px] font-medium text-[#7A7872]">Not run</span>
    );
  }
  return (
    <span className="text-[11px] font-medium text-[#9B2C2C]">
      {status === 'failed' ? 'Failed' : 'Issue'}
    </span>
  );
}

function TablePagination({
  page,
  totalPages,
  total,
  hasMore,
  loading,
  label,
  onPageChange,
}: {
  page: number;
  totalPages?: number | null;
  total?: number | null;
  hasMore?: boolean;
  loading?: boolean;
  label: string;
  onPageChange: (nextPage: number) => void;
}) {
  const canPrev = page > 1;
  const canNext =
    typeof totalPages === 'number' ? page < totalPages : Boolean(hasMore);
  if (!canPrev && !canNext) return null;

  return (
    <nav
      aria-label={label}
      className="px-3.5 py-2 border-b border-[#E6E4DE] bg-[#FAF9F6] flex items-center justify-between gap-3 text-[11px] text-[#6B6965]"
    >
      <span className="tabular-nums">
        Page {page}
        {typeof totalPages === 'number' ? ` of ${totalPages}` : ''}
        {typeof total === 'number' ? ` (${total.toLocaleString()} total)` : ''}
      </span>
      <div className="flex items-center gap-2">
        <button
          type="button"
          disabled={!canPrev || Boolean(loading)}
          onClick={() => onPageChange(page - 1)}
          className="h-6 px-2.5 rounded border border-[#D4D1C9] bg-white hover:bg-[#F3F2EE] disabled:opacity-40 text-[11px] font-medium text-[#181817] cursor-pointer disabled:cursor-default"
        >
          Previous
        </button>
        <button
          type="button"
          disabled={!canNext || Boolean(loading)}
          onClick={() => onPageChange(page + 1)}
          className="h-6 px-2.5 rounded border border-[#D4D1C9] bg-white hover:bg-[#F3F2EE] disabled:opacity-40 text-[11px] font-medium text-[#181817] cursor-pointer disabled:cursor-default"
        >
          Next
        </button>
      </div>
    </nav>
  );
}

function formatDurationSeconds(ms: number | null | undefined): string | null {
  if (ms === null || ms === undefined || !Number.isFinite(ms)) return null;
  const sec = ms / 1000;
  return sec >= 10 ? `${sec.toFixed(1)}s` : `${sec.toFixed(2)}s`;
}

function formatTimestamp(iso: string | null | undefined): string {
  if (!iso) return '';
  return iso.slice(0, 16).replace('T', ' ');
}

function readInitialTab(): AdminTab {
  if (typeof window === 'undefined') return 'health';
  const t = new URLSearchParams(window.location.search).get('tab');
  if (t === 'feedback' || t === 'pipelines' || t === 'health') return t;
  return 'health';
}

export default function AdminDashboardPage() {
  const [currentUser, setCurrentUser] = useState<AuthUser | null>(null);
  const [authChecked, setAuthChecked] = useState(false);
  const [activeTab, setActiveTab] = useState<AdminTab>('health');
  const tabSwitchSeqRef = useRef(0);

  // Tab 1: Data Health
  const [overview, setOverview] = useState<AdminOverview | null>(null);
  const [checksPage, setChecksPage] = useState(1);

  // Tab 2A: Missing Biographies (fast index-ordered by connection_count DESC)
  const [missingBios, setMissingBios] = useState<MissingBioItem[]>([]);
  const [biosPage, setBiosPage] = useState(1);
  const [biosHasMore, setBiosHasMore] = useState(false);
  const [biosLoading, setBiosLoading] = useState(false);
  const [bioDrafts, setBioDrafts] = useState<Record<string, string>>({});

  // Tab 2B: Embedding-Based Duplicate People Review
  const [dupItems, setDupItems] = useState<DuplicateCandidateItem[]>([]);
  const [dupPage, setDupPage] = useState(1);
  const [dupTotal, setDupTotal] = useState(0);
  const [dupTotalPages, setDupTotalPages] = useState(1);
  const [dupLoading, setDupLoading] = useState(false);

  // Tab 2C: Media Filtering & Simplified Rating
  const [outlets, setOutlets] = useState<MediaOutletItem[]>([]);
  const [mediaCounts, setMediaCounts] = useState<{
    all: number;
    visible: number;
    filtered: number;
  }>({ all: 0, visible: 0, filtered: 0 });
  const [mediaVisibility, setMediaVisibility] =
    useState<MediaVisibilityFilter>('all');
  const [mediaSearch, setMediaSearch] = useState('');
  const [mediaPage, setMediaPage] = useState(1);
  const [mediaTotal, setMediaTotal] = useState(0);
  const [mediaTotalPages, setMediaTotalPages] = useState(1);
  const [mediaLoading, setMediaLoading] = useState(false);
  const [mediaUpdatingDomain, setMediaUpdatingDomain] = useState<string | null>(
    null
  );
  const [showAddMedia, setShowAddMedia] = useState(false);
  const [newMediaDomain, setNewMediaDomain] = useState('');
  const [newMediaName, setNewMediaName] = useState('');
  const [newMediaCountry, setNewMediaCountry] = useState('');
  const [newMediaLeaning, setNewMediaLeaning] = useState('center');
  const [newMediaTier, setNewMediaTier] = useState('high');
  const [newMediaFilteredOut, setNewMediaFilteredOut] = useState(false);

  // Tab 3: Pipelines & Evaluations (Scheduled K8s CronJobs + On-Demand Last 5 Runs)
  const [pipelineCatalog, setPipelineCatalog] = useState<PipelineCatalogItem[]>(
    []
  );
  const [expandedPipelines, setExpandedPipelines] = useState<
    Record<string, boolean>
  >({});
  const [runsByPipeline, setRunsByPipeline] = useState<
    Record<string, PipelineRunItem[]>
  >({});
  const [loadingRunsFor, setLoadingRunsFor] = useState<Record<string, boolean>>(
    {}
  );
  const [expandedTracebacks, setExpandedTracebacks] = useState<
    Record<string, boolean>
  >({});

  const [isLoading, setIsLoading] = useState(true);
  const [isRefreshing, setIsRefreshing] = useState(false);
  const [healthLoaded, setHealthLoaded] = useState(false);
  const [feedbackLoaded, setFeedbackLoaded] = useState(false);
  const [pipelinesLoaded, setPipelinesLoaded] = useState(false);
  const [tabLoading, setTabLoading] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [notice, setNotice] = useState<string | null>(null);
  const [busyAction, setBusyAction] = useState<string | null>(null);

  const fetchOverview = useCallback(async () => {
    const res = await apiFetch('/api/admin/overview');
    if (!res.ok) throw new Error('Unable to load data health summary.');
    return (await res.json()) as AdminOverview;
  }, []);

  const fetchMissingBiosPage = useCallback(async (targetPage: number) => {
    const params = new URLSearchParams({
      page: String(targetPage),
      page_size: String(BIOS_PAGE_SIZE),
    });
    const res = await apiFetch(`/api/admin/missing-bios?${params.toString()}`);
    if (!res.ok) throw new Error('Unable to load people needing biographies.');
    return (await res.json()) as MissingBiosResponse;
  }, []);

  const fetchDuplicatePeoplePage = useCallback(async (targetPage: number) => {
    const params = new URLSearchParams({
      status: 'pending',
      page: String(targetPage),
      page_size: String(DUPLICATES_PAGE_SIZE),
    });
    const res = await apiFetch(
      `/api/admin/duplicate-people?${params.toString()}`
    );
    if (!res.ok) {
      return {
        items: [],
        total: 0,
        page: 1,
        page_size: DUPLICATES_PAGE_SIZE,
        total_pages: 1,
      } as DuplicateCandidatesResponse;
    }
    return (await res.json()) as DuplicateCandidatesResponse;
  }, []);

  const fetchMediaOutletsPage = useCallback(
    async (
      targetPage: number,
      visibility: MediaVisibilityFilter,
      searchTerm: string
    ) => {
      const params = new URLSearchParams({
        visibility,
        page: String(targetPage),
        page_size: String(MEDIA_PAGE_SIZE),
      });
      if (searchTerm.trim()) params.set('search', searchTerm.trim());
      const res = await apiFetch(
        `/api/admin/media-outlets?${params.toString()}`
      );
      if (!res.ok) throw new Error('Unable to load media outlets.');
      return (await res.json()) as PaginatedMediaOutletsResponse;
    },
    []
  );

  const fetchPipelineCatalog = useCallback(async () => {
    const res = await apiFetch('/api/system/pipelines/catalog');
    if (!res.ok) throw new Error('Unable to load pipelines status.');
    const data = (await res.json()) as { items: PipelineCatalogItem[] };
    return Array.isArray(data.items) ? data.items : [];
  }, []);

  const fetchRunsForPipeline = useCallback(async (pipelineName: string) => {
    const res = await apiFetch(
      `/api/system/pipelines/${encodeURIComponent(pipelineName)}/runs?limit=${PIPELINE_RUN_HISTORY_LIMIT}`
    );
    if (!res.ok) throw new Error('Unable to load pipeline run history.');
    const data = (await res.json()) as { items: PipelineRunItem[] };
    return Array.isArray(data.items) ? data.items : [];
  }, []);

  const applyMediaPayload = (data: PaginatedMediaOutletsResponse) => {
    const items = Array.isArray(data.items) ? data.items : [];
    const total = Number(data.total ?? items.length);
    setOutlets(items);
    if (data.counts) {
      setMediaCounts({
        all: Number(data.counts.all ?? 0),
        visible: Number(data.counts.visible ?? 0),
        filtered: Number(data.counts.filtered ?? 0),
      });
    }
    setMediaTotal(total);
    setMediaPage(Number(data.page || 1));
    setMediaTotalPages(
      Math.max(1, Number(data.total_pages || Math.ceil(total / MEDIA_PAGE_SIZE)))
    );
  };

  const applyDuplicatePayload = (data: DuplicateCandidatesResponse) => {
    const items = Array.isArray(data.items) ? data.items : [];
    const total = Number(data.total ?? items.length);
    setDupItems(items);
    setDupTotal(total);
    setDupPage(Number(data.page || 1));
    setDupTotalPages(
      Math.max(
        1,
        Number(data.total_pages || Math.ceil(total / DUPLICATES_PAGE_SIZE))
      )
    );
  };

  const loadHealthTab = useCallback(async () => {
    const ovData = await fetchOverview();
    setOverview(ovData);
    setHealthLoaded(true);
  }, [fetchOverview]);

  const loadFeedbackTab = useCallback(
    async (opts?: {
      biosP?: number;
      dupP?: number;
      mediaP?: number;
      mediaVis?: MediaVisibilityFilter;
      mediaQ?: string;
    }) => {
      const bP = opts?.biosP ?? 1;
      const dP = opts?.dupP ?? 1;
      const mP = opts?.mediaP ?? 1;
      const mVis = opts?.mediaVis ?? 'all';
      const mQ = opts?.mediaQ ?? '';

      const [biosRes, dupRes, mediaRes] = await Promise.allSettled([
        fetchMissingBiosPage(bP),
        fetchDuplicatePeoplePage(dP),
        fetchMediaOutletsPage(mP, mVis, mQ),
      ]);

      const sectionErrors: string[] = [];
      if (biosRes.status === 'fulfilled') {
        setMissingBios(biosRes.value.items || []);
        setBiosPage(Number(biosRes.value.page || 1));
        setBiosHasMore(Boolean(biosRes.value.has_more));
      } else {
        sectionErrors.push('missing biographies');
      }
      if (dupRes.status === 'fulfilled') {
        applyDuplicatePayload(dupRes.value);
      } else {
        sectionErrors.push('duplicate people');
      }
      if (mediaRes.status === 'fulfilled') {
        applyMediaPayload(mediaRes.value);
      } else {
        sectionErrors.push('media outlets');
      }
      setFeedbackLoaded(true);
      if (sectionErrors.length > 0) {
        setError(`Some sections could not be loaded: ${sectionErrors.join(', ')}.`);
      }
    },
    [fetchMissingBiosPage, fetchDuplicatePeoplePage, fetchMediaOutletsPage]
  );

  const loadPipelinesTab = useCallback(async () => {
    const catalogData = await fetchPipelineCatalog();
    setPipelineCatalog(catalogData);
    setPipelinesLoaded(true);
  }, [fetchPipelineCatalog]);

  const loadActiveTab = useCallback(
    async (tab: AdminTab, force = false) => {
      if (tab === 'health' && (!healthLoaded || force)) {
        await loadHealthTab();
      } else if (tab === 'feedback' && (!feedbackLoaded || force)) {
        await loadFeedbackTab();
      } else if (tab === 'pipelines' && (!pipelinesLoaded || force)) {
        await loadPipelinesTab();
      }
    },
    [
      healthLoaded,
      feedbackLoaded,
      pipelinesLoaded,
      loadHealthTab,
      loadFeedbackTab,
      loadPipelinesTab,
    ]
  );

  const refreshData = useCallback(async () => {
    setIsRefreshing(true);
    setError(null);
    try {
      const tasks: Promise<void>[] = [];
      if (activeTab === 'health' || healthLoaded) tasks.push(loadHealthTab());
      if (activeTab === 'feedback' || feedbackLoaded) {
        tasks.push(
          loadFeedbackTab({
            biosP: biosPage,
            dupP: dupPage,
            mediaP: mediaPage,
            mediaVis: mediaVisibility,
            mediaQ: mediaSearch,
          })
        );
      }
      if (activeTab === 'pipelines' || pipelinesLoaded) tasks.push(loadPipelinesTab());
      const settled = await Promise.allSettled(tasks);
      if (settled.every((r) => r.status === 'rejected')) {
        setError('Unable to load data quality information right now.');
      }

      const openNames = Object.keys(expandedPipelines).filter(
        (k) => expandedPipelines[k]
      );
      if (openNames.length > 0) {
        const refreshed = await Promise.all(
          openNames.map(async (name) => ({
            name,
            runs: await fetchRunsForPipeline(name).catch(() => null),
          }))
        );
        setRunsByPipeline((prev) => {
          const next = { ...prev };
          for (const item of refreshed) {
            if (item.runs) next[item.name] = item.runs;
          }
          return next;
        });
      }
    } finally {
      setIsLoading(false);
      setIsRefreshing(false);
    }
  }, [
    activeTab,
    biosPage,
    dupPage,
    mediaPage,
    mediaVisibility,
    mediaSearch,
    healthLoaded,
    feedbackLoaded,
    pipelinesLoaded,
    loadHealthTab,
    loadFeedbackTab,
    loadPipelinesTab,
    expandedPipelines,
    fetchRunsForPipeline,
  ]);

  // Auth hydration + load ONLY the initial active tab on mount (fast, resilient!)
  useEffect(() => {
    let cancelled = false;
    const initialTab = readInitialTab();
    fetchCurrentUser()
      .then(async (u) => {
        if (cancelled) return;
        setActiveTab(initialTab);
        setCurrentUser(u);
        setAuthChecked(true);
        if (!isAdminOrModerator(u)) {
          setIsLoading(false);
          return;
        }
        try {
          if (initialTab === 'feedback') {
            await loadFeedbackTab({
              biosP: 1,
              dupP: 1,
              mediaP: 1,
              mediaVis: 'all',
              mediaQ: '',
            });
          } else if (initialTab === 'pipelines') {
            await loadPipelinesTab();
          } else {
            await loadHealthTab();
          }
        } catch {
          if (!cancelled) {
            setError('Unable to load data quality information right now.');
          }
        } finally {
          if (!cancelled) setIsLoading(false);
        }
      })
      .catch(() => {
        if (!cancelled) {
          setAuthChecked(true);
          setIsLoading(false);
          setError('Unable to verify session right now.');
        }
      });
    return () => {
      cancelled = true;
    };
  }, [loadHealthTab, loadFeedbackTab, loadPipelinesTab]);

  const switchTab = (nextTab: AdminTab) => {
    setActiveTab(nextTab);
    if (typeof window !== 'undefined') {
      const url = new URL(window.location.href);
      if (nextTab === 'health') {
        url.searchParams.delete('tab');
      } else {
        url.searchParams.set('tab', nextTab);
      }
      window.history.replaceState({}, '', url.toString());
    }
    const needsLoad =
      (nextTab === 'health' && !healthLoaded) ||
      (nextTab === 'feedback' && !feedbackLoaded) ||
      (nextTab === 'pipelines' && !pipelinesLoaded);
    if (needsLoad && isAdminOrModerator(currentUser)) {
      const seq = ++tabSwitchSeqRef.current;
      setTabLoading(true);
      setError(null);
      void loadActiveTab(nextTab, false)
        .catch(() => {
          if (tabSwitchSeqRef.current === seq) {
            setError('Unable to load this admin section right now.');
          }
        })
        .finally(() => {
          if (tabSwitchSeqRef.current === seq) {
            setTabLoading(false);
          }
        });
    }
  };

  const handleBiosPageChange = async (nextPage: number) => {
    if (nextPage < 1 || biosLoading) return;
    setBiosLoading(true);
    setError(null);
    try {
      const data = await fetchMissingBiosPage(nextPage);
      setMissingBios(data.items || []);
      setBiosPage(Number(data.page || 1));
      setBiosHasMore(Boolean(data.has_more));
    } catch {
      setError('Unable to load missing biographies right now.');
    } finally {
      setBiosLoading(false);
    }
  };

  const handleDuplicatePageChange = async (nextPage: number) => {
    if (nextPage < 1 || nextPage > dupTotalPages || dupLoading) return;
    setDupLoading(true);
    setError(null);
    try {
      const data = await fetchDuplicatePeoplePage(nextPage);
      applyDuplicatePayload(data);
    } catch {
      setError('Unable to load duplicate candidates right now.');
    } finally {
      setDupLoading(false);
    }
  };

  const handleMediaFilterChange = async (
    nextPage: number,
    vis: MediaVisibilityFilter = mediaVisibility,
    searchTerm: string = mediaSearch
  ) => {
    if (nextPage < 1 || mediaLoading) return;
    setMediaLoading(true);
    setError(null);
    try {
      const data = await fetchMediaOutletsPage(nextPage, vis, searchTerm);
      setMediaVisibility(vis);
      applyMediaPayload(data);
    } catch {
      setError('Unable to load media outlets right now.');
    } finally {
      setMediaLoading(false);
    }
  };

  const handleMediaSearchSubmit = async (e: React.FormEvent) => {
    e.preventDefault();
    await handleMediaFilterChange(1, mediaVisibility, mediaSearch);
  };

  const runSectionAction = async (
    label: string,
    path: string,
    method: 'POST' | 'PUT' | 'PATCH' | 'DELETE',
    body: unknown,
    onDone: () => Promise<void>
  ): Promise<boolean> => {
    setBusyAction(label);
    setNotice(null);
    setError(null);
    try {
      const res = await apiFetch(path, {
        method,
        body: body !== undefined ? JSON.stringify(body) : undefined,
      });
      if (!res.ok) {
        const errBody = await res.json().catch(() => ({}));
        throw new Error(errBody.detail || `${label} could not be completed.`);
      }
      await onDone();
      setNotice(`${label} completed.`);
      return true;
    } catch (err: unknown) {
      setError(err instanceof Error ? err.message : `${label} failed.`);
      return false;
    } finally {
      setBusyAction(null);
    }
  };

  const handleSaveBio = async (entityId: string) => {
    const desc = (bioDrafts[entityId] || '').trim();
    if (!desc) return;
    await runSectionAction(
      'Biography saved',
      `/api/admin/entities/${entityId}`,
      'PATCH',
      { description: desc },
      async () => {
        const biosData = await fetchMissingBiosPage(biosPage);
        setMissingBios(biosData.items || []);
        setBiosPage(Number(biosData.page || 1));
        setBiosHasMore(Boolean(biosData.has_more));
      }
    );
  };

  const handleMergeDuplicate = async (
    candidate: DuplicateCandidateItem,
    keepId: string,
    keepName: string
  ) => {
    await runSectionAction(
      `Merged into "${keepName}"`,
      `/api/admin/duplicate-people/${candidate.id}/merge`,
      'POST',
      { keep_id: keepId },
      async () => {
        const dupData = await fetchDuplicatePeoplePage(dupPage);
        applyDuplicatePayload(dupData);
      }
    );
  };

  const handleDismissDuplicate = async (candidate: DuplicateCandidateItem) => {
    await runSectionAction(
      'Marked as not duplicates',
      `/api/admin/duplicate-people/${candidate.id}/dismiss`,
      'POST',
      undefined,
      async () => {
        const dupData = await fetchDuplicatePeoplePage(dupPage);
        applyDuplicatePayload(dupData);
      }
    );
  };

  const handleInlineMediaPatch = async (
    domain: string,
    patch: Record<string, unknown>
  ) => {
    setMediaUpdatingDomain(domain);
    setError(null);
    setNotice(null);
    try {
      const res = await apiFetch(
        `/api/admin/media-outlets/${encodeURIComponent(domain)}`,
        {
          method: 'PATCH',
          body: JSON.stringify(patch),
        }
      );
      if (!res.ok) {
        const errBody = await res.json().catch(() => ({}));
        throw new Error(errBody.detail || 'Unable to update media outlet.');
      }
      const mediaData = await fetchMediaOutletsPage(
        mediaPage,
        mediaVisibility,
        mediaSearch
      );
      applyMediaPayload(mediaData);
      setNotice(`Updated ${domain}.`);
    } catch (err: unknown) {
      setError(
        err instanceof Error ? err.message : 'Unable to update media outlet.'
      );
    } finally {
      setMediaUpdatingDomain(null);
    }
  };

  const handleAddMediaOutlet = async (e: React.FormEvent) => {
    e.preventDefault();
    if (!newMediaDomain.trim()) return;
    const isVisible = !newMediaFilteredOut;
    const ok = await runSectionAction(
      'Media outlet saved',
      '/api/admin/media-outlets',
      'PUT',
      {
        domain: newMediaDomain.trim(),
        name: newMediaName.trim() || newMediaDomain.trim(),
        country_code: newMediaCountry.trim().toUpperCase() || null,
        political_leaning: newMediaLeaning,
        leaning_score: LEANING_SCORE_DEFAULT[newMediaLeaning] ?? 0.0,
        reliability_tier: newMediaTier,
        reliability_score: RELIABILITY_SCORE_DEFAULT[newMediaTier] ?? 0.5,
        is_visible: isVisible,
        is_filtered_out: !isVisible,
      },
      async () => {
        const mediaData = await fetchMediaOutletsPage(
          1,
          mediaVisibility,
          mediaSearch
        );
        applyMediaPayload(mediaData);
      }
    );
    if (ok) {
      setNewMediaDomain('');
      setNewMediaName('');
      setNewMediaCountry('');
      setNewMediaFilteredOut(false);
      setShowAddMedia(false);
    }
  };

  const handleTogglePipelineRuns = async (pipelineName: string) => {
    const currentlyOpen = Boolean(expandedPipelines[pipelineName]);
    if (currentlyOpen) {
      setExpandedPipelines((prev) => ({ ...prev, [pipelineName]: false }));
      return;
    }
    setExpandedPipelines((prev) => ({ ...prev, [pipelineName]: true }));
    setLoadingRunsFor((prev) => ({ ...prev, [pipelineName]: true }));
    try {
      const runs = await fetchRunsForPipeline(pipelineName);
      setRunsByPipeline((prev) => ({ ...prev, [pipelineName]: runs }));
    } catch {
      setError(`Unable to load recent runs for ${pipelineName}.`);
    } finally {
      setLoadingRunsFor((prev) => ({ ...prev, [pipelineName]: false }));
    }
  };

  const latestQuality = overview?.latest_quality?.summary as
    | QualitySummary
    | undefined;
  const allChecks = latestQuality?.checks || [];
  const checksTotalPages = Math.max(
    1,
    Math.ceil(allChecks.length / CHECKS_PAGE_SIZE)
  );
  const safeChecksPage = Math.min(checksPage, checksTotalPages);
  const pagedChecks = allChecks.slice(
    (safeChecksPage - 1) * CHECKS_PAGE_SIZE,
    safeChecksPage * CHECKS_PAGE_SIZE
  );

  const leaningCounts = overview?.media_distribution.by_leaning || {};
  const leftTotal =
    (leaningCounts.left || 0) + (leaningCounts.center_left || 0);
  const centerTotal = leaningCounts.center || 0;
  const rightTotal =
    (leaningCounts.right || 0) + (leaningCounts.center_right || 0);

  const canAccessAdmin = isAdminOrModerator(currentUser);

  return (
    <div className="min-h-screen bg-[#FAF9F6] text-[#181817] flex flex-col">
      <header className="sticky top-0 z-20 border-b border-[#E6E4DE] bg-[#FAF9F6]/95 backdrop-blur-sm">
        <div className="w-full max-w-4xl h-11 mx-auto px-4 sm:px-6 flex items-center justify-between gap-4">
          <div className="flex items-center gap-2.5 text-xs min-w-0">
            <Link
              href="/"
              className="text-[#6B6965] hover:text-[#181817] transition-colors"
            >
              People
            </Link>
            <span className="text-[#C8C5BD]">/</span>
            <h1 className="text-[13px] font-semibold tracking-[-0.01em] text-[#181817]">
              Admin
            </h1>
          </div>

          <div className="flex items-center gap-4 text-xs">
            <Link
              href="/account"
              className="text-[#6B6965] hover:text-[#181817] transition-colors"
            >
              {currentUser ? currentUser.name : 'Log in'}
            </Link>
            {canAccessAdmin && (
              <button
                type="button"
                onClick={() => refreshData()}
                disabled={busyAction !== null || isRefreshing}
                className="inline-flex items-center gap-1.5 text-[#6B6965] hover:text-[#181817] disabled:opacity-40 cursor-pointer"
              >
                {(busyAction || isRefreshing) && (
                  <LoadingSpinner label="Working" />
                )}
                <span>
                  {busyAction || isRefreshing ? 'Working…' : 'Refresh'}
                </span>
              </button>
            )}
          </div>
        </div>

        {/* Horizontal Section Navbar */}
        {canAccessAdmin && (
          <nav
            aria-label="Admin sections"
            className="w-full max-w-4xl mx-auto px-4 sm:px-6 border-t border-[#ECEAE4] flex items-center gap-6 overflow-x-auto"
          >
            <div role="tablist" className="flex items-center gap-6">
              {ADMIN_TABS.map((tab) => {
                const selected = activeTab === tab.id;
                return (
                  <button
                    key={tab.id}
                    type="button"
                    role="tab"
                    aria-selected={selected}
                    onClick={() => switchTab(tab.id)}
                    className={`py-2.5 text-xs border-b-2 transition-colors whitespace-nowrap cursor-pointer ${
                      selected
                        ? 'border-[#181817] text-[#181817] font-semibold'
                        : 'border-transparent text-[#6B6965] hover:text-[#181817]'
                    }`}
                  >
                    {tab.label}
                  </button>
                );
              })}
            </div>
          </nav>
        )}
      </header>

      <main className="flex-1 w-full max-w-4xl mx-auto px-4 sm:px-6 py-7 space-y-8">
        {!authChecked || isLoading ? (
          <div className="py-10 flex justify-center">
            <LoadingSpinner label="Loading…" showLabel />
          </div>
        ) : !canAccessAdmin ? (
          <section className="py-12 max-w-sm mx-auto text-center space-y-3">
            <h2 className="text-sm font-semibold text-[#181817]">
              Admin or moderator access required
            </h2>
            <p className="text-xs text-[#6B6965] leading-relaxed">
              {currentUser
                ? 'Your account does not have permission to view admin tools.'
                : 'Sign in with an admin or moderator account to continue.'}
            </p>
            <div className="pt-1">
              <Link
                href="/account"
                className="inline-flex items-center justify-center h-8 px-4 rounded border border-[#181817] bg-[#181817] hover:bg-[#2E2D2A] text-white text-xs font-medium"
              >
                {currentUser ? 'Account' : 'Sign in'}
              </Link>
            </div>
          </section>
        ) : (
          <>
            {error && (
              <p
                role="alert"
                className="border-l-2 border-[#9B2C2C] pl-3 py-1 text-xs text-[#9B2C2C]"
              >
                {error}
              </p>
            )}
            {notice && (
              <p
                role="status"
                className="border-l-2 border-[#3F5F4A] pl-3 py-1 text-xs text-[#3F5F4A]"
              >
                {notice}
              </p>
            )}
            {tabLoading && (
              <div className="py-6 flex justify-center">
                <LoadingSpinner label="Loading section…" showLabel />
              </div>
            )}

            {/* TAB 1: DATA HEALTH */}
            {activeTab === 'health' && overview && (
              <section aria-label="Data quality checks" className="space-y-4">
                <div className="flex flex-wrap items-baseline justify-between gap-3 pb-3 border-b border-[#E6E4DE]">
                  <div className="flex items-baseline gap-3">
                    <h2 className="text-sm font-semibold">Data Health</h2>
                    {latestQuality ? (
                      <span className="text-sm font-semibold tabular-nums">
                        {Math.round(latestQuality.overall_score)}/100
                      </span>
                    ) : (
                      <span className="text-xs text-[#7A7872]">
                        Not evaluated
                      </span>
                    )}
                    {latestQuality && (
                      <StatusLabel status={latestQuality.overall_status} />
                    )}
                  </div>
                  {latestQuality && (
                    <span className="text-[11px] text-[#7A7872] tabular-nums">
                      {latestQuality.passed_checks} healthy ·{' '}
                      {latestQuality.warned_checks} attention ·{' '}
                      {latestQuality.failed_checks} issues
                    </span>
                  )}
                </div>

                <p className="text-xs text-[#6B6965] tabular-nums">
                  People{' '}
                  <strong className="font-medium text-[#181817]">
                    {(
                      overview.graph.entities_by_type.person || 0
                    ).toLocaleString()}
                  </strong>
                  {' · '}Events{' '}
                  <strong className="font-medium text-[#181817]">
                    {(
                      overview.graph.entities_by_type.event || 0
                    ).toLocaleString()}
                  </strong>
                  {' · '}Orgs{' '}
                  <strong className="font-medium text-[#181817]">
                    {(
                      overview.graph.entities_by_type.organization || 0
                    ).toLocaleString()}
                  </strong>
                  {' · '}Places{' '}
                  <strong className="font-medium text-[#181817]">
                    {(
                      overview.graph.entities_by_type.place || 0
                    ).toLocaleString()}
                  </strong>
                  {' · '}Articles{' '}
                  <strong className="font-medium text-[#181817]">
                    {(
                      overview.graph.entities_by_type.publication || 0
                    ).toLocaleString()}
                  </strong>
                </p>

                {allChecks.length > 0 && (
                  <div>
                    <div className="divide-y divide-[#ECEAE4] border-y border-[#E6E4DE] bg-white">
                      {pagedChecks.map((chk) => (
                        <div key={chk.name} className="px-3.5 py-2.5 space-y-1">
                          <div className="flex items-baseline justify-between gap-3 text-xs">
                            <div className="flex items-baseline gap-2.5 min-w-0">
                              <span className="w-16 shrink-0">
                                <StatusLabel status={chk.status} />
                              </span>
                              <span className="font-medium text-[#181817]">
                                {FRIENDLY_CHECK_LABELS[chk.name] || chk.name}
                              </span>
                            </div>
                            <span className="text-[11px] tabular-nums text-[#6B6965] shrink-0">
                              {Math.round(chk.score)}%
                            </span>
                          </div>
                          <p className="text-[11px] text-[#6B6965] pl-[74px]">
                            {chk.summary}
                          </p>
                          {chk.sample_failures.length > 0 && (
                            <ul className="pl-[88px] list-disc text-[11px] text-[#9B2C2C] space-y-0.5">
                              {chk.sample_failures.slice(0, 5).map((f, idx) => (
                                <li key={idx}>{f}</li>
                              ))}
                            </ul>
                          )}
                        </div>
                      ))}
                    </div>
                    <TablePagination
                      page={safeChecksPage}
                      totalPages={checksTotalPages}
                      total={allChecks.length}
                      label="Data quality checks pagination"
                      onPageChange={setChecksPage}
                    />
                  </div>
                )}
              </section>
            )}

            {/* TAB 2: HUMAN FEEDBACK (Missing Bios, Duplicate People Merge, Media Filtering & Rating) */}
            {activeTab === 'feedback' && (
              <div className="space-y-9">
                {/* 1. People Requiring Biography (sorted descending by most linked/cited) */}
                <section
                  aria-label="People requiring biography"
                  className="space-y-3"
                >
                  <div className="flex flex-wrap items-baseline justify-between gap-2 pb-2 border-b border-[#E6E4DE]">
                    <div className="flex items-center gap-2">
                      <h2 className="text-sm font-semibold">
                        People Requiring Biography
                      </h2>
                      {biosLoading && (
                        <LoadingSpinner label="Loading missing biographies" />
                      )}
                    </div>
                    <span className="text-[11px] text-[#7A7872]">
                      Sorted by most linked & cited
                    </span>
                  </div>

                  {missingBios.length === 0 ? (
                    <p className="text-xs text-[#7A7872]">
                      All top people currently have biographies.
                    </p>
                  ) : (
                    <div>
                      <div className="divide-y divide-[#ECEAE4] border-y border-[#E6E4DE] bg-white">
                        {missingBios.map((p) => (
                          <div
                            key={p.id}
                            className="px-3.5 py-2.5 space-y-1.5 text-xs"
                          >
                            <div className="flex items-baseline justify-between gap-2">
                              <Link
                                href={`/person?id=${encodeURIComponent(p.id)}`}
                                prefetch={false}
                                className="font-medium text-[#181817] hover:underline"
                              >
                                {p.name}
                                {p.country_code ? ` (${p.country_code})` : ''}
                              </Link>
                              <span className="text-[11px] text-[#6B6965] tabular-nums">
                                {p.connection_count.toLocaleString()} links
                              </span>
                            </div>
                            <div className="flex gap-2">
                              <input
                                type="text"
                                value={bioDrafts[p.id] ?? p.description ?? ''}
                                onChange={(e) =>
                                  setBioDrafts((prev) => ({
                                    ...prev,
                                    [p.id]: e.target.value,
                                  }))
                                }
                                placeholder="Short factual biography…"
                                aria-label={`Biography for ${p.name}`}
                                className="flex-1 h-7 px-2 rounded border border-[#DDDAD2] bg-white text-xs focus:outline-none focus:border-[#181817]"
                              />
                              <button
                                type="button"
                                disabled={busyAction !== null}
                                onClick={() => handleSaveBio(p.id)}
                                className="h-7 px-3 rounded border border-[#181817] bg-[#181817] hover:bg-[#2E2D2A] disabled:opacity-40 text-white text-[11px] font-medium cursor-pointer shrink-0"
                              >
                                Save
                              </button>
                            </div>
                          </div>
                        ))}
                      </div>
                      <TablePagination
                        page={biosPage}
                        hasMore={biosHasMore}
                        loading={biosLoading}
                        label="Missing biographies pagination"
                        onPageChange={handleBiosPageChange}
                      />
                    </div>
                  )}
                </section>

                {/* 2. Embedding-Based Duplicate People Review & Merge */}
                <section
                  aria-label="Duplicate people review"
                  className="space-y-3"
                >
                  <div className="flex flex-wrap items-baseline justify-between gap-2 pb-2 border-b border-[#E6E4DE]">
                    <div className="flex items-center gap-2">
                      <h2 className="text-sm font-semibold">
                        Duplicate People Review ({dupTotal.toLocaleString()})
                      </h2>
                      {dupLoading && (
                        <LoadingSpinner label="Loading duplicate candidates" />
                      )}
                    </div>
                    <div className="flex items-center gap-3">
                      <span className="text-[11px] text-[#7A7872]">
                        Populated daily by K8s embedding batch job
                      </span>
                    </div>
                  </div>

                  {dupItems.length === 0 ? (
                    <p className="text-xs text-[#7A7872]">
                      No pending duplicate person matches to review.
                    </p>
                  ) : (
                    <div>
                      <div className="divide-y divide-[#ECEAE4] border-y border-[#E6E4DE] bg-white">
                        {dupItems.map((cand) => {
                          const pa = cand.person_a;
                          const pb = cand.person_b;
                          return (
                            <div
                              key={cand.id}
                              className="px-3.5 py-3 space-y-2.5 text-xs"
                            >
                              <div className="flex flex-wrap items-baseline justify-between gap-2">
                                <span className="text-[11px] font-semibold text-[#181817] tabular-nums">
                                  {Math.round(cand.similarity_score * 100)}%
                                  match
                                </span>
                                <span className="text-[11px] text-[#6B6965]">
                                  {cand.reasons.join(' · ')}
                                </span>
                              </div>

                              <div className="grid grid-cols-1 sm:grid-cols-2 gap-3">
                                <div className="border border-[#ECEAE4] bg-[#FAF9F6] px-3 py-2 space-y-1">
                                  <div className="flex items-baseline justify-between gap-2">
                                    <Link
                                      href={`/person?id=${encodeURIComponent(pa.id)}`}
                                      prefetch={false}
                                      className="font-medium text-[#181817] hover:underline truncate"
                                    >
                                      {pa.name}
                                      {pa.country_code
                                        ? ` (${pa.country_code})`
                                        : ''}
                                    </Link>
                                    <span className="text-[11px] text-[#7A7872] tabular-nums shrink-0">
                                      {(pa.connection_count ?? 0).toLocaleString()}{' '}
                                      links
                                    </span>
                                  </div>
                                  <p className="text-[11px] text-[#5E5C57] line-clamp-2">
                                    {pa.description || 'No biography.'}
                                  </p>
                                </div>

                                <div className="border border-[#ECEAE4] bg-[#FAF9F6] px-3 py-2 space-y-1">
                                  <div className="flex items-baseline justify-between gap-2">
                                    <Link
                                      href={`/person?id=${encodeURIComponent(pb.id)}`}
                                      prefetch={false}
                                      className="font-medium text-[#181817] hover:underline truncate"
                                    >
                                      {pb.name}
                                      {pb.country_code
                                        ? ` (${pb.country_code})`
                                        : ''}
                                    </Link>
                                    <span className="text-[11px] text-[#7A7872] tabular-nums shrink-0">
                                      {(pb.connection_count ?? 0).toLocaleString()}{' '}
                                      links
                                    </span>
                                  </div>
                                  <p className="text-[11px] text-[#5E5C57] line-clamp-2">
                                    {pb.description || 'No biography.'}
                                  </p>
                                </div>
                              </div>

                              <div className="flex flex-wrap items-center gap-2 pt-0.5">
                                <button
                                  type="button"
                                  disabled={busyAction !== null}
                                  onClick={() =>
                                    handleMergeDuplicate(cand, pa.id, pa.name)
                                  }
                                  className="h-6 px-2.5 rounded border border-[#181817] bg-[#181817] hover:bg-[#2E2D2A] disabled:opacity-40 text-white text-[11px] font-medium cursor-pointer"
                                >
                                  Merge into {pa.name}
                                </button>
                                <button
                                  type="button"
                                  disabled={busyAction !== null}
                                  onClick={() =>
                                    handleMergeDuplicate(cand, pb.id, pb.name)
                                  }
                                  className="h-6 px-2.5 rounded border border-[#D4D1C9] bg-white hover:bg-[#F3F2EE] disabled:opacity-40 text-[#181817] text-[11px] font-medium cursor-pointer"
                                >
                                  Merge into {pb.name}
                                </button>
                                <button
                                  type="button"
                                  disabled={busyAction !== null}
                                  onClick={() => handleDismissDuplicate(cand)}
                                  className="h-6 px-2.5 text-[11px] text-[#6B6965] hover:text-[#181817] hover:underline disabled:opacity-40 cursor-pointer"
                                >
                                  Not duplicates
                                </button>
                              </div>
                            </div>
                          );
                        })}
                      </div>
                      <TablePagination
                        page={dupPage}
                        totalPages={dupTotalPages}
                        total={dupTotal}
                        loading={dupLoading}
                        label="Duplicate people pagination"
                        onPageChange={handleDuplicatePageChange}
                      />
                    </div>
                  )}
                </section>

                {/* 3. Media Filtering & Simplified Rating */}
                <section
                  aria-label="Media filtering and rating"
                  className="space-y-3"
                >
                  <div className="flex flex-wrap items-baseline justify-between gap-2 pb-2 border-b border-[#E6E4DE]">
                    <div className="flex items-center gap-2">
                      <h2 className="text-sm font-semibold">
                        Media Filtering & Rating
                      </h2>
                      {mediaLoading && (
                        <LoadingSpinner label="Loading media outlets" />
                      )}
                    </div>
                    {overview && (
                      <span className="text-[11px] text-[#6B6965] tabular-nums">
                        {overview.media_distribution.rated_publications.toLocaleString()}{' '}
                        /{' '}
                        {overview.media_distribution.total_publications.toLocaleString()}{' '}
                        rated · Left {leftTotal.toLocaleString()} · Center{' '}
                        {centerTotal.toLocaleString()} · Right{' '}
                        {rightTotal.toLocaleString()}
                      </span>
                    )}
                  </div>

                  <p className="text-[11px] text-[#6B6965]">
                    Unrated sources are filtered out by default — their articles
                    are still ingested, weighted, and stored, but hidden from
                    the public UI until rated and shown.
                  </p>

                  {/* Filter bar + search + add domain toggle */}
                  <div className="flex flex-wrap items-center justify-between gap-2">
                    <div
                      role="group"
                      aria-label="Media visibility filter"
                      className="flex flex-wrap items-center gap-1.5"
                    >
                      {MEDIA_VISIBILITY_TABS.map((t) => {
                        const active = mediaVisibility === t.id;
                        const cnt = mediaCounts[t.id];
                        return (
                          <button
                            key={t.id}
                            type="button"
                            onClick={() =>
                              handleMediaFilterChange(1, t.id, mediaSearch)
                            }
                            className={`h-7 px-2.5 rounded border text-[11px] cursor-pointer ${
                              active
                                ? 'border-[#181817] bg-[#181817] text-white font-medium'
                                : 'border-[#D4D1C9] bg-white text-[#5E5C57] hover:text-[#181817]'
                            }`}
                          >
                            {t.label}
                            {cnt > 0 ? ` (${cnt.toLocaleString()})` : ''}
                          </button>
                        );
                      })}
                    </div>

                    <div className="flex items-center gap-2">
                      <form
                        onSubmit={handleMediaSearchSubmit}
                        className="flex items-center gap-1.5"
                      >
                        <input
                          type="text"
                          value={mediaSearch}
                          onChange={(e) => setMediaSearch(e.target.value)}
                          placeholder="Filter outlets…"
                          aria-label="Filter outlets"
                          className="h-7 px-2 rounded border border-[#DDDAD2] bg-white text-xs w-40 focus:outline-none focus:border-[#181817]"
                        />
                        <button
                          type="submit"
                          disabled={mediaLoading}
                          className="h-7 px-2.5 rounded border border-[#D4D1C9] bg-white hover:bg-[#F3F2EE] text-[11px] font-medium cursor-pointer"
                        >
                          Filter
                        </button>
                      </form>
                      <button
                        type="button"
                        onClick={() => setShowAddMedia((v) => !v)}
                        className="h-7 px-2.5 rounded border border-[#D4D1C9] bg-white hover:bg-[#F3F2EE] text-[11px] font-medium cursor-pointer"
                      >
                        {showAddMedia ? 'Close' : '+ Add domain'}
                      </button>
                    </div>
                  </div>

                  {showAddMedia && (
                    <form
                      onSubmit={handleAddMediaOutlet}
                      className="border-y border-[#E6E4DE] bg-white px-3.5 py-3 space-y-2.5"
                    >
                      <div className="grid grid-cols-1 sm:grid-cols-5 gap-2">
                        <input
                          type="text"
                          required
                          value={newMediaDomain}
                          onChange={(e) => setNewMediaDomain(e.target.value)}
                          placeholder="Domain (e.g. onet.pl)"
                          className="h-7 px-2 rounded border border-[#DDDAD2] text-xs focus:outline-none focus:border-[#181817]"
                        />
                        <input
                          type="text"
                          value={newMediaName}
                          onChange={(e) => setNewMediaName(e.target.value)}
                          placeholder="Name (optional)"
                          className="h-7 px-2 rounded border border-[#DDDAD2] text-xs focus:outline-none focus:border-[#181817]"
                        />
                        <input
                          type="text"
                          maxLength={2}
                          value={newMediaCountry}
                          onChange={(e) => setNewMediaCountry(e.target.value)}
                          placeholder="Country (PL)"
                          className="h-7 px-2 rounded border border-[#DDDAD2] text-xs focus:outline-none focus:border-[#181817]"
                        />
                        <select
                          aria-label="New outlet political leaning"
                          value={newMediaLeaning}
                          onChange={(e) => setNewMediaLeaning(e.target.value)}
                          className="h-7 px-2 rounded border border-[#DDDAD2] text-xs bg-white"
                        >
                          <option value="left">Left</option>
                          <option value="center_left">Center-Left</option>
                          <option value="center">Center</option>
                          <option value="center_right">Center-Right</option>
                          <option value="right">Right</option>
                          <option value="unknown">Unknown</option>
                        </select>
                        <select
                          aria-label="New outlet reliability"
                          value={newMediaTier}
                          onChange={(e) => setNewMediaTier(e.target.value)}
                          className="h-7 px-2 rounded border border-[#DDDAD2] text-xs bg-white"
                        >
                          <option value="high">High reliability</option>
                          <option value="medium">Medium reliability</option>
                          <option value="low">Low reliability</option>
                          <option value="unrated">Unrated (Hidden)</option>
                        </select>
                      </div>
                      <div className="flex items-center justify-between gap-2">
                        <label className="inline-flex items-center gap-1.5 text-xs text-[#5E5C57] cursor-pointer">
                          <input
                            type="checkbox"
                            checked={newMediaFilteredOut}
                            onChange={(e) =>
                              setNewMediaFilteredOut(e.target.checked)
                            }
                          />
                          Filter out from UI (store & process only)
                        </label>
                        <button
                          type="submit"
                          disabled={busyAction !== null}
                          className="h-7 px-3.5 rounded border border-[#181817] bg-[#181817] hover:bg-[#2E2D2A] disabled:opacity-40 text-white text-xs font-medium cursor-pointer"
                        >
                          Save outlet
                        </button>
                      </div>
                    </form>
                  )}

                  <div>
                    <div className="overflow-x-auto sm:overflow-visible border-y border-[#E6E4DE] bg-white">
                      <table className="w-full text-left text-xs">
                        <thead className="bg-[#FAF9F6] text-[11px] text-[#6B6965] border-b border-[#E6E4DE]">
                          <tr>
                            <th className="px-3 py-1.5 font-medium">Outlet</th>
                            <th className="px-3 py-1.5 font-medium text-right">
                              Articles
                            </th>
                            <th className="px-3 py-1.5 font-medium">Leaning</th>
                            <th className="px-3 py-1.5 font-medium">
                              Reliability
                            </th>
                            <th className="px-3 py-1.5 font-medium text-right">
                              <span className="inline-flex items-center justify-end gap-1.5">
                                <span>Visibility</span>
                                <InfoTooltipButton
                                  label="About Visibility column"
                                  text={VISIBILITY_COLUMN_INFO}
                                />
                              </span>
                            </th>
                          </tr>
                        </thead>
                        <tbody className="divide-y divide-[#ECEAE4]">
                          {outlets.length === 0 ? (
                            <tr>
                              <td
                                colSpan={5}
                                className="px-3.5 py-3 text-center text-xs text-[#7A7872]"
                              >
                                No matching outlets.
                              </td>
                            </tr>
                          ) : (
                            outlets.map((o) => {
                              const isVisible = resolveOutletVisible(o);
                              const visReason = resolveOutletVisibilityReason(o);
                              const rowBusy = mediaUpdatingDomain === o.domain;
                              return (
                                <tr
                                  key={o.domain}
                                  className={rowBusy ? 'opacity-60' : ''}
                                >
                                  <td className="px-3 py-1.5">
                                    <div className="font-medium text-[#181817]">
                                      {o.name}
                                    </div>
                                    <div className="text-[11px] text-[#7A7872]">
                                      {o.domain}
                                      {o.country_code
                                        ? ` · ${o.country_code}`
                                        : ''}
                                    </div>
                                  </td>
                                  <td className="px-3 py-1.5 text-right tabular-nums text-[#6B6965]">
                                    {(o.publication_count ?? 0).toLocaleString()}
                                  </td>
                                  <td className="px-3 py-1.5">
                                    <select
                                      aria-label={`Leaning for ${o.domain}`}
                                      disabled={rowBusy}
                                      value={o.political_leaning}
                                      onChange={(e) =>
                                        handleInlineMediaPatch(o.domain, {
                                          political_leaning: e.target.value,
                                        })
                                      }
                                      className="h-6 px-1.5 rounded border border-[#DDDAD2] bg-white text-[11px]"
                                    >
                                      <option value="left">Left</option>
                                      <option value="center_left">
                                        Center-Left
                                      </option>
                                      <option value="center">Center</option>
                                      <option value="center_right">
                                        Center-Right
                                      </option>
                                      <option value="right">Right</option>
                                      <option value="unknown">Unknown</option>
                                    </select>
                                  </td>
                                  <td className="px-3 py-1.5">
                                    <select
                                      aria-label={`Reliability for ${o.domain}`}
                                      disabled={rowBusy}
                                      value={o.reliability_tier}
                                      onChange={(e) =>
                                        handleInlineMediaPatch(o.domain, {
                                          reliability_tier: e.target.value,
                                        })
                                      }
                                      className="h-6 px-1.5 rounded border border-[#DDDAD2] bg-white text-[11px]"
                                    >
                                      <option value="high">High</option>
                                      <option value="medium">Medium</option>
                                      <option value="low">Low</option>
                                      <option value="unrated">Unrated</option>
                                    </select>
                                  </td>
                                  <td className="px-3 py-1.5 text-right">
                                    <div className="inline-flex items-center justify-end gap-1.5">
                                      <button
                                        type="button"
                                        aria-label={`Toggle visibility for ${o.domain}`}
                                        disabled={rowBusy}
                                        onClick={() =>
                                          handleInlineMediaPatch(o.domain, {
                                            is_visible: !isVisible,
                                          })
                                        }
                                        className={`h-6 px-2.5 rounded border text-[11px] font-medium cursor-pointer disabled:opacity-40 ${
                                          isVisible
                                            ? 'border-[#3F5F4A] bg-white text-[#3F5F4A] hover:bg-[#F3F2EE]'
                                            : 'border-[#D4D1C9] bg-[#FAF9F6] text-[#6B6965] hover:text-[#181817]'
                                        }`}
                                      >
                                        {isVisible ? 'Visible' : 'Filtered out'}
                                      </button>
                                      <InfoTooltipButton
                                        label={`Visibility info for ${o.domain}`}
                                        text={visReason}
                                      />
                                    </div>
                                  </td>
                                </tr>
                              );
                            })
                          )}
                        </tbody>
                      </table>
                    </div>
                    <TablePagination
                      page={mediaPage}
                      totalPages={mediaTotalPages}
                      total={mediaTotal}
                      loading={mediaLoading}
                      label="Media outlets pagination"
                      onPageChange={(p) => handleMediaFilterChange(p)}
                    />
                  </div>
                </section>
              </div>
            )}

            {/* TAB 3: PIPELINES & EVALUATIONS (Expandable tiles + on-demand last 5 runs + Kibana log links) */}
            {activeTab === 'pipelines' && (
              <section
                aria-label="Pipelines and evaluations"
                className="space-y-4"
              >
                <div className="flex flex-wrap items-baseline justify-between gap-2 pb-2 border-b border-[#E6E4DE]">
                  <div className="flex items-center gap-2">
                    <h2 className="text-sm font-semibold">
                      Pipelines & Evaluations
                    </h2>
                  </div>
                  <span className="text-[11px] text-[#7A7872]">
                    Scheduled Kubernetes CronJobs · click a tile to load its
                    last 5 runs on demand
                  </span>
                </div>

                {pipelineCatalog.length === 0 ? (
                  <p className="text-xs text-[#7A7872]">
                    No pipelines configured yet.
                  </p>
                ) : (
                  <div className="divide-y divide-[#ECEAE4] border-y border-[#E6E4DE] bg-white">
                    {pipelineCatalog.map((item) => {
                      const latest = item.latest_run;
                      const isExpanded = Boolean(
                        expandedPipelines[item.pipeline_name]
                      );
                      const isLoadingRuns = Boolean(
                        loadingRunsFor[item.pipeline_name]
                      );
                      const runs = runsByPipeline[item.pipeline_name] || [];
                      const latestDur = formatDurationSeconds(
                        latest?.duration_ms
                      );

                      return (
                        <div key={item.pipeline_name}>
                          <div className="flex items-stretch">
                            {/* Clickable main tile area to unwrap/wrap last 5 runs */}
                            <button
                              type="button"
                              aria-expanded={isExpanded}
                              onClick={() =>
                                handleTogglePipelineRuns(item.pipeline_name)
                              }
                              className="flex-1 text-left px-3.5 py-3 hover:bg-[#FAF9F6] transition-colors cursor-pointer min-w-0"
                            >
                              <div className="flex flex-wrap items-baseline justify-between gap-2 text-xs">
                                <div className="flex items-baseline gap-2.5 min-w-0">
                                  <span className="w-14 shrink-0">
                                    <StatusLabel
                                      status={latest?.status || 'none'}
                                    />
                                  </span>
                                  <span className="font-medium text-[#181817]">
                                    {item.label}
                                  </span>
                                </div>
                                <span className="text-[11px] text-[#7A7872] tabular-nums shrink-0">
                                  {latest
                                    ? `${formatTimestamp(latest.started_at)}${latestDur ? ` · ${latestDur}` : ''}`
                                    : 'Never run'}
                                  {item.total_runs > 0
                                    ? ` · ${item.total_runs} runs`
                                    : ''}
                                </span>
                              </div>
                              <p className="text-[11px] text-[#6B6965] pl-[66px] mt-0.5">
                                {item.description}
                                {item.schedule ? ` · ${item.schedule}` : ''}
                              </p>
                              {latest?.status === 'failed' &&
                                latest.error_message && (
                                  <p className="text-[11px] text-[#9B2C2C] pl-[66px] mt-1 truncate">
                                    {latest.error_message}
                                  </p>
                                )}
                            </button>

                            {/* Right-edge action rail: Kibana logs link (if failed) + flat chevron */}
                            <div className="flex items-center gap-2 pr-3 pl-2 border-l border-[#F0EFEA] shrink-0">
                              {latest?.status === 'failed' &&
                                safeExternalUrl(latest.kibana_logs_url) && (
                                  <a
                                    href={
                                      safeExternalUrl(latest.kibana_logs_url) ||
                                      undefined
                                    }
                                    target="_blank"
                                    rel="noopener noreferrer"
                                    className="text-[11px] font-medium text-[#9B2C2C] hover:underline whitespace-nowrap"
                                  >
                                    View logs in Kibana
                                  </a>
                                )}
                              <button
                                type="button"
                                aria-label={
                                  isExpanded
                                    ? `Hide history for ${item.label}`
                                    : `Show last 5 runs for ${item.label}`
                                }
                                onClick={() =>
                                  handleTogglePipelineRuns(item.pipeline_name)
                                }
                                className="h-6 w-6 flex items-center justify-center text-xs text-[#6B6965] hover:text-[#181817] cursor-pointer"
                              >
                                {isExpanded ? '▾' : '▸'}
                              </button>
                            </div>
                          </div>

                          {/* Unwrapped dynamic last-5-runs panel */}
                          {isExpanded && (
                            <div className="border-t border-[#ECEAE4] bg-[#FAF9F6] px-4 py-2.5 space-y-2">
                              <div className="flex items-center justify-between text-[11px] text-[#6B6965]">
                                <span className="font-medium">
                                  Last {PIPELINE_RUN_HISTORY_LIMIT} runs
                                </span>
                                {isLoadingRuns && (
                                  <LoadingSpinner label="Loading runs" />
                                )}
                              </div>

                              {!isLoadingRuns && runs.length === 0 ? (
                                <p className="text-[11px] text-[#7A7872]">
                                  No executions recorded for this pipeline yet.
                                </p>
                              ) : (
                                <div className="divide-y divide-[#ECEAE4] border border-[#E6E4DE] bg-white">
                                  {runs.map((run) => {
                                    const dur = formatDurationSeconds(
                                      run.duration_ms
                                    );
                                    const showTb = Boolean(
                                      expandedTracebacks[run.id]
                                    );
                                    return (
                                      <div
                                        key={run.id}
                                        className="px-3 py-2 space-y-1 text-xs"
                                      >
                                        <div className="flex flex-wrap items-baseline justify-between gap-2">
                                          <div className="flex items-baseline gap-2.5">
                                            <span className="w-14 shrink-0">
                                              <StatusLabel
                                                status={run.status}
                                              />
                                            </span>
                                            <span className="text-[11px] text-[#5E5C57] tabular-nums">
                                              {formatTimestamp(run.started_at)}
                                              {dur ? ` · ${dur}` : ''}
                                            </span>
                                          </div>
                                          <div className="flex items-center gap-3 text-[11px]">
                                            {run.error_traceback && (
                                              <button
                                                type="button"
                                                onClick={() =>
                                                  setExpandedTracebacks(
                                                    (prev) => ({
                                                      ...prev,
                                                      [run.id]: !showTb,
                                                    })
                                                  )
                                                }
                                                className="text-[#6B6965] hover:text-[#181817] hover:underline cursor-pointer"
                                              >
                                                {showTb
                                                  ? 'Hide trace'
                                                  : 'Error trace'}
                                              </button>
                                            )}
                                            {safeExternalUrl(
                                              run.kibana_dashboard_url
                                            ) && (
                                              <a
                                                href={
                                                  safeExternalUrl(
                                                    run.kibana_dashboard_url
                                                  ) || undefined
                                                }
                                                target="_blank"
                                                rel="noopener noreferrer"
                                                className="text-[#6B6965] hover:text-[#181817] hover:underline"
                                              >
                                                Run dashboard
                                              </a>
                                            )}
                                            {safeExternalUrl(
                                              run.kibana_logs_url
                                            ) && (
                                              <a
                                                href={
                                                  safeExternalUrl(
                                                    run.kibana_logs_url
                                                  ) || undefined
                                                }
                                                target="_blank"
                                                rel="noopener noreferrer"
                                                className={`hover:underline font-medium ${
                                                  run.status === 'failed'
                                                    ? 'text-[#9B2C2C]'
                                                    : 'text-[#6B6965] hover:text-[#181817]'
                                                }`}
                                              >
                                                View logs in Kibana
                                              </a>
                                            )}
                                          </div>
                                        </div>

                                        {run.error_message && (
                                          <p className="text-[11px] text-[#9B2C2C] pl-[66px]">
                                            {run.error_message}
                                          </p>
                                        )}

                                        {showTb && run.error_traceback && (
                                          <pre className="ml-[66px] p-2 bg-[#FAF9F6] border border-[#E6E4DE] text-[10px] text-[#3F3E3B] overflow-x-auto whitespace-pre-wrap">
                                            {run.error_traceback}
                                          </pre>
                                        )}
                                      </div>
                                    );
                                  })}
                                </div>
                              )}
                            </div>
                          )}
                        </div>
                      );
                    })}
                  </div>
                )}
              </section>
            )}
          </>
        )}
      </main>
    </div>
  );
}
