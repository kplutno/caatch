'use client';

import { useState, useEffect, useCallback } from 'react';
import Link from 'next/link';
import { LoadingSpinner } from '../components/LoadingSpinner';
import {
  AuthUser,
  apiFetch,
  fetchCurrentUser,
  isAdminOrModerator,
} from '../lib/auth';

type AdminTab = 'health' | 'feedback' | 'pipelines';

const CHECKS_PAGE_SIZE = 8;
const FEEDBACK_PAGE_SIZE = 8;
const HITL_PAGE_SIZE = 8;
const MEDIA_PAGE_SIZE = 15;
const RUNS_PAGE_SIZE = 10;

interface PaginationMeta {
  total: number;
  page: number;
  page_size: number;
  total_pages: number;
}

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
}

interface PaginatedPipelineRunsResponse extends PaginationMeta {
  items: PipelineRunItem[];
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
    avg_reliability: number;
    by_leaning: Record<string, number>;
  };
  latest_quality: PipelineRunItem | null;
  recent_runs: PipelineRunItem[];
}

interface MediaOutletItem {
  domain: string;
  name: string;
  country_code: string | null;
  political_leaning: string;
  leaning_score: number;
  reliability_tier: string;
  reliability_score: number;
  human_verified: boolean;
  notes: string | null;
}

interface PaginatedMediaOutletsResponse extends PaginationMeta {
  items: MediaOutletItem[];
}

interface HitlResponse {
  queues: {
    unclassified_media: {
      publisher: string;
      suggested_domain: string;
      publication_count: number;
    }[];
    missing_top_bios: {
      id: string;
      name: string;
      country_code: string | null;
      description: string | null;
      connection_count: number;
    }[];
    ner_junk_candidates: {
      id: string;
      name: string;
      connection_count: number;
      reason: string;
    }[];
    golden_link_gaps: string[];
  };
  pagination?: {
    unclassified_media: PaginationMeta;
    missing_top_bios: PaginationMeta;
    ner_junk_candidates: PaginationMeta;
  };
}

interface EditorialFeedbackItem {
  id: string;
  category: string;
  target_name: string | null;
  target_entity_id: string | null;
  message: string;
  status: 'open' | 'resolved';
  author_email: string;
  author_role: string;
  created_at: string;
  resolved_at: string | null;
  resolved_by_email: string | null;
}

interface PaginatedFeedbackResponse extends PaginationMeta {
  items: EditorialFeedbackItem[];
}

const ADMIN_TABS: { id: AdminTab; label: string }[] = [
  { id: 'health', label: 'Data Health' },
  { id: 'feedback', label: 'Human Feedback' },
  { id: 'pipelines', label: 'Pipelines & Evaluations' },
];

const FEEDBACK_CATEGORIES: { value: string; label: string }[] = [
  { value: 'data_quality', label: 'Data quality' },
  { value: 'entity_accuracy', label: 'Entity accuracy' },
  { value: 'event_grouping', label: 'Event grouping' },
  { value: 'media_rating', label: 'Media rating' },
  { value: 'other', label: 'Other' },
];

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

const FRIENDLY_PIPELINE_LABELS: Record<string, string> = {
  quality_check: 'Data quality check',
  media_enrichment: 'Media outlet ratings update',
  deduplicate: 'Duplicate cleanup',
  refresh_weights: 'Relevance & freshness refresh',
  enrich_descriptions: 'Biography enrichment',
  promote_publications: 'Article indexing',
  compute_similarities: 'Related people calculation',
  cluster_events: 'Event grouping',
};

const LEANING_SCORE_DEFAULT: Record<string, number> = {
  left: -0.75,
  center_left: -0.35,
  center: 0.0,
  center_right: 0.35,
  right: 0.75,
  unknown: 0.0,
};

function StatusLabel({ status }: { status: string }) {
  if (status === 'pass' || status === 'succeeded' || status === 'resolved') {
    return (
      <span className="text-[11px] font-medium text-[#3F5F4A]">
        {status === 'resolved' ? 'Resolved' : 'Healthy'}
      </span>
    );
  }
  if (status === 'warn' || status === 'running' || status === 'open') {
    return (
      <span className="text-[11px] font-medium text-[#7C5A1E]">
        {status === 'running'
          ? 'Running'
          : status === 'open'
            ? 'Open'
            : 'Attention'}
      </span>
    );
  }
  return <span className="text-[11px] font-medium text-[#9B2C2C]">Issue</span>;
}

function TablePagination({
  page,
  totalPages,
  total,
  loading,
  label,
  onPageChange,
}: {
  page: number;
  totalPages: number;
  total?: number;
  loading?: boolean;
  label: string;
  onPageChange: (nextPage: number) => void;
}) {
  if (totalPages <= 1) return null;
  return (
    <nav
      aria-label={label}
      className="px-3.5 py-2 border-b border-[#E6E4DE] bg-[#FAF9F6] flex items-center justify-between gap-3 text-[11px] text-[#6B6965]"
    >
      <span className="tabular-nums">
        Page {page} of {totalPages}
        {typeof total === 'number' ? ` (${total.toLocaleString()} total)` : ''}
      </span>
      <div className="flex items-center gap-2">
        <button
          type="button"
          disabled={page <= 1 || Boolean(loading)}
          onClick={() => onPageChange(page - 1)}
          className="h-6 px-2.5 rounded border border-[#D4D1C9] bg-white hover:bg-[#F3F2EE] disabled:opacity-40 text-[11px] font-medium text-[#181817] cursor-pointer disabled:cursor-default"
        >
          Previous
        </button>
        <button
          type="button"
          disabled={page >= totalPages || Boolean(loading)}
          onClick={() => onPageChange(page + 1)}
          className="h-6 px-2.5 rounded border border-[#D4D1C9] bg-white hover:bg-[#F3F2EE] disabled:opacity-40 text-[11px] font-medium text-[#181817] cursor-pointer disabled:cursor-default"
        >
          Next
        </button>
      </div>
    </nav>
  );
}

function formatDurationSeconds(ms: number | null): string | null {
  if (ms === null || !Number.isFinite(ms)) return null;
  const sec = ms / 1000;
  return sec >= 10 ? `${sec.toFixed(1)}s` : `${sec.toFixed(2)}s`;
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
  const [activeTab, setActiveTab] = useState<AdminTab>(readInitialTab);

  const [overview, setOverview] = useState<AdminOverview | null>(null);
  const [checksPage, setChecksPage] = useState(1);

  // Media outlets paginated state
  const [outlets, setOutlets] = useState<MediaOutletItem[]>([]);
  const [mediaPage, setMediaPage] = useState(1);
  const [mediaTotal, setMediaTotal] = useState(0);
  const [mediaTotalPages, setMediaTotalPages] = useState(1);
  const [mediaLoading, setMediaLoading] = useState(false);

  // HITL review queues paginated state
  const [hitl, setHitl] = useState<HitlResponse | null>(null);
  const [missingBiosPage, setMissingBiosPage] = useState(1);
  const [junkPage, setJunkPage] = useState(1);
  const [unclassifiedPage, setUnclassifiedPage] = useState(1);
  const [hitlLoading, setHitlLoading] = useState(false);

  // Editorial feedback paginated state
  const [feedbackItems, setFeedbackItems] = useState<EditorialFeedbackItem[]>(
    []
  );
  const [fbPage, setFbPage] = useState(1);
  const [fbTotal, setFbTotal] = useState(0);
  const [fbTotalPages, setFbTotalPages] = useState(1);
  const [fbLoading, setFbLoading] = useState(false);

  // Pipeline runs paginated state
  const [pipelineRuns, setPipelineRuns] = useState<PipelineRunItem[]>([]);
  const [runsPage, setRunsPage] = useState(1);
  const [runsTotal, setRunsTotal] = useState(0);
  const [runsTotalPages, setRunsTotalPages] = useState(1);
  const [runsLoading, setRunsLoading] = useState(false);

  const [isLoading, setIsLoading] = useState(true);
  const [isRefreshing, setIsRefreshing] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [notice, setNotice] = useState<string | null>(null);
  const [busyAction, setBusyAction] = useState<string | null>(null);

  // Editorial feedback form
  const [fbCategory, setFbCategory] = useState('data_quality');
  const [fbTargetName, setFbTargetName] = useState('');
  const [fbMessage, setFbMessage] = useState('');

  // Media outlet form & search
  const [mediaDomain, setMediaDomain] = useState('');
  const [mediaName, setMediaName] = useState('');
  const [mediaCountry, setMediaCountry] = useState('');
  const [mediaLeaning, setMediaLeaning] = useState('center');
  const [mediaTier, setMediaTier] = useState('high');
  const [mediaReliability, setMediaReliability] = useState('0.85');
  const [mediaNotes, setMediaNotes] = useState('');
  const [mediaSearch, setMediaSearch] = useState('');

  const [bioDrafts, setBioDrafts] = useState<Record<string, string>>({});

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
  };

  const fetchMediaOutletsPage = useCallback(
    async (targetPage: number, searchTerm: string) => {
      const params = new URLSearchParams({
        page: String(targetPage),
        page_size: String(MEDIA_PAGE_SIZE),
      });
      if (searchTerm.trim()) params.set('search', searchTerm.trim());
      const res = await apiFetch(`/api/admin/media-outlets?${params.toString()}`);
      if (!res.ok) throw new Error('Unable to load media outlets.');
      return (await res.json()) as PaginatedMediaOutletsResponse;
    },
    []
  );

  const fetchHitlPage = useCallback(
    async (biosP: number, junkP: number, unclassP: number) => {
      const params = new URLSearchParams({
        limit: String(HITL_PAGE_SIZE),
        missing_bios_page: String(biosP),
        junk_page: String(junkP),
        unclassified_page: String(unclassP),
      });
      const res = await apiFetch(`/api/admin/hitl-queue?${params.toString()}`);
      if (!res.ok) throw new Error('Unable to load human review queues.');
      return (await res.json()) as HitlResponse;
    },
    []
  );

  const fetchFeedbackPage = useCallback(async (targetPage: number) => {
    const params = new URLSearchParams({
      page: String(targetPage),
      page_size: String(FEEDBACK_PAGE_SIZE),
    });
    const res = await apiFetch(`/api/admin/feedback?${params.toString()}`);
    if (!res.ok) {
      return {
        items: [],
        total: 0,
        page: 1,
        page_size: FEEDBACK_PAGE_SIZE,
        total_pages: 1,
      } as PaginatedFeedbackResponse;
    }
    return (await res.json()) as PaginatedFeedbackResponse;
  }, []);

  const fetchPipelineRunsPage = useCallback(async (targetPage: number) => {
    const params = new URLSearchParams({
      page: String(targetPage),
      page_size: String(RUNS_PAGE_SIZE),
    });
    const res = await apiFetch(
      `/api/system/pipeline-runs?${params.toString()}`
    );
    if (!res.ok) return null;
    return (await res.json()) as PaginatedPipelineRunsResponse;
  }, []);

  const applyMediaPayload = (data: PaginatedMediaOutletsResponse) => {
    const items = Array.isArray(data.items) ? data.items : [];
    const total = Number(data.total ?? items.length);
    setOutlets(items);
    setMediaTotal(total);
    setMediaPage(Number(data.page || 1));
    setMediaTotalPages(
      Math.max(1, Number(data.total_pages || Math.ceil(total / MEDIA_PAGE_SIZE)))
    );
  };

  const applyFeedbackPayload = (data: PaginatedFeedbackResponse) => {
    const items = Array.isArray(data.items) ? data.items : [];
    const total = Number(data.total ?? items.length);
    setFeedbackItems(items);
    setFbTotal(total);
    setFbPage(Number(data.page || 1));
    setFbTotalPages(
      Math.max(
        1,
        Number(data.total_pages || Math.ceil(total / FEEDBACK_PAGE_SIZE))
      )
    );
  };

  const applyRunsPayload = (
    data: PaginatedPipelineRunsResponse | null,
    fallbackRuns: PipelineRunItem[]
  ) => {
    if (data && Array.isArray(data.items)) {
      const total = Number(data.total ?? data.items.length);
      setPipelineRuns(data.items);
      setRunsTotal(total);
      setRunsPage(Number(data.page || 1));
      setRunsTotalPages(
        Math.max(1, Number(data.total_pages || Math.ceil(total / RUNS_PAGE_SIZE)))
      );
      return;
    }
    setPipelineRuns(fallbackRuns);
    setRunsTotal(fallbackRuns.length);
    setRunsPage(1);
    setRunsTotalPages(1);
  };

  const fetchDashboardData = useCallback(
    async (opts?: {
      mediaP?: number;
      mediaQ?: string;
      biosP?: number;
      junkP?: number;
      unclassP?: number;
      feedbackP?: number;
      runsP?: number;
    }) => {
      const mP = opts?.mediaP ?? 1;
      const mQ = opts?.mediaQ ?? '';
      const bP = opts?.biosP ?? 1;
      const jP = opts?.junkP ?? 1;
      const uP = opts?.unclassP ?? 1;
      const fP = opts?.feedbackP ?? 1;
      const rP = opts?.runsP ?? 1;

      const [ovRes, mediaData, hitlData, fbData, runsData] = await Promise.all([
        apiFetch('/api/admin/overview'),
        fetchMediaOutletsPage(mP, mQ),
        fetchHitlPage(bP, jP, uP),
        fetchFeedbackPage(fP),
        fetchPipelineRunsPage(rP),
      ]);
      if (!ovRes.ok) {
        throw new Error('Unable to load data quality & review dashboard.');
      }
      const ovData = (await ovRes.json()) as AdminOverview;
      return {
        overview: ovData,
        media: mediaData,
        hitl: hitlData,
        feedback: fbData,
        runs: runsData,
      };
    },
    [
      fetchMediaOutletsPage,
      fetchHitlPage,
      fetchFeedbackPage,
      fetchPipelineRunsPage,
    ]
  );

  const refreshData = useCallback(async () => {
    setIsRefreshing(true);
    try {
      const data = await fetchDashboardData({
        mediaP: mediaPage,
        mediaQ: mediaSearch,
        biosP: missingBiosPage,
        junkP: junkPage,
        unclassP: unclassifiedPage,
        feedbackP: fbPage,
        runsP: runsPage,
      });
      setOverview(data.overview);
      applyMediaPayload(data.media);
      setHitl(data.hitl);
      applyFeedbackPayload(data.feedback);
      applyRunsPayload(data.runs, data.overview.recent_runs || []);
      setError(null);
    } catch {
      setError('Unable to load data quality information right now.');
    } finally {
      setIsLoading(false);
      setIsRefreshing(false);
    }
  }, [
    fetchDashboardData,
    mediaPage,
    mediaSearch,
    missingBiosPage,
    junkPage,
    unclassifiedPage,
    fbPage,
    runsPage,
  ]);

  useEffect(() => {
    let cancelled = false;
    fetchCurrentUser().then(async (u) => {
      if (cancelled) return;
      setCurrentUser(u);
      setAuthChecked(true);
      if (!isAdminOrModerator(u)) {
        setIsLoading(false);
        return;
      }
      try {
        const data = await fetchDashboardData();
        if (cancelled) return;
        setOverview(data.overview);
        applyMediaPayload(data.media);
        setHitl(data.hitl);
        applyFeedbackPayload(data.feedback);
        applyRunsPayload(data.runs, data.overview.recent_runs || []);
        setError(null);
      } catch {
        if (!cancelled) {
          setError('Unable to load data quality information right now.');
        }
      } finally {
        if (!cancelled) setIsLoading(false);
      }
    });
    return () => {
      cancelled = true;
    };
  }, [fetchDashboardData]);

  const handleFeedbackPageChange = async (nextPage: number) => {
    if (nextPage < 1 || nextPage > fbTotalPages || fbLoading) return;
    setFbLoading(true);
    try {
      const data = await fetchFeedbackPage(nextPage);
      applyFeedbackPayload(data);
    } finally {
      setFbLoading(false);
    }
  };

  const handleHitlPageChange = async (
    which: 'bios' | 'junk' | 'unclassified',
    nextPage: number
  ) => {
    if (nextPage < 1 || hitlLoading) return;
    const nextBios = which === 'bios' ? nextPage : missingBiosPage;
    const nextJunk = which === 'junk' ? nextPage : junkPage;
    const nextUnclass = which === 'unclassified' ? nextPage : unclassifiedPage;
    setHitlLoading(true);
    try {
      const data = await fetchHitlPage(nextBios, nextJunk, nextUnclass);
      setHitl(data);
      setMissingBiosPage(nextBios);
      setJunkPage(nextJunk);
      setUnclassifiedPage(nextUnclass);
    } finally {
      setHitlLoading(false);
    }
  };

  const handleMediaPageChange = async (
    nextPage: number,
    searchTerm: string = mediaSearch
  ) => {
    if (nextPage < 1 || mediaLoading) return;
    setMediaLoading(true);
    try {
      const data = await fetchMediaOutletsPage(nextPage, searchTerm);
      applyMediaPayload(data);
    } finally {
      setMediaLoading(false);
    }
  };

  const handleMediaSearchSubmit = async (e: React.FormEvent) => {
    e.preventDefault();
    await handleMediaPageChange(1, mediaSearch);
  };

  const handleRunsPageChange = async (nextPage: number) => {
    if (nextPage < 1 || nextPage > runsTotalPages || runsLoading) return;
    setRunsLoading(true);
    try {
      const data = await fetchPipelineRunsPage(nextPage);
      applyRunsPayload(data, overview?.recent_runs || []);
    } finally {
      setRunsLoading(false);
    }
  };

  const runAction = async (
    label: string,
    path: string,
    method: 'POST' | 'PUT' | 'PATCH' | 'DELETE' = 'POST',
    body?: unknown
  ) => {
    setBusyAction(label);
    setNotice(null);
    setError(null);
    try {
      const res = await apiFetch(path, {
        method,
        body: body ? JSON.stringify(body) : undefined,
      });
      if (!res.ok) {
        const errBody = await res.json().catch(() => ({}));
        throw new Error(errBody.detail || `${label} could not be completed.`);
      }
      setNotice(`${label} completed.`);
      await refreshData();
    } catch (err: unknown) {
      setError(err instanceof Error ? err.message : `${label} failed.`);
    } finally {
      setBusyAction(null);
    }
  };

  const handleSubmitFeedback = async (e: React.FormEvent) => {
    e.preventDefault();
    if (fbMessage.trim().length < 3) return;
    await runAction('Feedback submitted', '/api/admin/feedback', 'POST', {
      category: fbCategory,
      target_name: fbTargetName.trim() || null,
      message: fbMessage.trim(),
    });
    setFbTargetName('');
    setFbMessage('');
  };

  const handleToggleFeedbackStatus = async (item: EditorialFeedbackItem) => {
    const nextStatus = item.status === 'open' ? 'resolved' : 'open';
    await runAction(
      nextStatus === 'resolved' ? 'Feedback resolved' : 'Feedback reopened',
      `/api/admin/feedback/${item.id}`,
      'PATCH',
      { status: nextStatus }
    );
  };

  const handleSaveMediaOutlet = async (e: React.FormEvent) => {
    e.preventDefault();
    if (!mediaDomain.trim()) return;
    await runAction('Media outlet saved', '/api/admin/media-outlets', 'PUT', {
      domain: mediaDomain.trim(),
      name: mediaName.trim() || mediaDomain.trim(),
      country_code: mediaCountry.trim().toUpperCase() || null,
      political_leaning: mediaLeaning,
      leaning_score: LEANING_SCORE_DEFAULT[mediaLeaning] ?? 0.0,
      reliability_tier: mediaTier,
      reliability_score: Math.min(
        1,
        Math.max(0, Number.parseFloat(mediaReliability) || 0.5)
      ),
      notes: mediaNotes.trim() || null,
    });
    setMediaDomain('');
    setMediaName('');
    setMediaCountry('');
    setMediaNotes('');
  };

  const handleSaveBio = async (entityId: string) => {
    const desc = (bioDrafts[entityId] || '').trim();
    if (!desc) return;
    await runAction('Biography saved', `/api/admin/entities/${entityId}`, 'PATCH', {
      description: desc,
    });
  };

  const handlePurgeEntity = async (entityId: string, name: string) => {
    await runAction(
      `Removed "${name}"`,
      `/api/admin/entities/${entityId}`,
      'DELETE'
    );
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

  const biosMeta = hitl?.pagination?.missing_top_bios;
  const junkMeta = hitl?.pagination?.ner_junk_candidates;
  const unclassMeta = hitl?.pagination?.unclassified_media;

  const isAdmin = currentUser?.role === 'admin';
  const canAccessAdmin = isAdminOrModerator(currentUser);

  return (
    <div className="min-h-screen bg-[#FAF9F6] text-[#181817] flex flex-col">
      <header className="sticky top-0 z-20 border-b border-[#E6E4DE] bg-[#FAF9F6]/95 backdrop-blur-sm">
        <div className="w-full max-w-3xl h-11 mx-auto px-4 sm:px-6 flex items-center justify-between gap-4">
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
            className="w-full max-w-3xl mx-auto px-4 sm:px-6 border-t border-[#ECEAE4] flex items-center gap-6 overflow-x-auto"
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

      <main className="flex-1 w-full max-w-3xl mx-auto px-4 sm:px-6 py-7 space-y-8">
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

            {/* TAB 2: HUMAN FEEDBACK (Admins & Moderators) */}
            {activeTab === 'feedback' && (
              <div className="space-y-9">
                {/* Editorial Feedback Notes */}
                <section aria-label="Human feedback" className="space-y-4">
                  <div className="flex flex-wrap items-baseline justify-between gap-2 pb-2 border-b border-[#E6E4DE]">
                    <h2 className="text-sm font-semibold">Human Feedback</h2>
                    <span className="text-[11px] text-[#7A7872]">
                      Submit data corrections, grouping feedback, or source notes
                    </span>
                  </div>

                  <form
                    onSubmit={handleSubmitFeedback}
                    className="border-y border-[#E6E4DE] bg-white px-3.5 py-3 space-y-2.5"
                  >
                    <div className="grid grid-cols-1 sm:grid-cols-2 gap-2">
                      <select
                        aria-label="Feedback category"
                        value={fbCategory}
                        onChange={(e) => setFbCategory(e.target.value)}
                        className="h-7 px-2 rounded border border-[#DDDAD2] text-xs bg-white"
                      >
                        {FEEDBACK_CATEGORIES.map((c) => (
                          <option key={c.value} value={c.value}>
                            {c.label}
                          </option>
                        ))}
                      </select>
                      <input
                        type="text"
                        value={fbTargetName}
                        onChange={(e) => setFbTargetName(e.target.value)}
                        placeholder="Person, event, or outlet (optional)"
                        aria-label="Feedback target"
                        className="h-7 px-2 rounded border border-[#DDDAD2] text-xs focus:outline-none focus:border-[#181817]"
                      />
                    </div>
                    <textarea
                      required
                      minLength={3}
                      rows={2}
                      value={fbMessage}
                      onChange={(e) => setFbMessage(e.target.value)}
                      placeholder="Describe the issue or suggested improvement…"
                      aria-label="Feedback message"
                      className="w-full px-2.5 py-1.5 rounded border border-[#DDDAD2] text-xs focus:outline-none focus:border-[#181817]"
                    />
                    <div className="flex justify-end">
                      <button
                        type="submit"
                        disabled={busyAction !== null}
                        className="h-7 px-3.5 rounded border border-[#181817] bg-[#181817] hover:bg-[#2E2D2A] disabled:opacity-40 text-white text-xs font-medium cursor-pointer"
                      >
                        Submit feedback
                      </button>
                    </div>
                  </form>

                  <div className="space-y-2">
                    <div className="flex items-center gap-2">
                      <h3 className="text-xs font-medium text-[#6B6965]">
                        Recent feedback ({fbTotal})
                      </h3>
                      {fbLoading && <LoadingSpinner label="Loading feedback" />}
                    </div>
                    {feedbackItems.length === 0 ? (
                      <p className="text-xs text-[#7A7872]">
                        No feedback entries yet.
                      </p>
                    ) : (
                      <div>
                        <div className="divide-y divide-[#ECEAE4] border-y border-[#E6E4DE] bg-white">
                          {feedbackItems.map((item) => (
                            <div
                              key={item.id}
                              className="px-3.5 py-2.5 space-y-1 text-xs"
                            >
                              <div className="flex items-baseline justify-between gap-3">
                                <div className="flex flex-wrap items-baseline gap-2 min-w-0">
                                  <StatusLabel status={item.status} />
                                  <span className="font-medium text-[#181817]">
                                    {item.target_name ||
                                      item.category.replace('_', ' ')}
                                  </span>
                                  <span className="text-[11px] text-[#7A7872]">
                                    {item.author_email} ({item.author_role})
                                  </span>
                                </div>
                                <button
                                  type="button"
                                  disabled={busyAction !== null}
                                  onClick={() =>
                                    handleToggleFeedbackStatus(item)
                                  }
                                  className="text-[11px] font-medium text-[#181817] hover:underline disabled:opacity-40 cursor-pointer shrink-0"
                                >
                                  {item.status === 'open'
                                    ? 'Resolve'
                                    : 'Reopen'}
                                </button>
                              </div>
                              <p className="text-xs text-[#3F3E3B] leading-relaxed">
                                {item.message}
                              </p>
                            </div>
                          ))}
                        </div>
                        <TablePagination
                          page={fbPage}
                          totalPages={fbTotalPages}
                          total={fbTotal}
                          loading={fbLoading}
                          label="Feedback pagination"
                          onPageChange={handleFeedbackPageChange}
                        />
                      </div>
                    )}
                  </div>
                </section>

                {/* Needs Human Review Queues */}
                {hitl && (
                  <section aria-label="Needs review" className="space-y-4">
                    <div className="flex items-center gap-2 pb-2 border-b border-[#E6E4DE]">
                      <h2 className="text-sm font-semibold">
                        Needs Human Review
                      </h2>
                      {hitlLoading && (
                        <LoadingSpinner label="Loading review queue" />
                      )}
                    </div>

                    <div className="space-y-2">
                      <h3 className="text-xs font-medium text-[#6B6965]">
                        Missing biographies (
                        {(
                          biosMeta?.total ?? hitl.queues.missing_top_bios.length
                        ).toLocaleString()}
                        )
                      </h3>
                      {hitl.queues.missing_top_bios.length === 0 ? (
                        <p className="text-xs text-[#7A7872]">None.</p>
                      ) : (
                        <div>
                          <div className="divide-y divide-[#ECEAE4] border-y border-[#E6E4DE] bg-white">
                            {hitl.queues.missing_top_bios.map((p) => (
                              <div
                                key={p.id}
                                className="px-3.5 py-2.5 space-y-1.5 text-xs"
                              >
                                <div className="flex items-baseline justify-between gap-2">
                                  <Link
                                    href={`/person?id=${p.id}`}
                                    className="font-medium text-[#181817] hover:underline"
                                  >
                                    {p.name}
                                    {p.country_code ? ` (${p.country_code})` : ''}
                                  </Link>
                                  <span className="text-[11px] text-[#7A7872] tabular-nums">
                                    {p.connection_count} links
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
                          {biosMeta && (
                            <TablePagination
                              page={biosMeta.page}
                              totalPages={biosMeta.total_pages}
                              total={biosMeta.total}
                              loading={hitlLoading}
                              label="Missing biographies pagination"
                              onPageChange={(p) =>
                                handleHitlPageChange('bios', p)
                              }
                            />
                          )}
                        </div>
                      )}
                    </div>

                    {(junkMeta?.total ?? hitl.queues.ner_junk_candidates.length) >
                      0 && (
                      <div className="space-y-2">
                        <h3 className="text-xs font-medium text-[#6B6965]">
                          Suspicious entries (
                          {(
                            junkMeta?.total ??
                            hitl.queues.ner_junk_candidates.length
                          ).toLocaleString()}
                          )
                        </h3>
                        <div>
                          <div className="divide-y divide-[#ECEAE4] border-y border-[#E6E4DE] bg-white">
                            {hitl.queues.ner_junk_candidates.map((j) => (
                              <div
                                key={j.id}
                                className="px-3.5 py-2 flex items-center justify-between gap-3 text-xs"
                              >
                                <div className="min-w-0">
                                  <span className="font-medium text-[#181817]">
                                    {j.name}
                                  </span>
                                  <span className="ml-2 text-[11px] text-[#7A7872]">
                                    {j.reason}
                                  </span>
                                </div>
                                <button
                                  type="button"
                                  disabled={busyAction !== null}
                                  onClick={() => handlePurgeEntity(j.id, j.name)}
                                  className="text-[11px] font-medium text-[#9B2C2C] hover:underline disabled:opacity-40 cursor-pointer shrink-0"
                                >
                                  Remove
                                </button>
                              </div>
                            ))}
                          </div>
                          {junkMeta && (
                            <TablePagination
                              page={junkMeta.page}
                              totalPages={junkMeta.total_pages}
                              total={junkMeta.total}
                              loading={hitlLoading}
                              label="Suspicious entries pagination"
                              onPageChange={(p) =>
                                handleHitlPageChange('junk', p)
                              }
                            />
                          )}
                        </div>
                      </div>
                    )}

                    {(unclassMeta?.total ??
                      hitl.queues.unclassified_media.length) > 0 && (
                      <div className="space-y-2">
                        <h3 className="text-xs font-medium text-[#6B6965]">
                          Unrated news outlets (
                          {(
                            unclassMeta?.total ??
                            hitl.queues.unclassified_media.length
                          ).toLocaleString()}
                          )
                        </h3>
                        <div>
                          <div className="divide-y divide-[#ECEAE4] border-y border-[#E6E4DE] bg-white">
                            {hitl.queues.unclassified_media.map((u) => (
                              <div
                                key={u.publisher}
                                className="px-3.5 py-2 flex items-center justify-between gap-3 text-xs"
                              >
                                <div className="min-w-0">
                                  <span className="font-medium text-[#181817]">
                                    {u.publisher}
                                  </span>
                                  <span className="ml-2 text-[11px] text-[#7A7872] tabular-nums">
                                    {u.publication_count} articles
                                  </span>
                                </div>
                                <button
                                  type="button"
                                  onClick={() => {
                                    setMediaDomain(u.suggested_domain);
                                    setMediaName(u.publisher);
                                  }}
                                  className="text-[11px] font-medium text-[#181817] hover:underline cursor-pointer shrink-0"
                                >
                                  Rate
                                </button>
                              </div>
                            ))}
                          </div>
                          {unclassMeta && (
                            <TablePagination
                              page={unclassMeta.page}
                              totalPages={unclassMeta.total_pages}
                              total={unclassMeta.total}
                              loading={hitlLoading}
                              label="Unrated news outlets pagination"
                              onPageChange={(p) =>
                                handleHitlPageChange('unclassified', p)
                              }
                            />
                          )}
                        </div>
                      </div>
                    )}
                  </section>
                )}

                {/* Media Sources & Reliability */}
                {overview && (
                  <section
                    aria-label="Media sources and reliability"
                    className="space-y-4"
                  >
                    <div className="flex flex-wrap items-baseline justify-between gap-2 pb-2 border-b border-[#E6E4DE]">
                      <h2 className="text-sm font-semibold">
                        Media Sources & Reliability
                      </h2>
                      <span className="text-[11px] text-[#6B6965] tabular-nums">
                        {overview.media_distribution.rated_publications.toLocaleString()}{' '}
                        /{' '}
                        {overview.media_distribution.total_publications.toLocaleString()}{' '}
                        rated ·{' '}
                        {Math.round(
                          overview.media_distribution.avg_reliability * 100
                        )}
                        % avg reliability
                      </span>
                    </div>

                    <p className="text-xs text-[#6B6965] tabular-nums">
                      Left {leftTotal.toLocaleString()} · Center{' '}
                      {centerTotal.toLocaleString()} · Right{' '}
                      {rightTotal.toLocaleString()}
                    </p>

                    <form
                      onSubmit={handleSaveMediaOutlet}
                      className="border-y border-[#E6E4DE] bg-white px-3.5 py-3 space-y-2.5"
                    >
                      <div className="text-xs font-medium text-[#6B6965]">
                        Add or update outlet
                      </div>
                      <div className="grid grid-cols-1 sm:grid-cols-3 gap-2">
                        <input
                          type="text"
                          required
                          value={mediaDomain}
                          onChange={(e) => setMediaDomain(e.target.value)}
                          placeholder="Domain (e.g. onet.pl)"
                          className="h-7 px-2 rounded border border-[#DDDAD2] text-xs focus:outline-none focus:border-[#181817]"
                        />
                        <input
                          type="text"
                          value={mediaName}
                          onChange={(e) => setMediaName(e.target.value)}
                          placeholder="Name (e.g. Onet)"
                          className="h-7 px-2 rounded border border-[#DDDAD2] text-xs focus:outline-none focus:border-[#181817]"
                        />
                        <input
                          type="text"
                          maxLength={2}
                          value={mediaCountry}
                          onChange={(e) => setMediaCountry(e.target.value)}
                          placeholder="Country (e.g. PL)"
                          className="h-7 px-2 rounded border border-[#DDDAD2] text-xs focus:outline-none focus:border-[#181817]"
                        />
                        <select
                          aria-label="Political leaning"
                          value={mediaLeaning}
                          onChange={(e) => setMediaLeaning(e.target.value)}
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
                          aria-label="Reliability tier"
                          value={mediaTier}
                          onChange={(e) => setMediaTier(e.target.value)}
                          className="h-7 px-2 rounded border border-[#DDDAD2] text-xs bg-white"
                        >
                          <option value="high">High reliability</option>
                          <option value="medium">Medium reliability</option>
                          <option value="low">Low reliability</option>
                          <option value="unrated">Unrated</option>
                        </select>
                        <input
                          type="number"
                          step="0.05"
                          min="0"
                          max="1"
                          value={mediaReliability}
                          onChange={(e) => setMediaReliability(e.target.value)}
                          placeholder="Score (0.0 – 1.0)"
                          className="h-7 px-2 rounded border border-[#DDDAD2] text-xs focus:outline-none focus:border-[#181817]"
                        />
                      </div>
                      <div className="flex flex-wrap items-center gap-2">
                        <input
                          type="text"
                          value={mediaNotes}
                          onChange={(e) => setMediaNotes(e.target.value)}
                          placeholder="Note (optional)"
                          className="flex-1 min-w-[180px] h-7 px-2 rounded border border-[#DDDAD2] text-xs focus:outline-none focus:border-[#181817]"
                        />
                        <button
                          type="submit"
                          disabled={busyAction !== null}
                          className="h-7 px-3.5 rounded border border-[#181817] bg-[#181817] hover:bg-[#2E2D2A] disabled:opacity-40 text-white text-xs font-medium cursor-pointer"
                        >
                          Save rating
                        </button>
                      </div>
                    </form>

                    <div className="space-y-2">
                      <div className="flex flex-wrap items-center justify-between gap-3">
                        <div className="flex items-center gap-2">
                          <span className="text-xs font-medium text-[#6B6965]">
                            Rated outlets ({mediaTotal.toLocaleString()})
                          </span>
                          {mediaLoading && (
                            <LoadingSpinner label="Loading outlets" />
                          )}
                        </div>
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
                            className="h-7 px-2 rounded border border-[#DDDAD2] bg-white text-xs w-44 focus:outline-none focus:border-[#181817]"
                          />
                          <button
                            type="submit"
                            disabled={mediaLoading}
                            className="h-7 px-2.5 rounded border border-[#D4D1C9] bg-white hover:bg-[#F3F2EE] text-[11px] font-medium cursor-pointer"
                          >
                            Filter
                          </button>
                        </form>
                      </div>

                      <div>
                        <div className="overflow-x-auto border-y border-[#E6E4DE] bg-white">
                          <table className="w-full text-left text-xs">
                            <thead className="bg-[#FAF9F6] text-[11px] text-[#6B6965] border-b border-[#E6E4DE]">
                              <tr>
                                <th className="px-3.5 py-1.5 font-medium">
                                  Outlet
                                </th>
                                <th className="px-3.5 py-1.5 font-medium">
                                  Domain
                                </th>
                                <th className="px-3.5 py-1.5 font-medium">
                                  Leaning
                                </th>
                                <th className="px-3.5 py-1.5 font-medium text-right">
                                  Reliability
                                </th>
                              </tr>
                            </thead>
                            <tbody className="divide-y divide-[#ECEAE4]">
                              {outlets.length === 0 ? (
                                <tr>
                                  <td
                                    colSpan={4}
                                    className="px-3.5 py-3 text-center text-xs text-[#7A7872]"
                                  >
                                    No matching outlets.
                                  </td>
                                </tr>
                              ) : (
                                outlets.map((o) => (
                                  <tr key={o.domain}>
                                    <td className="px-3.5 py-1.5 font-medium text-[#181817]">
                                      {o.name}
                                    </td>
                                    <td className="px-3.5 py-1.5 text-[#6B6965]">
                                      {o.domain}
                                    </td>
                                    <td className="px-3.5 py-1.5 text-[#5E5C57]">
                                      {o.political_leaning.replace('_', '-')}
                                    </td>
                                    <td className="px-3.5 py-1.5 tabular-nums text-right text-[#181817]">
                                      {Math.round(o.reliability_score * 100)}%
                                    </td>
                                  </tr>
                                ))
                              )}
                            </tbody>
                          </table>
                        </div>
                        <TablePagination
                          page={mediaPage}
                          totalPages={mediaTotalPages}
                          total={mediaTotal}
                          loading={mediaLoading}
                          label="Rated outlets pagination"
                          onPageChange={(p) => handleMediaPageChange(p)}
                        />
                      </div>
                    </div>
                  </section>
                )}
              </div>
            )}

            {/* TAB 3: PIPELINES & EVALUATIONS (Admin triggers; Moderator read-only status) */}
            {activeTab === 'pipelines' && overview && (
              <section
                aria-label="Pipelines and evaluations"
                className="space-y-4"
              >
                <div className="flex flex-wrap items-baseline justify-between gap-2 pb-2 border-b border-[#E6E4DE]">
                  <div className="flex items-center gap-2">
                    <h2 className="text-sm font-semibold">
                      Pipelines & Evaluations
                    </h2>
                    {runsLoading && (
                      <LoadingSpinner label="Loading pipeline runs" />
                    )}
                  </div>
                  {!isAdmin && (
                    <span className="text-[11px] text-[#7A7872]">
                      Read-only status · only administrators can trigger runs
                    </span>
                  )}
                </div>

                {isAdmin && (
                  <div className="flex flex-wrap gap-2">
                    <button
                      type="button"
                      disabled={busyAction !== null}
                      onClick={() =>
                        runAction(
                          'Data quality check',
                          '/api/system/quality-check'
                        )
                      }
                      className="h-7 px-3 rounded border border-[#181817] bg-[#181817] hover:bg-[#2E2D2A] disabled:opacity-40 text-white text-xs font-medium cursor-pointer"
                    >
                      Run Quality Check
                    </button>
                    <button
                      type="button"
                      disabled={busyAction !== null}
                      onClick={() =>
                        runAction(
                          'Media ratings update',
                          '/api/admin/media-outlets/seed'
                        )
                      }
                      className="h-7 px-3 rounded border border-[#D4D1C9] bg-white hover:bg-[#F3F2EE] disabled:opacity-40 text-[#181817] text-xs font-medium cursor-pointer"
                    >
                      Update Media Ratings
                    </button>
                    <button
                      type="button"
                      disabled={busyAction !== null}
                      onClick={() =>
                        runAction(
                          'Duplicate cleanup started',
                          '/api/system/jobs/deduplicate?max_merges=1000'
                        )
                      }
                      className="h-7 px-3 rounded border border-[#D4D1C9] bg-white hover:bg-[#F3F2EE] disabled:opacity-40 text-[#181817] text-xs font-medium cursor-pointer"
                    >
                      Clean Duplicates
                    </button>
                    <button
                      type="button"
                      disabled={busyAction !== null}
                      onClick={() =>
                        runAction(
                          'Rankings refresh started',
                          '/api/system/jobs/refresh_weights'
                        )
                      }
                      className="h-7 px-3 rounded border border-[#D4D1C9] bg-white hover:bg-[#F3F2EE] disabled:opacity-40 text-[#181817] text-xs font-medium cursor-pointer"
                    >
                      Refresh Rankings
                    </button>
                    <button
                      type="button"
                      disabled={busyAction !== null}
                      onClick={() =>
                        runAction(
                          'Biography enrichment started',
                          '/api/system/jobs/enrich_descriptions?limit=300'
                        )
                      }
                      className="h-7 px-3 rounded border border-[#D4D1C9] bg-white hover:bg-[#F3F2EE] disabled:opacity-40 text-[#181817] text-xs font-medium cursor-pointer"
                    >
                      Fetch Missing Biographies
                    </button>
                  </div>
                )}

                {pipelineRuns.length === 0 ? (
                  <p className="text-xs text-[#7A7872]">
                    No recent pipeline runs recorded yet.
                  </p>
                ) : (
                  <div>
                    <div className="divide-y divide-[#ECEAE4] border-y border-[#E6E4DE] bg-white">
                      {pipelineRuns.map((run) => {
                        const dur = formatDurationSeconds(run.duration_ms);
                        return (
                          <div
                            key={run.id}
                            className="px-3.5 py-2 flex items-baseline justify-between gap-3 text-xs"
                          >
                            <div className="flex items-baseline gap-2.5 min-w-0">
                              <span className="w-16 shrink-0">
                                <StatusLabel status={run.status} />
                              </span>
                              <span className="font-medium text-[#181817] truncate">
                                {FRIENDLY_PIPELINE_LABELS[run.pipeline_name] ||
                                  run.pipeline_name}
                              </span>
                            </div>
                            <span className="text-[11px] text-[#7A7872] tabular-nums shrink-0">
                              {dur ? `${dur} · ` : ''}
                              {run.started_at.slice(0, 16).replace('T', ' ')}
                            </span>
                          </div>
                        );
                      })}
                    </div>
                    <TablePagination
                      page={runsPage}
                      totalPages={runsTotalPages}
                      total={runsTotal}
                      loading={runsLoading}
                      label="Pipeline runs pagination"
                      onPageChange={handleRunsPageChange}
                    />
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
