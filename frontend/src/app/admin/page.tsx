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
  const [outlets, setOutlets] = useState<MediaOutletItem[]>([]);
  const [hitl, setHitl] = useState<HitlResponse | null>(null);
  const [feedbackItems, setFeedbackItems] = useState<EditorialFeedbackItem[]>(
    []
  );

  const [isLoading, setIsLoading] = useState(true);
  const [isRefreshing, setIsRefreshing] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [notice, setNotice] = useState<string | null>(null);
  const [busyAction, setBusyAction] = useState<string | null>(null);

  // Editorial feedback form
  const [fbCategory, setFbCategory] = useState('data_quality');
  const [fbTargetName, setFbTargetName] = useState('');
  const [fbMessage, setFbMessage] = useState('');

  // Media outlet form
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

  const fetchDashboardData = useCallback(async () => {
    const [ovRes, mediaRes, hitlRes, fbRes] = await Promise.all([
      apiFetch('/api/admin/overview'),
      apiFetch('/api/admin/media-outlets'),
      apiFetch('/api/admin/hitl-queue'),
      apiFetch('/api/admin/feedback?page=1&page_size=25'),
    ]);
    if (!ovRes.ok || !mediaRes.ok || !hitlRes.ok) {
      throw new Error('Unable to load data quality & review dashboard.');
    }
    const [ovData, mediaData, hitlData, fbData] = await Promise.all([
      ovRes.json(),
      mediaRes.json(),
      hitlRes.json(),
      fbRes.ok ? fbRes.json() : Promise.resolve({ items: [] }),
    ]);
    return {
      overview: ovData as AdminOverview,
      outlets: (mediaData.items || []) as MediaOutletItem[],
      hitl: hitlData as HitlResponse,
      feedback: (fbData.items || []) as EditorialFeedbackItem[],
    };
  }, []);

  const refreshData = useCallback(async () => {
    setIsRefreshing(true);
    try {
      const data = await fetchDashboardData();
      setOverview(data.overview);
      setOutlets(data.outlets);
      setHitl(data.hitl);
      setFeedbackItems(data.feedback);
      setError(null);
    } catch {
      setError('Unable to load data quality information right now.');
    } finally {
      setIsLoading(false);
      setIsRefreshing(false);
    }
  }, [fetchDashboardData]);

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
        setOutlets(data.outlets);
        setHitl(data.hitl);
        setFeedbackItems(data.feedback);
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

  const filteredOutlets = outlets.filter((o) => {
    if (!mediaSearch.trim()) return true;
    const q = mediaSearch.toLowerCase();
    return (
      o.domain.toLowerCase().includes(q) || o.name.toLowerCase().includes(q)
    );
  });

  const leaningCounts = overview?.media_distribution.by_leaning || {};
  const leftTotal =
    (leaningCounts.left || 0) + (leaningCounts.center_left || 0);
  const centerTotal = leaningCounts.center || 0;
  const rightTotal =
    (leaningCounts.right || 0) + (leaningCounts.center_right || 0);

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

                {latestQuality?.checks && (
                  <div className="divide-y divide-[#ECEAE4] border-y border-[#E6E4DE] bg-white">
                    {latestQuality.checks.map((chk) => (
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
                    <h3 className="text-xs font-medium text-[#6B6965]">
                      Recent feedback ({feedbackItems.length})
                    </h3>
                    {feedbackItems.length === 0 ? (
                      <p className="text-xs text-[#7A7872]">
                        No feedback entries yet.
                      </p>
                    ) : (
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
                                onClick={() => handleToggleFeedbackStatus(item)}
                                className="text-[11px] font-medium text-[#181817] hover:underline disabled:opacity-40 cursor-pointer shrink-0"
                              >
                                {item.status === 'open' ? 'Resolve' : 'Reopen'}
                              </button>
                            </div>
                            <p className="text-xs text-[#3F3E3B] leading-relaxed">
                              {item.message}
                            </p>
                          </div>
                        ))}
                      </div>
                    )}
                  </div>
                </section>

                {/* Needs Human Review Queues */}
                {hitl && (
                  <section aria-label="Needs review" className="space-y-4">
                    <h2 className="text-sm font-semibold pb-2 border-b border-[#E6E4DE]">
                      Needs Human Review
                    </h2>

                    <div className="space-y-2">
                      <h3 className="text-xs font-medium text-[#6B6965]">
                        Missing biographies ({hitl.queues.missing_top_bios.length})
                      </h3>
                      {hitl.queues.missing_top_bios.length === 0 ? (
                        <p className="text-xs text-[#7A7872]">None.</p>
                      ) : (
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
                      )}
                    </div>

                    {hitl.queues.ner_junk_candidates.length > 0 && (
                      <div className="space-y-2">
                        <h3 className="text-xs font-medium text-[#6B6965]">
                          Suspicious entries (
                          {hitl.queues.ner_junk_candidates.length})
                        </h3>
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
                      </div>
                    )}

                    {hitl.queues.unclassified_media.length > 0 && (
                      <div className="space-y-2">
                        <h3 className="text-xs font-medium text-[#6B6965]">
                          Unrated news outlets (
                          {hitl.queues.unclassified_media.length})
                        </h3>
                        <div className="divide-y divide-[#ECEAE4] border-y border-[#E6E4DE] bg-white">
                          {hitl.queues.unclassified_media
                            .slice(0, 8)
                            .map((u) => (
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
                      <div className="flex items-center justify-between gap-3">
                        <span className="text-xs font-medium text-[#6B6965]">
                          Rated outlets ({filteredOutlets.length})
                        </span>
                        <input
                          type="text"
                          value={mediaSearch}
                          onChange={(e) => setMediaSearch(e.target.value)}
                          placeholder="Filter outlets…"
                          className="h-7 px-2 rounded border border-[#DDDAD2] bg-white text-xs w-48 focus:outline-none focus:border-[#181817]"
                        />
                      </div>
                      <div className="overflow-x-auto max-h-[300px] border-y border-[#E6E4DE] bg-white">
                        <table className="w-full text-left text-xs">
                          <thead className="bg-[#FAF9F6] text-[11px] text-[#6B6965] border-b border-[#E6E4DE] sticky top-0">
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
                            {filteredOutlets.map((o) => (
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
                            ))}
                          </tbody>
                        </table>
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
                  <h2 className="text-sm font-semibold">
                    Pipelines & Evaluations
                  </h2>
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

                {overview.recent_runs.length === 0 ? (
                  <p className="text-xs text-[#7A7872]">
                    No recent pipeline runs recorded yet.
                  </p>
                ) : (
                  <div className="divide-y divide-[#ECEAE4] border-y border-[#E6E4DE] bg-white">
                    {overview.recent_runs.slice(0, 12).map((run) => {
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
                )}
              </section>
            )}
          </>
        )}
      </main>
    </div>
  );
}
