'use client';

import { useState, useEffect, useCallback } from 'react';
import Link from 'next/link';
import {
  ArrowLeftIcon,
  ArrowPathIcon,
  CheckCircleIcon,
  ExclamationTriangleIcon,
  LockClosedIcon,
  ShieldCheckIcon,
  TrashIcon,
  XCircleIcon,
} from '@heroicons/react/24/outline';
import {
  AuthUser,
  apiFetch,
  fetchCurrentUser,
  isAdminOrModerator,
} from '../lib/auth';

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
};

const LEANING_STYLES: Record<string, string> = {
  left: 'bg-blue-50 text-blue-700 border-blue-200',
  center_left: 'bg-sky-50 text-sky-700 border-sky-200',
  center: 'bg-stone-100 text-stone-700 border-stone-300',
  center_right: 'bg-amber-50 text-amber-800 border-amber-200',
  right: 'bg-red-50 text-red-700 border-red-200',
  unknown: 'bg-stone-50 text-stone-500 border-stone-200',
};

const LEANING_SCORE_DEFAULT: Record<string, number> = {
  left: -0.75,
  center_left: -0.35,
  center: 0.0,
  center_right: 0.35,
  right: 0.75,
  unknown: 0.0,
};

function FriendlyStatusBadge({ status }: { status: string }) {
  if (status === 'pass' || status === 'succeeded') {
    return (
      <span className="inline-flex items-center gap-1 px-2 py-0.5 rounded text-[11px] font-semibold bg-emerald-50 text-emerald-700 border border-emerald-200">
        <CheckCircleIcon className="w-3.5 h-3.5" />
        Healthy
      </span>
    );
  }
  if (status === 'warn' || status === 'running') {
    return (
      <span className="inline-flex items-center gap-1 px-2 py-0.5 rounded text-[11px] font-semibold bg-amber-50 text-amber-800 border border-amber-200">
        <ExclamationTriangleIcon className="w-3.5 h-3.5" />
        {status === 'running' ? 'Running' : 'Needs attention'}
      </span>
    );
  }
  return (
    <span className="inline-flex items-center gap-1 px-2 py-0.5 rounded text-[11px] font-semibold bg-red-50 text-red-700 border border-red-200">
      <XCircleIcon className="w-3.5 h-3.5" />
      Issue
    </span>
  );
}

export default function AdminDashboardPage() {
  const [currentUser, setCurrentUser] = useState<AuthUser | null>(null);
  const [authChecked, setAuthChecked] = useState(false);

  const [overview, setOverview] = useState<AdminOverview | null>(null);
  const [outlets, setOutlets] = useState<MediaOutletItem[]>([]);
  const [hitl, setHitl] = useState<HitlResponse | null>(null);

  const [isLoading, setIsLoading] = useState(true);
  const [error, setError] = useState<string | null>(null);
  const [notice, setNotice] = useState<string | null>(null);
  const [busyAction, setBusyAction] = useState<string | null>(null);

  // Media outlet rating form state
  const [mediaDomain, setMediaDomain] = useState('');
  const [mediaName, setMediaName] = useState('');
  const [mediaCountry, setMediaCountry] = useState('');
  const [mediaLeaning, setMediaLeaning] = useState('center');
  const [mediaTier, setMediaTier] = useState('high');
  const [mediaReliability, setMediaReliability] = useState('0.85');
  const [mediaNotes, setMediaNotes] = useState('');
  const [mediaSearch, setMediaSearch] = useState('');

  // Inline bio edits keyed by entity ID
  const [bioDrafts, setBioDrafts] = useState<Record<string, string>>({});

  const fetchDashboardData = useCallback(async () => {
    const [ovRes, mediaRes, hitlRes] = await Promise.all([
      apiFetch('/api/admin/overview'),
      apiFetch('/api/admin/media-outlets'),
      apiFetch('/api/admin/hitl-queue'),
    ]);
    if (!ovRes.ok || !mediaRes.ok || !hitlRes.ok) {
      throw new Error('Unable to load data quality & review dashboard.');
    }
    const [ovData, mediaData, hitlData] = await Promise.all([
      ovRes.json(),
      mediaRes.json(),
      hitlRes.json(),
    ]);
    return {
      overview: ovData as AdminOverview,
      outlets: (mediaData.items || []) as MediaOutletItem[],
      hitl: hitlData as HitlResponse,
    };
  }, []);

  const refreshData = useCallback(async () => {
    try {
      const data = await fetchDashboardData();
      setOverview(data.overview);
      setOutlets(data.outlets);
      setHitl(data.hitl);
      setError(null);
    } catch {
      setError('Unable to load data quality information right now.');
    } finally {
      setIsLoading(false);
    }
  }, [fetchDashboardData]);

  useEffect(() => {
    let cancelled = false;
    fetchCurrentUser()
      .then(async (u) => {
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
  const ratedSpectrumTotal = Math.max(1, leftTotal + centerTotal + rightTotal);

  const isAdmin = currentUser?.role === 'admin';

  return (
    <div className="min-h-screen bg-[#F7F6F3] text-[#141413] flex flex-col">
      {/* Header */}
      <header className="sticky top-0 z-20 h-12 border-b border-[#E5E3DD] bg-white/95 backdrop-blur-md">
        <div className="w-full max-w-4xl h-full mx-auto px-4 sm:px-6 flex items-center justify-between gap-4">
          <div className="flex items-center gap-3 min-w-0">
            <Link
              href="/"
              className="inline-flex items-center gap-1.5 text-xs font-medium text-[#5E5C57] hover:text-[#141413]"
            >
              <ArrowLeftIcon className="w-3.5 h-3.5" />
              <span>People</span>
            </Link>
            <span className="text-[#D4D1C9] text-xs">/</span>
            <h1 className="text-[15px] font-bold tracking-[-0.02em] flex items-center gap-1.5">
              <ShieldCheckIcon className="w-4 h-4 text-[#E54D2E]" />
              <span>Data Quality & Review</span>
            </h1>
          </div>

          <div className="flex items-center gap-3">
            <Link
              href="/account"
              className="text-xs font-medium text-[#5E5C57] hover:text-[#141413]"
            >
              {currentUser ? currentUser.name : 'Account'}
            </Link>
            {isAdminOrModerator(currentUser) && (
              <button
                type="button"
                onClick={() => refreshData()}
                disabled={busyAction !== null}
                className="inline-flex items-center gap-1.5 h-7 px-2.5 rounded border border-[#E5E3DD] bg-white hover:bg-[#F3F2EE] text-xs font-medium cursor-pointer"
              >
                <ArrowPathIcon
                  className={`w-3.5 h-3.5 ${busyAction ? 'animate-spin' : ''}`}
                />
                <span>Refresh</span>
              </button>
            )}
          </div>
        </div>
      </header>

      <main className="flex-1 w-full max-w-4xl mx-auto px-4 sm:px-6 py-6 space-y-6">
        {!authChecked || isLoading ? (
          <div className="rounded-lg border border-[#E5E3DD] bg-white p-8 text-center text-xs text-[#6B6965]">
            Loading...
          </div>
        ) : !isAdminOrModerator(currentUser) ? (
          <section className="rounded-lg border border-[#E5E3DD] bg-white p-8 text-center space-y-3 max-w-md mx-auto">
            <LockClosedIcon className="w-8 h-8 text-[#8A8780] mx-auto" />
            <h2 className="text-sm font-bold">
              Admin or moderator access required
            </h2>
            <p className="text-xs text-[#6B6965]">
              {currentUser
                ? 'Your account does not have permission to view data quality and moderation tools.'
                : 'Please sign in with an admin or moderator account to view this page.'}
            </p>
            <Link
              href="/account"
              className="inline-flex items-center justify-center h-8 px-4 rounded-md bg-[#E54D2E] hover:bg-[#CF3E21] text-white text-xs font-semibold"
            >
              {currentUser ? 'Go to Account' : 'Sign in'}
            </Link>
          </section>
        ) : (
          <>
            {error && (
              <div
                role="alert"
                className="rounded-md border border-[#F2C6BC] bg-[#FFF5F2] px-4 py-2.5 text-xs text-[#A82B13]"
              >
                {error}
              </div>
            )}
            {notice && (
              <div
                role="status"
                className="rounded-md border border-emerald-200 bg-emerald-50 px-4 py-2.5 text-xs text-emerald-800"
              >
                {notice}
              </div>
            )}

            {/* SECTION 1 (TOP): DATA QUALITY CHECKS — NON-TECH FRIENDLY */}
            {overview && (
              <section
                aria-label="Data quality checks"
                className="space-y-4"
              >
                <div className="rounded-lg border border-[#E5E3DD] bg-white p-5 flex flex-wrap items-center justify-between gap-4">
                  <div className="space-y-1">
                    <div className="text-[11px] font-semibold uppercase tracking-wider text-[#6B6965]">
                      Overall Data Health
                    </div>
                    {latestQuality ? (
                      <div className="flex items-center gap-3">
                        <span className="text-3xl font-bold tabular-nums">
                          {Math.round(latestQuality.overall_score)}
                          <span className="text-sm font-normal text-[#8A8780]">
                            /100
                          </span>
                        </span>
                        <FriendlyStatusBadge status={latestQuality.overall_status} />
                      </div>
                    ) : (
                      <p className="text-xs text-[#6B6965]">
                        No check has been run yet.
                      </p>
                    )}
                    {latestQuality && (
                      <p className="text-xs text-[#6B6965]">
                        {latestQuality.passed_checks} healthy ·{' '}
                        {latestQuality.warned_checks} need attention ·{' '}
                        {latestQuality.failed_checks} issues
                      </p>
                    )}
                  </div>

                  {/* Simple human-readable inventory */}
                  <div className="grid grid-cols-3 sm:grid-cols-5 gap-3 text-center">
                    {[
                      ['People', overview.graph.entities_by_type.person || 0],
                      ['Events', overview.graph.entities_by_type.event || 0],
                      [
                        'Orgs',
                        overview.graph.entities_by_type.organization || 0,
                      ],
                      ['Places', overview.graph.entities_by_type.place || 0],
                      [
                        'Articles',
                        overview.graph.entities_by_type.publication || 0,
                      ],
                    ].map(([label, val]) => (
                      <div
                        key={String(label)}
                        className="rounded-md bg-[#FAF9F7] border border-[#EFECE6] px-3 py-2"
                      >
                        <div className="text-[11px] text-[#6B6965]">{label}</div>
                        <div className="text-sm font-bold tabular-nums">
                          {Number(val).toLocaleString()}
                        </div>
                      </div>
                    ))}
                  </div>
                </div>

                {latestQuality?.checks && (
                  <div className="rounded-lg border border-[#E5E3DD] bg-white divide-y divide-[#EFECE6]">
                    {latestQuality.checks.map((chk) => (
                      <div key={chk.name} className="px-4 py-3 space-y-1">
                        <div className="flex items-center justify-between gap-3">
                          <div className="flex items-center gap-2.5">
                            <FriendlyStatusBadge status={chk.status} />
                            <span className="text-xs font-semibold text-[#141413]">
                              {FRIENDLY_CHECK_LABELS[chk.name] || chk.name}
                            </span>
                          </div>
                          <span className="text-xs font-semibold tabular-nums text-[#5E5C57]">
                            {Math.round(chk.score)}%
                          </span>
                        </div>
                        <p className="text-xs text-[#6B6965]">{chk.summary}</p>
                        {chk.sample_failures.length > 0 && (
                          <ul className="mt-1 pl-4 list-disc text-[11px] text-[#A82B13] space-y-0.5">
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

            {/* SECTION 2: HUMAN-IN-THE-LOOP REVIEW QUEUE (ACTIONABLE ONLY, NO STATIC TEXT) */}
            {hitl && (
              <section aria-label="Needs review" className="space-y-4">
                <h2 className="text-sm font-bold text-[#141413]">
                  Needs Human Review
                </h2>

                {/* Missing Biographies */}
                <div className="rounded-lg border border-[#E5E3DD] bg-white p-4 space-y-2.5">
                  <h3 className="text-xs font-semibold text-[#5E5C57]">
                    People Missing a Biography (
                    {hitl.queues.missing_top_bios.length})
                  </h3>
                  {hitl.queues.missing_top_bios.length === 0 ? (
                    <p className="text-xs text-[#6B6965]">
                      All top people have biographies.
                    </p>
                  ) : (
                    <div className="divide-y divide-[#EFECE6]">
                      {hitl.queues.missing_top_bios.map((p) => (
                        <div key={p.id} className="py-2.5 space-y-1.5 text-xs">
                          <div className="flex items-center justify-between">
                            <Link
                              href={`/person?id=${p.id}`}
                              className="font-semibold hover:text-[#E54D2E]"
                            >
                              {p.name}{' '}
                              {p.country_code ? `(${p.country_code})` : ''}
                            </Link>
                            <span className="text-[11px] text-[#8A8780] tabular-nums">
                              {p.connection_count} connections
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
                              placeholder="Write a short factual biography..."
                              className="flex-1 h-7 px-2.5 rounded border border-[#E5E3DD] text-xs"
                            />
                            <button
                              type="button"
                              disabled={busyAction !== null}
                              onClick={() => handleSaveBio(p.id)}
                              className="h-7 px-3 rounded bg-[#141413] text-white text-[11px] font-semibold cursor-pointer shrink-0"
                            >
                              Save
                            </button>
                          </div>
                        </div>
                      ))}
                    </div>
                  )}
                </div>

                {/* Suspicious Person Names */}
                {hitl.queues.ner_junk_candidates.length > 0 && (
                  <div className="rounded-lg border border-[#E5E3DD] bg-white p-4 space-y-2.5">
                    <h3 className="text-xs font-semibold text-[#5E5C57]">
                      Suspicious Person Entries (
                      {hitl.queues.ner_junk_candidates.length})
                    </h3>
                    <div className="divide-y divide-[#EFECE6]">
                      {hitl.queues.ner_junk_candidates.map((j) => (
                        <div
                          key={j.id}
                          className="py-2 flex items-center justify-between gap-3 text-xs"
                        >
                          <div>
                            <span className="font-semibold">{j.name}</span>
                            <span className="ml-2 text-[11px] text-[#8A8780]">
                              {j.reason}
                            </span>
                          </div>
                          <button
                            type="button"
                            disabled={busyAction !== null}
                            onClick={() => handlePurgeEntity(j.id, j.name)}
                            className="inline-flex items-center gap-1 h-7 px-2.5 rounded border border-red-200 bg-red-50 hover:bg-red-100 text-red-700 text-[11px] font-semibold cursor-pointer shrink-0"
                          >
                            <TrashIcon className="w-3.5 h-3.5" />
                            <span>Remove</span>
                          </button>
                        </div>
                      ))}
                    </div>
                  </div>
                )}

                {/* Unrated News Outlets */}
                {hitl.queues.unclassified_media.length > 0 && (
                  <div className="rounded-lg border border-[#E5E3DD] bg-white p-4 space-y-2.5">
                    <h3 className="text-xs font-semibold text-[#5E5C57]">
                      Unrated News Outlets (
                      {hitl.queues.unclassified_media.length})
                    </h3>
                    <div className="divide-y divide-[#EFECE6]">
                      {hitl.queues.unclassified_media.slice(0, 8).map((u) => (
                        <div
                          key={u.publisher}
                          className="py-2 flex items-center justify-between gap-3 text-xs"
                        >
                          <div className="min-w-0">
                            <span className="font-semibold">{u.publisher}</span>
                            <span className="ml-2 text-[11px] text-[#6B6965] tabular-nums">
                              {u.publication_count} articles
                            </span>
                          </div>
                          <button
                            type="button"
                            onClick={() => {
                              setMediaDomain(u.suggested_domain);
                              setMediaName(u.publisher);
                            }}
                            className="h-7 px-2.5 rounded border border-[#D8D5CD] bg-white hover:bg-[#F3F2EE] text-[11px] font-semibold cursor-pointer shrink-0"
                          >
                            Rate outlet
                          </button>
                        </div>
                      ))}
                    </div>
                  </div>
                )}
              </section>
            )}

            {/* SECTION 3: MEDIA SOURCES & RELIABILITY */}
            {overview && (
              <section
                aria-label="Media sources and reliability"
                className="space-y-4"
              >
                <h2 className="text-sm font-bold text-[#141413]">
                  Media Sources & Reliability
                </h2>

                <div className="rounded-lg border border-[#E5E3DD] bg-white p-4 space-y-3">
                  <p className="text-xs text-[#5E5C57]">
                    {overview.media_distribution.rated_publications.toLocaleString()}{' '}
                    of{' '}
                    {overview.media_distribution.total_publications.toLocaleString()}{' '}
                    articles rated · average reliability{' '}
                    <strong>
                      {Math.round(
                        overview.media_distribution.avg_reliability * 100
                      )}
                      %
                    </strong>
                  </p>

                  <div className="h-3 w-full rounded-full overflow-hidden flex bg-[#EFECE6]">
                    <div
                      style={{
                        width: `${(leftTotal / ratedSpectrumTotal) * 100}%`,
                      }}
                      className="bg-blue-500"
                    />
                    <div
                      style={{
                        width: `${(centerTotal / ratedSpectrumTotal) * 100}%`,
                      }}
                      className="bg-stone-500"
                    />
                    <div
                      style={{
                        width: `${(rightTotal / ratedSpectrumTotal) * 100}%`,
                      }}
                      className="bg-red-500"
                    />
                  </div>
                  <div className="flex flex-wrap gap-4 text-[11px] font-medium text-[#5E5C57] tabular-nums">
                    <span className="flex items-center gap-1.5">
                      <span className="w-2.5 h-2.5 rounded-full bg-blue-500" />
                      Left / Center-Left: {leftTotal.toLocaleString()}
                    </span>
                    <span className="flex items-center gap-1.5">
                      <span className="w-2.5 h-2.5 rounded-full bg-stone-500" />
                      Center: {centerTotal.toLocaleString()}
                    </span>
                    <span className="flex items-center gap-1.5">
                      <span className="w-2.5 h-2.5 rounded-full bg-red-500" />
                      Right / Center-Right: {rightTotal.toLocaleString()}
                    </span>
                  </div>
                </div>

                {/* Rate / Override Media Outlet Form */}
                <form
                  onSubmit={handleSaveMediaOutlet}
                  className="rounded-lg border border-[#E5E3DD] bg-white p-4 space-y-3"
                >
                  <h3 className="text-xs font-semibold text-[#5E5C57]">
                    Add or Update a Media Outlet
                  </h3>
                  <div className="grid grid-cols-1 sm:grid-cols-3 gap-2.5">
                    <input
                      type="text"
                      required
                      value={mediaDomain}
                      onChange={(e) => setMediaDomain(e.target.value)}
                      placeholder="Website (e.g. onet.pl)"
                      className="h-8 px-2.5 rounded border border-[#E5E3DD] text-xs"
                    />
                    <input
                      type="text"
                      value={mediaName}
                      onChange={(e) => setMediaName(e.target.value)}
                      placeholder="Outlet name (e.g. Onet)"
                      className="h-8 px-2.5 rounded border border-[#E5E3DD] text-xs"
                    />
                    <input
                      type="text"
                      maxLength={2}
                      value={mediaCountry}
                      onChange={(e) => setMediaCountry(e.target.value)}
                      placeholder="Country (e.g. PL)"
                      className="h-8 px-2.5 rounded border border-[#E5E3DD] text-xs"
                    />
                    <select
                      aria-label="Political leaning"
                      value={mediaLeaning}
                      onChange={(e) => setMediaLeaning(e.target.value)}
                      className="h-8 px-2 rounded border border-[#E5E3DD] text-xs bg-white"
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
                      className="h-8 px-2 rounded border border-[#E5E3DD] text-xs bg-white"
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
                      className="h-8 px-2.5 rounded border border-[#E5E3DD] text-xs"
                    />
                  </div>
                  <div className="flex flex-wrap items-center gap-2">
                    <input
                      type="text"
                      value={mediaNotes}
                      onChange={(e) => setMediaNotes(e.target.value)}
                      placeholder="Optional note"
                      className="flex-1 min-w-[200px] h-8 px-2.5 rounded border border-[#E5E3DD] text-xs"
                    />
                    <button
                      type="submit"
                      disabled={busyAction !== null}
                      className="h-8 px-4 rounded bg-[#E54D2E] hover:bg-[#CF3E21] text-white text-xs font-semibold cursor-pointer"
                    >
                      Save rating
                    </button>
                  </div>
                </form>

                {/* Outlet Directory */}
                <div className="rounded-lg border border-[#E5E3DD] bg-white overflow-hidden">
                  <div className="px-4 py-3 border-b border-[#EFECE6] flex items-center justify-between gap-3">
                    <h3 className="text-xs font-semibold text-[#5E5C57]">
                      Rated News Outlets ({filteredOutlets.length})
                    </h3>
                    <input
                      type="text"
                      value={mediaSearch}
                      onChange={(e) => setMediaSearch(e.target.value)}
                      placeholder="Search outlets..."
                      className="h-7 px-2.5 rounded border border-[#E5E3DD] text-xs w-52"
                    />
                  </div>
                  <div className="overflow-x-auto max-h-[340px]">
                    <table className="w-full text-left text-xs">
                      <thead className="bg-[#FAF9F7] text-[11px] text-[#6B6965] border-b border-[#EFECE6] sticky top-0">
                        <tr>
                          <th className="px-4 py-2">Outlet</th>
                          <th className="px-4 py-2">Website</th>
                          <th className="px-4 py-2">Leaning</th>
                          <th className="px-4 py-2">Reliability</th>
                        </tr>
                      </thead>
                      <tbody className="divide-y divide-[#EFECE6]">
                        {filteredOutlets.map((o) => (
                          <tr key={o.domain}>
                            <td className="px-4 py-2 font-medium">{o.name}</td>
                            <td className="px-4 py-2 text-[#6B6965]">
                              {o.domain}
                            </td>
                            <td className="px-4 py-2">
                              <span
                                className={`inline-flex px-2 py-0.5 rounded border text-[11px] font-medium ${
                                  LEANING_STYLES[o.political_leaning] ||
                                  LEANING_STYLES.unknown
                                }`}
                              >
                                {o.political_leaning.replace('_', '-')}
                              </span>
                            </td>
                            <td className="px-4 py-2 tabular-nums">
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

            {/* SECTION 4 (LAST): PIPELINES & EVALUATIONS */}
            {overview && (
              <section
                aria-label="Pipelines and evaluations"
                className="space-y-4 pt-2 border-t border-[#E5E3DD]"
              >
                <h2 className="text-sm font-bold text-[#141413]">
                  Pipelines & Evaluations
                </h2>

                {isAdmin && (
                  <div className="rounded-lg border border-[#E5E3DD] bg-white p-4 flex flex-wrap gap-2">
                    <button
                      type="button"
                      disabled={busyAction !== null}
                      onClick={() =>
                        runAction(
                          'Data quality check',
                          '/api/system/quality-check'
                        )
                      }
                      className="h-8 px-3 rounded-md bg-[#E54D2E] hover:bg-[#CF3E21] disabled:opacity-50 text-white text-xs font-semibold cursor-pointer"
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
                      className="h-8 px-3 rounded-md bg-[#141413] hover:bg-[#2E2D2A] disabled:opacity-50 text-white text-xs font-semibold cursor-pointer"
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
                      className="h-8 px-3 rounded-md border border-[#D8D5CD] bg-white hover:bg-[#F3F2EE] disabled:opacity-50 text-xs font-semibold cursor-pointer"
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
                      className="h-8 px-3 rounded-md border border-[#D8D5CD] bg-white hover:bg-[#F3F2EE] disabled:opacity-50 text-xs font-semibold cursor-pointer"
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
                      className="h-8 px-3 rounded-md border border-[#D8D5CD] bg-white hover:bg-[#F3F2EE] disabled:opacity-50 text-xs font-semibold cursor-pointer"
                    >
                      Fetch Missing Biographies
                    </button>
                  </div>
                )}

                {overview.recent_runs.length > 0 && (
                  <div className="rounded-lg border border-[#E5E3DD] bg-white divide-y divide-[#EFECE6]">
                    {overview.recent_runs.slice(0, 8).map((run) => (
                      <div
                        key={run.id}
                        className="px-4 py-2.5 flex items-center justify-between gap-3 text-xs"
                      >
                        <div className="flex items-center gap-2.5">
                          <FriendlyStatusBadge status={run.status} />
                          <span className="font-medium">
                            {FRIENDLY_PIPELINE_LABELS[run.pipeline_name] ||
                              run.pipeline_name}
                          </span>
                        </div>
                        <span className="text-[11px] text-[#8A8780] tabular-nums">
                          {run.started_at.slice(0, 16).replace('T', ' ')}
                        </span>
                      </div>
                    ))}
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
