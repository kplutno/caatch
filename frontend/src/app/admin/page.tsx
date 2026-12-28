'use client';

import { useState, useEffect, useCallback } from 'react';
import Link from 'next/link';
import {
  ArrowLeftIcon,
  ArrowPathIcon,
  ArrowTopRightOnSquareIcon,
  CheckCircleIcon,
  ExclamationTriangleIcon,
  ShieldCheckIcon,
  TrashIcon,
  XCircleIcon,
} from '@heroicons/react/24/outline';
import { API_URL } from '../lib/format';

type TabKey = 'overview' | 'quality' | 'media' | 'moderation';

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
  service: {
    status: string;
    environment: string;
    build_tag: string;
    db_dialect: string;
    cache_entries: {
      entity_count_cache: number;
      connection_count_cache: number;
    };
  };
  graph: {
    total_entities: number;
    entities_by_type: Record<string, number>;
    total_connections: number;
    connections_by_label: Record<string, number>;
    total_sources: number;
    total_aliases: number;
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
  observability_links: {
    kibana_dashboard: string;
    cockroach_ui: string;
    api_docs: string;
  };
}

interface MediaOutletItem {
  domain: string;
  name: string;
  aliases_csv: string | null;
  country_code: string | null;
  political_leaning: string;
  leaning_score: number;
  reliability_tier: string;
  reliability_score: number;
  is_state_media: boolean;
  human_verified: boolean;
  notes: string | null;
}

interface HitlResponse {
  taxonomy: { stage: string; mode: string; reason: string }[];
  queues: {
    unclassified_media: {
      publisher: string;
      suggested_domain: string;
      publication_count: number;
      sample_url: string | null;
    }[];
    missing_top_bios: {
      id: string;
      name: string;
      country_code: string | null;
      description: string | null;
      relevance_score: number;
      connection_count: number;
    }[];
    ner_junk_candidates: {
      id: string;
      name: string;
      external_id: string | null;
      connection_count: number;
      reason: string;
    }[];
    golden_link_gaps: string[];
  };
}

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

function StatusBadge({ status }: { status: string }) {
  if (status === 'pass' || status === 'succeeded' || status === 'healthy') {
    return (
      <span className="inline-flex items-center gap-1 px-2 py-0.5 rounded text-[11px] font-semibold bg-emerald-50 text-emerald-700 border border-emerald-200">
        <CheckCircleIcon className="w-3.5 h-3.5" />
        {status.toUpperCase()}
      </span>
    );
  }
  if (status === 'warn' || status === 'running') {
    return (
      <span className="inline-flex items-center gap-1 px-2 py-0.5 rounded text-[11px] font-semibold bg-amber-50 text-amber-800 border border-amber-200">
        <ExclamationTriangleIcon className="w-3.5 h-3.5" />
        {status.toUpperCase()}
      </span>
    );
  }
  return (
    <span className="inline-flex items-center gap-1 px-2 py-0.5 rounded text-[11px] font-semibold bg-red-50 text-red-700 border border-red-200">
      <XCircleIcon className="w-3.5 h-3.5" />
      {status.toUpperCase()}
    </span>
  );
}

export default function AdminDashboardPage() {
  const [activeTab, setActiveTab] = useState<TabKey>('overview');
  const [overview, setOverview] = useState<AdminOverview | null>(null);
  const [outlets, setOutlets] = useState<MediaOutletItem[]>([]);
  const [hitl, setHitl] = useState<HitlResponse | null>(null);

  const [isLoading, setIsLoading] = useState(true);
  const [error, setError] = useState<string | null>(null);
  const [notice, setNotice] = useState<string | null>(null);
  const [busyAction, setBusyAction] = useState<string | null>(null);

  // Media outlet moderator form state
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

  const fetchAllData = useCallback(async () => {
    const [ovRes, mediaRes, hitlRes] = await Promise.all([
      fetch(`${API_URL}/api/admin/overview`),
      fetch(`${API_URL}/api/admin/media-outlets`),
      fetch(`${API_URL}/api/admin/hitl-queue`),
    ]);
    if (!ovRes.ok || !mediaRes.ok || !hitlRes.ok) {
      throw new Error('Unable to load dashboard data right now.');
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

  const loadAll = useCallback(async () => {
    try {
      const data = await fetchAllData();
      setOverview(data.overview);
      setOutlets(data.outlets);
      setHitl(data.hitl);
      setError(null);
    } catch {
      setError('Unable to load admin & observability data right now.');
    } finally {
      setIsLoading(false);
    }
  }, [fetchAllData]);

  useEffect(() => {
    let cancelled = false;
    fetchAllData()
      .then((data) => {
        if (cancelled) return;
        setOverview(data.overview);
        setOutlets(data.outlets);
        setHitl(data.hitl);
        setError(null);
      })
      .catch(() => {
        if (!cancelled) {
          setError('Unable to load admin & observability data right now.');
        }
      })
      .finally(() => {
        if (!cancelled) {
          setIsLoading(false);
        }
      });
    return () => {
      cancelled = true;
    };
  }, [fetchAllData]);

  const runAction = async (
    label: string,
    url: string,
    method: 'POST' | 'PUT' | 'PATCH' | 'DELETE' = 'POST',
    body?: unknown
  ) => {
    setBusyAction(label);
    setNotice(null);
    setError(null);
    try {
      const res = await fetch(`${API_URL}${url}`, {
        method,
        headers: body ? { 'Content-Type': 'application/json' } : undefined,
        body: body ? JSON.stringify(body) : undefined,
      });
      if (!res.ok) {
        throw new Error(`${label} failed (HTTP ${res.status})`);
      }
      setNotice(`${label} completed.`);
      await loadAll();
    } catch (err: unknown) {
      setError(
        err instanceof Error ? err.message : `Unable to execute ${label}.`
      );
    } finally {
      setBusyAction(null);
    }
  };

  const handleSaveMediaOutlet = async (e: React.FormEvent) => {
    e.preventDefault();
    if (!mediaDomain.trim()) return;
    await runAction('Save media outlet', '/api/admin/media-outlets', 'PUT', {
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
    await runAction(
      'Save biography',
      `/api/admin/entities/${entityId}`,
      'PATCH',
      { description: desc }
    );
  };

  const handlePurgeEntity = async (entityId: string, name: string) => {
    await runAction(
      `Purge "${name}"`,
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

  return (
    <div className="min-h-screen bg-[#F7F6F3] text-[#141413] flex flex-col">
      {/* Header */}
      <header className="sticky top-0 z-20 h-12 border-b border-[#E5E3DD] bg-white/95 backdrop-blur-md">
        <div className="w-full max-w-5xl h-full mx-auto px-4 sm:px-6 flex items-center justify-between gap-4">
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
              <span>Observability & Moderator Console</span>
            </h1>
          </div>

          <button
            type="button"
            onClick={() => loadAll()}
            disabled={busyAction !== null}
            className="inline-flex items-center gap-1.5 h-7 px-2.5 rounded border border-[#E5E3DD] bg-white hover:bg-[#F3F2EE] text-xs font-medium text-[#141413] cursor-pointer"
          >
            <ArrowPathIcon
              className={`w-3.5 h-3.5 ${busyAction ? 'animate-spin' : ''}`}
            />
            <span>Refresh</span>
          </button>
        </div>
      </header>

      <main className="flex-1 w-full max-w-5xl mx-auto px-4 sm:px-6 py-5 space-y-5">
        {/* Tabs */}
        <nav
          role="tablist"
          aria-label="Admin sections"
          className="flex flex-wrap items-center gap-1.5 border-b border-[#E5E3DD] pb-3"
        >
          {(
            [
              ['overview', 'Overview & Pipelines'],
              ['quality', 'Data Quality (13 Checks)'],
              ['media', 'Media Reliability & Leaning'],
              ['moderation', 'Human-in-the-Loop Queue'],
            ] as [TabKey, string][]
          ).map(([key, label]) => (
            <button
              key={key}
              role="tab"
              type="button"
              aria-selected={activeTab === key}
              onClick={() => setActiveTab(key)}
              className={`h-8 px-3 rounded-md text-xs font-semibold border transition-colors cursor-pointer ${
                activeTab === key
                  ? 'bg-[#141413] text-white border-[#141413]'
                  : 'bg-white text-[#5E5C57] border-[#E5E3DD] hover:text-[#141413]'
              }`}
            >
              {label}
            </button>
          ))}
        </nav>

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

        {isLoading ? (
          <div className="rounded-lg border border-[#E5E3DD] bg-white p-8 text-center text-xs text-[#6B6965]">
            Loading observability metrics...
          </div>
        ) : overview ? (
          <>
            {/* TAB 1: OVERVIEW & OBSERVABILITY */}
            {activeTab === 'overview' && (
              <div className="space-y-5">
                {/* System Health + External Observability Links */}
                <section className="rounded-lg border border-[#E5E3DD] bg-white p-4 flex flex-wrap items-center justify-between gap-4">
                  <div className="space-y-1">
                    <div className="flex items-center gap-2">
                      <StatusBadge status={overview.service.status} />
                      <span className="text-xs font-semibold">
                        env: {overview.service.environment}
                      </span>
                      <span className="text-xs text-[#6B6965]">
                        db: {overview.service.db_dialect}
                      </span>
                      <span className="text-xs text-[#6B6965]">
                        cache: {overview.service.cache_entries.entity_count_cache}{' '}
                        entity /{' '}
                        {overview.service.cache_entries.connection_count_cache}{' '}
                        link keys
                      </span>
                    </div>
                    <p className="text-[11px] text-[#8A8780]">
                      Build {overview.service.build_tag}
                    </p>
                  </div>

                  <div className="flex flex-wrap items-center gap-2">
                    <a
                      href={overview.observability_links.kibana_dashboard}
                      target="_blank"
                      rel="noopener noreferrer"
                      className="inline-flex items-center gap-1 h-7 px-2.5 rounded border border-[#E5E3DD] bg-[#FAF9F7] hover:bg-[#F3F2EE] text-xs font-medium"
                    >
                      <span>Kibana ELK</span>
                      <ArrowTopRightOnSquareIcon className="w-3 h-3" />
                    </a>
                    <a
                      href={overview.observability_links.cockroach_ui}
                      target="_blank"
                      rel="noopener noreferrer"
                      className="inline-flex items-center gap-1 h-7 px-2.5 rounded border border-[#E5E3DD] bg-[#FAF9F7] hover:bg-[#F3F2EE] text-xs font-medium"
                    >
                      <span>CockroachDB UI</span>
                      <ArrowTopRightOnSquareIcon className="w-3 h-3" />
                    </a>
                  </div>
                </section>

                {/* Graph Inventory Cards */}
                <section className="grid grid-cols-2 sm:grid-cols-4 gap-3">
                  {[
                    ['Entities', overview.graph.total_entities],
                    ['People', overview.graph.entities_by_type.person || 0],
                    ['Events', overview.graph.entities_by_type.event || 0],
                    [
                      'Publications',
                      overview.graph.entities_by_type.publication || 0,
                    ],
                    ['Connections', overview.graph.total_connections],
                    ['Sources', overview.graph.total_sources],
                    ['Media Outlets', overview.graph.total_media_outlets],
                    ['Dedup Aliases', overview.graph.total_aliases],
                  ].map(([label, val]) => (
                    <div
                      key={String(label)}
                      className="rounded-lg border border-[#E5E3DD] bg-white px-3.5 py-3"
                    >
                      <div className="text-[11px] font-medium text-[#6B6965]">
                        {label}
                      </div>
                      <div className="text-lg font-bold tabular-nums mt-0.5">
                        {Number(val).toLocaleString()}
                      </div>
                    </div>
                  ))}
                </section>

                {/* One-Click Pipeline Triggers */}
                <section className="rounded-lg border border-[#E5E3DD] bg-white p-4 space-y-3">
                  <h2 className="text-xs font-bold uppercase tracking-wider text-[#6B6965]">
                    Pipeline Controls
                  </h2>
                  <div className="flex flex-wrap gap-2">
                    <button
                      type="button"
                      disabled={busyAction !== null}
                      onClick={() =>
                        runAction(
                          '13-Check Quality Evaluation',
                          '/api/system/quality-check'
                        )
                      }
                      className="h-8 px-3 rounded-md bg-[#E54D2E] hover:bg-[#CF3E21] disabled:opacity-50 text-white text-xs font-semibold cursor-pointer"
                    >
                      Run Quality Evaluation
                    </button>
                    <button
                      type="button"
                      disabled={busyAction !== null}
                      onClick={() =>
                        runAction(
                          'Media Outlet Seed & Enrichment',
                          '/api/admin/media-outlets/seed'
                        )
                      }
                      className="h-8 px-3 rounded-md bg-[#141413] hover:bg-[#2E2D2A] disabled:opacity-50 text-white text-xs font-semibold cursor-pointer"
                    >
                      Seed & Apply Media Ratings
                    </button>
                    <button
                      type="button"
                      disabled={busyAction !== null}
                      onClick={() =>
                        runAction(
                          'Async Deduplication Job',
                          '/api/system/jobs/deduplicate?max_merges=1000'
                        )
                      }
                      className="h-8 px-3 rounded-md border border-[#D8D5CD] bg-white hover:bg-[#F3F2EE] disabled:opacity-50 text-xs font-semibold cursor-pointer"
                    >
                      Launch Dedup Job
                    </button>
                    <button
                      type="button"
                      disabled={busyAction !== null}
                      onClick={() =>
                        runAction(
                          'Async Weight Refresh Job',
                          '/api/system/jobs/refresh_weights'
                        )
                      }
                      className="h-8 px-3 rounded-md border border-[#D8D5CD] bg-white hover:bg-[#F3F2EE] disabled:opacity-50 text-xs font-semibold cursor-pointer"
                    >
                      Launch Weight Refresh
                    </button>
                    <button
                      type="button"
                      disabled={busyAction !== null}
                      onClick={() =>
                        runAction(
                          'Async Bio Enrichment Job',
                          '/api/system/jobs/enrich_descriptions?limit=300'
                        )
                      }
                      className="h-8 px-3 rounded-md border border-[#D8D5CD] bg-white hover:bg-[#F3F2EE] disabled:opacity-50 text-xs font-semibold cursor-pointer"
                    >
                      Launch Bio Enrichment
                    </button>
                  </div>
                </section>

                {/* Recent Pipeline Runs */}
                <section className="rounded-lg border border-[#E5E3DD] bg-white overflow-hidden">
                  <div className="px-4 py-3 border-b border-[#EFECE6]">
                    <h2 className="text-xs font-bold uppercase tracking-wider text-[#6B6965]">
                      Recent Pipeline Runs
                    </h2>
                  </div>
                  {overview.recent_runs.length === 0 ? (
                    <p className="p-4 text-xs text-[#6B6965]">
                      No pipeline runs recorded yet.
                    </p>
                  ) : (
                    <div className="overflow-x-auto">
                      <table className="w-full text-left text-xs">
                        <thead className="bg-[#FAF9F7] text-[11px] text-[#6B6965] border-b border-[#EFECE6]">
                          <tr>
                            <th className="px-4 py-2 font-semibold">Pipeline</th>
                            <th className="px-4 py-2 font-semibold">Status</th>
                            <th className="px-4 py-2 font-semibold">Duration</th>
                            <th className="px-4 py-2 font-semibold">Started</th>
                            <th className="px-4 py-2 font-semibold">Error</th>
                          </tr>
                        </thead>
                        <tbody className="divide-y divide-[#EFECE6]">
                          {overview.recent_runs.map((run) => (
                            <tr key={run.id}>
                              <td className="px-4 py-2 font-mono font-medium">
                                {run.pipeline_name}
                              </td>
                              <td className="px-4 py-2">
                                <StatusBadge status={run.status} />
                              </td>
                              <td className="px-4 py-2 tabular-nums text-[#5E5C57]">
                                {run.duration_ms != null
                                  ? `${run.duration_ms.toFixed(0)} ms`
                                  : '—'}
                              </td>
                              <td className="px-4 py-2 tabular-nums text-[#6B6965]">
                                {run.started_at.slice(0, 19).replace('T', ' ')}
                              </td>
                              <td className="px-4 py-2 text-red-700 truncate max-w-[260px]">
                                {run.error_message || '—'}
                              </td>
                            </tr>
                          ))}
                        </tbody>
                      </table>
                    </div>
                  )}
                </section>
              </div>
            )}

            {/* TAB 2: DATA & LINK QUALITY (13 CHECKS) */}
            {activeTab === 'quality' && (
              <div className="space-y-4">
                <section className="rounded-lg border border-[#E5E3DD] bg-white p-4 flex flex-wrap items-center justify-between gap-4">
                  {latestQuality ? (
                    <div className="space-y-1">
                      <div className="flex items-center gap-2.5">
                        <span className="text-2xl font-bold tabular-nums">
                          {latestQuality.overall_score.toFixed(1)}
                          <span className="text-sm font-normal text-[#8A8780]">
                            /100
                          </span>
                        </span>
                        <StatusBadge status={latestQuality.overall_status} />
                      </div>
                      <p className="text-xs text-[#6B6965]">
                        {latestQuality.passed_checks} passed ·{' '}
                        {latestQuality.warned_checks} warnings ·{' '}
                        {latestQuality.failed_checks} failed · evaluated in{' '}
                        {latestQuality.duration_ms.toFixed(0)} ms
                      </p>
                    </div>
                  ) : (
                    <p className="text-xs text-[#6B6965]">
                      No quality report yet. Run the 13-check evaluation to score
                      the live graph.
                    </p>
                  )}

                  <button
                    type="button"
                    disabled={busyAction !== null}
                    onClick={() =>
                      runAction(
                        '13-Check Quality Evaluation',
                        '/api/system/quality-check'
                      )
                    }
                    className="h-8 px-3 rounded-md bg-[#E54D2E] hover:bg-[#CF3E21] disabled:opacity-50 text-white text-xs font-semibold cursor-pointer"
                  >
                    Run Quality Check Now
                  </button>
                </section>

                {latestQuality?.checks && (
                  <div className="rounded-lg border border-[#E5E3DD] bg-white divide-y divide-[#EFECE6]">
                    {latestQuality.checks.map((chk) => (
                      <div key={chk.name} className="p-4 space-y-1.5">
                        <div className="flex items-center justify-between gap-3">
                          <div className="flex items-center gap-2">
                            <StatusBadge status={chk.status} />
                            <span className="text-xs font-bold font-mono">
                              {chk.name}
                            </span>
                            <span className="text-[11px] text-[#8A8780]">
                              ({chk.category}, wt {chk.weight})
                            </span>
                          </div>
                          <span className="text-xs font-bold tabular-nums">
                            {chk.score.toFixed(1)}/100
                          </span>
                        </div>
                        <p className="text-xs text-[#5E5C57]">{chk.summary}</p>
                        {chk.sample_failures.length > 0 && (
                          <ul className="mt-1 pl-4 list-disc text-[11px] text-[#A82B13] space-y-0.5">
                            {chk.sample_failures.slice(0, 8).map((f, idx) => (
                              <li key={idx}>{f}</li>
                            ))}
                          </ul>
                        )}
                      </div>
                    ))}
                  </div>
                )}
              </div>
            )}

            {/* TAB 3: MEDIA RELIABILITY & POLITICAL LEANING */}
            {activeTab === 'media' && (
              <div className="space-y-4">
                {/* Ideological Spectrum Distribution */}
                <section className="rounded-lg border border-[#E5E3DD] bg-white p-4 space-y-3">
                  <div className="flex flex-wrap items-center justify-between gap-2">
                    <div>
                      <h2 className="text-xs font-bold uppercase tracking-wider text-[#6B6965]">
                        Publication Ideological Spectrum & Reliability
                      </h2>
                      <p className="text-xs text-[#5E5C57] mt-0.5">
                        {overview.media_distribution.rated_publications.toLocaleString()}{' '}
                        /{' '}
                        {overview.media_distribution.total_publications.toLocaleString()}{' '}
                        publications rated · avg factual reliability{' '}
                        {(
                          overview.media_distribution.avg_reliability * 100
                        ).toFixed(0)}
                        %
                      </p>
                    </div>
                    <button
                      type="button"
                      disabled={busyAction !== null}
                      onClick={() =>
                        runAction(
                          'Media Outlet Seed & Enrichment',
                          '/api/admin/media-outlets/seed'
                        )
                      }
                      className="h-7 px-3 rounded bg-[#141413] text-white text-xs font-semibold cursor-pointer"
                    >
                      Seed & Re-tag Publications
                    </button>
                  </div>

                  {/* 3-pole stacked bar */}
                  <div className="h-3 w-full rounded-full overflow-hidden flex bg-[#EFECE6]">
                    <div
                      style={{
                        width: `${(leftTotal / ratedSpectrumTotal) * 100}%`,
                      }}
                      className="bg-blue-500"
                      title={`Left / Center-Left: ${leftTotal}`}
                    />
                    <div
                      style={{
                        width: `${(centerTotal / ratedSpectrumTotal) * 100}%`,
                      }}
                      className="bg-stone-500"
                      title={`Center: ${centerTotal}`}
                    />
                    <div
                      style={{
                        width: `${(rightTotal / ratedSpectrumTotal) * 100}%`,
                      }}
                      className="bg-red-500"
                      title={`Right / Center-Right: ${rightTotal}`}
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
                </section>

                {/* Moderator Media Rating Form */}
                <form
                  onSubmit={handleSaveMediaOutlet}
                  className="rounded-lg border border-[#E5E3DD] bg-white p-4 space-y-3"
                >
                  <h2 className="text-xs font-bold uppercase tracking-wider text-[#6B6965]">
                    Classify or Override Media Outlet (Moderator Verified)
                  </h2>
                  <div className="grid grid-cols-1 sm:grid-cols-3 gap-2.5">
                    <input
                      type="text"
                      required
                      value={mediaDomain}
                      onChange={(e) => setMediaDomain(e.target.value)}
                      placeholder="Domain (e.g. onet.pl)"
                      className="h-8 px-2.5 rounded border border-[#E5E3DD] text-xs"
                    />
                    <input
                      type="text"
                      value={mediaName}
                      onChange={(e) => setMediaName(e.target.value)}
                      placeholder="Outlet Name (e.g. Onet)"
                      className="h-8 px-2.5 rounded border border-[#E5E3DD] text-xs"
                    />
                    <input
                      type="text"
                      maxLength={2}
                      value={mediaCountry}
                      onChange={(e) => setMediaCountry(e.target.value)}
                      placeholder="Country ISO-2 (e.g. PL)"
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
                      <option value="high">High Reliability</option>
                      <option value="medium">Medium Reliability</option>
                      <option value="low">Low Reliability</option>
                      <option value="unrated">Unrated</option>
                    </select>
                    <input
                      type="number"
                      step="0.05"
                      min="0"
                      max="1"
                      value={mediaReliability}
                      onChange={(e) => setMediaReliability(e.target.value)}
                      placeholder="Reliability 0.0-1.0"
                      className="h-8 px-2.5 rounded border border-[#E5E3DD] text-xs"
                    />
                  </div>
                  <div className="flex flex-wrap items-center gap-2">
                    <input
                      type="text"
                      value={mediaNotes}
                      onChange={(e) => setMediaNotes(e.target.value)}
                      placeholder="Editorial notes / methodology reference"
                      className="flex-1 min-w-[200px] h-8 px-2.5 rounded border border-[#E5E3DD] text-xs"
                    />
                    <button
                      type="submit"
                      disabled={busyAction !== null}
                      className="h-8 px-4 rounded bg-[#E54D2E] hover:bg-[#CF3E21] text-white text-xs font-semibold cursor-pointer"
                    >
                      Save Verified Rating
                    </button>
                  </div>
                </form>

                {/* Outlet Registry Table */}
                <section className="rounded-lg border border-[#E5E3DD] bg-white overflow-hidden">
                  <div className="px-4 py-3 border-b border-[#EFECE6] flex items-center justify-between gap-3">
                    <h2 className="text-xs font-bold uppercase tracking-wider text-[#6B6965]">
                      Media Registry ({filteredOutlets.length})
                    </h2>
                    <input
                      type="text"
                      value={mediaSearch}
                      onChange={(e) => setMediaSearch(e.target.value)}
                      placeholder="Filter domain or outlet..."
                      className="h-7 px-2.5 rounded border border-[#E5E3DD] text-xs w-56"
                    />
                  </div>
                  <div className="overflow-x-auto max-h-[420px]">
                    <table className="w-full text-left text-xs">
                      <thead className="bg-[#FAF9F7] text-[11px] text-[#6B6965] border-b border-[#EFECE6] sticky top-0">
                        <tr>
                          <th className="px-4 py-2">Domain</th>
                          <th className="px-4 py-2">Name</th>
                          <th className="px-4 py-2">Country</th>
                          <th className="px-4 py-2">Leaning</th>
                          <th className="px-4 py-2">Reliability</th>
                          <th className="px-4 py-2">Status</th>
                        </tr>
                      </thead>
                      <tbody className="divide-y divide-[#EFECE6]">
                        {filteredOutlets.map((o) => (
                          <tr key={o.domain}>
                            <td className="px-4 py-2 font-mono">{o.domain}</td>
                            <td className="px-4 py-2 font-medium">{o.name}</td>
                            <td className="px-4 py-2 text-[#6B6965]">
                              {o.country_code || '—'}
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
                              {(o.reliability_score * 100).toFixed(0)}% (
                              {o.reliability_tier})
                            </td>
                            <td className="px-4 py-2 text-[11px]">
                              {o.human_verified ? (
                                <span className="text-emerald-700 font-semibold">
                                  Moderator verified
                                </span>
                              ) : (
                                <span className="text-[#8A8780]">Starter</span>
                              )}
                            </td>
                          </tr>
                        ))}
                      </tbody>
                    </table>
                  </div>
                </section>
              </div>
            )}

            {/* TAB 4: HUMAN-IN-THE-LOOP (HITL) MODERATION QUEUE */}
            {activeTab === 'moderation' && hitl && (
              <div className="space-y-5">
                {/* Automation vs Human-in-the-Loop Taxonomy */}
                <section className="rounded-lg border border-[#E5E3DD] bg-white p-4 space-y-2.5">
                  <h2 className="text-xs font-bold uppercase tracking-wider text-[#6B6965]">
                    Where Human Intervention Is Required
                  </h2>
                  <div className="divide-y divide-[#EFECE6]">
                    {hitl.taxonomy.map((item) => (
                      <div
                        key={item.stage}
                        className="py-2 flex flex-col sm:flex-row sm:items-center justify-between gap-2 text-xs"
                      >
                        <div>
                          <div className="font-semibold text-[#141413]">
                            {item.stage}
                          </div>
                          <div className="text-[11px] text-[#6B6965]">
                            {item.reason}
                          </div>
                        </div>
                        <span
                          className={`inline-flex self-start sm:self-center shrink-0 px-2 py-0.5 rounded text-[11px] font-semibold border ${
                            item.mode === 'human_in_the_loop'
                              ? 'bg-[#FFF5F2] text-[#A82B13] border-[#F2C6BC]'
                              : 'bg-emerald-50 text-emerald-700 border-emerald-200'
                          }`}
                        >
                          {item.mode === 'human_in_the_loop'
                            ? 'Human Review'
                            : 'Automated'}
                        </span>
                      </div>
                    ))}
                  </div>
                </section>

                {/* Queue 1: Unclassified Media Domains */}
                <section className="rounded-lg border border-[#E5E3DD] bg-white p-4 space-y-2.5">
                  <h2 className="text-xs font-bold uppercase tracking-wider text-[#6B6965]">
                    1. Unclassified Top Media Domains (
                    {hitl.queues.unclassified_media.length})
                  </h2>
                  {hitl.queues.unclassified_media.length === 0 ? (
                    <p className="text-xs text-[#6B6965]">
                      All top publication domains are classified.
                    </p>
                  ) : (
                    <div className="divide-y divide-[#EFECE6]">
                      {hitl.queues.unclassified_media.map((u) => (
                        <div
                          key={u.publisher}
                          className="py-2 flex items-center justify-between gap-3 text-xs"
                        >
                          <div className="min-w-0">
                            <span className="font-semibold">{u.publisher}</span>{' '}
                            <span className="text-[#8A8780] font-mono text-[11px]">
                              ({u.suggested_domain})
                            </span>
                            <span className="ml-2 text-[11px] text-[#6B6965] tabular-nums">
                              {u.publication_count} articles
                            </span>
                          </div>
                          <button
                            type="button"
                            onClick={() => {
                              setMediaDomain(u.suggested_domain);
                              setMediaName(u.publisher);
                              setActiveTab('media');
                            }}
                            className="h-7 px-2.5 rounded border border-[#D8D5CD] bg-white hover:bg-[#F3F2EE] text-[11px] font-semibold cursor-pointer shrink-0"
                          >
                            Classify
                          </button>
                        </div>
                      ))}
                    </div>
                  )}
                </section>

                {/* Queue 2: Top People Missing Biographies */}
                <section className="rounded-lg border border-[#E5E3DD] bg-white p-4 space-y-2.5">
                  <h2 className="text-xs font-bold uppercase tracking-wider text-[#6B6965]">
                    2. Top People Needing Biography Curation (
                    {hitl.queues.missing_top_bios.length})
                  </h2>
                  {hitl.queues.missing_top_bios.length === 0 ? (
                    <p className="text-xs text-[#6B6965]">
                      All top people have curated biographies.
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
                              score {p.relevance_score.toFixed(1)} ·{' '}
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
                              placeholder="Enter verified concise biography..."
                              className="flex-1 h-7 px-2.5 rounded border border-[#E5E3DD] text-xs"
                            />
                            <button
                              type="button"
                              disabled={busyAction !== null}
                              onClick={() => handleSaveBio(p.id)}
                              className="h-7 px-3 rounded bg-[#141413] text-white text-[11px] font-semibold cursor-pointer shrink-0"
                            >
                              Save (Manual Lock)
                            </button>
                          </div>
                        </div>
                      ))}
                    </div>
                  )}
                </section>

                {/* Queue 3: Suspicious NER Person Entries */}
                <section className="rounded-lg border border-[#E5E3DD] bg-white p-4 space-y-2.5">
                  <h2 className="text-xs font-bold uppercase tracking-wider text-[#6B6965]">
                    3. Suspicious NER Person Candidates (
                    {hitl.queues.ner_junk_candidates.length})
                  </h2>
                  {hitl.queues.ner_junk_candidates.length === 0 ? (
                    <p className="text-xs text-[#6B6965]">
                      No suspicious NER person candidates detected.
                    </p>
                  ) : (
                    <div className="divide-y divide-[#EFECE6]">
                      {hitl.queues.ner_junk_candidates.map((j) => (
                        <div
                          key={j.id}
                          className="py-2 flex items-center justify-between gap-3 text-xs"
                        >
                          <div>
                            <span className="font-semibold">{j.name}</span>
                            <span className="ml-2 text-[11px] text-[#8A8780]">
                              {j.reason} · {j.connection_count} links
                            </span>
                          </div>
                          <button
                            type="button"
                            disabled={busyAction !== null}
                            onClick={() => handlePurgeEntity(j.id, j.name)}
                            className="inline-flex items-center gap-1 h-7 px-2.5 rounded border border-red-200 bg-red-50 hover:bg-red-100 text-red-700 text-[11px] font-semibold cursor-pointer shrink-0"
                          >
                            <TrashIcon className="w-3.5 h-3.5" />
                            <span>Purge</span>
                          </button>
                        </div>
                      ))}
                    </div>
                  )}
                </section>
              </div>
            )}
          </>
        ) : null}
      </main>
    </div>
  );
}
