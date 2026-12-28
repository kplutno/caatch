import { describe, it, expect, vi, beforeEach } from 'vitest';
import { render, screen, waitFor } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import AdminDashboardPage from '../src/app/admin/page';

const MOCK_OVERVIEW = {
  service: {
    status: 'healthy',
    environment: 'dev',
    build_tag: 'local-dev',
    db_dialect: 'cockroachdb',
    cache_entries: { entity_count_cache: 4, connection_count_cache: 2 },
  },
  graph: {
    total_entities: 133981,
    entities_by_type: {
      person: 45851,
      event: 29249,
      publication: 27255,
      organization: 22978,
      place: 8648,
    },
    total_connections: 254105,
    connections_by_label: { MENTIONS: 120100, ATTENDED: 69906 },
    total_sources: 398510,
    total_aliases: 12,
    total_media_outlets: 55,
  },
  media_distribution: {
    total_publications: 27255,
    rated_publications: 14500,
    avg_reliability: 0.84,
    by_leaning: { left: 1200, center_left: 4200, center: 6000, right: 3100 },
  },
  latest_quality: {
    id: 'run-1',
    pipeline_name: 'quality_check',
    status: 'succeeded',
    started_at: '2026-12-28T20:00:00',
    finished_at: '2026-12-28T20:00:02',
    duration_ms: 1420,
    summary: {
      overall_status: 'pass',
      overall_score: 91.5,
      evaluated_at: '2026-12-28T20:00:02Z',
      duration_ms: 1420,
      passed_checks: 11,
      warned_checks: 2,
      failed_checks: 0,
      checks: [
        {
          name: 'golden_links',
          category: 'accuracy',
          status: 'pass',
          weight: 20,
          score: 100,
          summary: '14/14 golden political entity links verified (100.0%)',
          sample_failures: [],
        },
      ],
    },
    error_message: null,
  },
  recent_runs: [
    {
      id: 'run-1',
      pipeline_name: 'quality_check',
      status: 'succeeded',
      started_at: '2026-12-28T20:00:00',
      finished_at: '2026-12-28T20:00:02',
      duration_ms: 1420,
      summary: null,
      error_message: null,
    },
  ],
  observability_links: {
    kibana_dashboard: 'http://localhost:5601',
    cockroach_ui: 'http://localhost:8080',
    api_docs: '/docs',
  },
};

const MOCK_MEDIA = {
  items: [
    {
      domain: 'reuters.com',
      name: 'Reuters',
      aliases_csv: 'reuters',
      country_code: 'GB',
      political_leaning: 'center',
      leaning_score: 0.0,
      reliability_tier: 'high',
      reliability_score: 0.96,
      is_state_media: false,
      human_verified: true,
      notes: 'International wire',
    },
  ],
  total: 1,
};

const MOCK_HITL = {
  taxonomy: [
    {
      stage: 'Media Outlet Political Leaning & Reliability Ratings',
      mode: 'human_in_the_loop',
      reason: 'Editorial line changes over time.',
    },
  ],
  queues: {
    unclassified_media: [
      {
        publisher: 'newportal.pl',
        suggested_domain: 'newportal.pl',
        publication_count: 42,
        sample_url: 'https://newportal.pl/a',
      },
    ],
    missing_top_bios: [
      {
        id: 'p-99',
        name: 'Jan Nowak',
        country_code: 'PL',
        description: null,
        relevance_score: 30.0,
        connection_count: 5,
      },
    ],
    ner_junk_candidates: [
      {
        id: 'p-bad',
        name: 'A Christmas Carol',
        external_id: 'gdelt_person:a_christmas_carol',
        connection_count: 1,
        reason: 'NER artifact',
      },
    ],
    golden_link_gaps: [],
  },
};

describe('AdminDashboardPage', () => {
  beforeEach(() => {
    vi.stubGlobal(
      'fetch',
      vi.fn((url) => {
        if (String(url).includes('/api/admin/overview')) {
          return Promise.resolve({ ok: true, json: () => Promise.resolve(MOCK_OVERVIEW) });
        }
        if (String(url).includes('/api/admin/media-outlets')) {
          return Promise.resolve({ ok: true, json: () => Promise.resolve(MOCK_MEDIA) });
        }
        return Promise.resolve({ ok: true, json: () => Promise.resolve(MOCK_HITL) });
      })
    );
  });

  it('renders observability overview, quality checks, media spectrum, and HITL queue', async () => {
    const user = userEvent.setup();
    render(<AdminDashboardPage />);

    await waitFor(() => {
      expect(screen.getByText('133,981')).toBeInTheDocument();
      expect(screen.getByText('254,105')).toBeInTheDocument();
    });

    // Switch to Quality tab
    await user.click(screen.getByRole('tab', { name: /Data Quality/i }));
    expect(screen.getByText('91.5')).toBeInTheDocument();
    expect(screen.getByText('golden_links')).toBeInTheDocument();

    // Switch to Media tab
    await user.click(screen.getByRole('tab', { name: /Media Reliability/i }));
    expect(screen.getByText('reuters.com')).toBeInTheDocument();

    // Switch to HITL Moderation Queue tab
    await user.click(screen.getByRole('tab', { name: /Human-in-the-Loop/i }));
    expect(screen.getByText('newportal.pl')).toBeInTheDocument();
    expect(screen.getByText(/Jan Nowak/)).toBeInTheDocument();
    expect(screen.getByText('A Christmas Carol')).toBeInTheDocument();
  });
});
