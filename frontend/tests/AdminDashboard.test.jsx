import { describe, it, expect, vi, beforeEach } from 'vitest';
import { render, screen, waitFor } from '@testing-library/react';
import AdminDashboardPage from '../src/app/admin/page';

const MOCK_OVERVIEW = {
  graph: {
    total_entities: 134850,
    entities_by_type: {
      person: 46114,
      event: 29249,
      publication: 27487,
      organization: 22978,
      place: 8648,
    },
    total_connections: 256095,
    total_media_outlets: 57,
  },
  media_distribution: {
    total_publications: 27487,
    rated_publications: 6225,
    avg_reliability: 0.78,
    by_leaning: { left: 900, center_left: 1196, center: 3170, right: 959 },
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
      overall_score: 92.45,
      evaluated_at: '2026-12-28T20:00:02Z',
      duration_ms: 1420,
      passed_checks: 10,
      warned_checks: 3,
      failed_checks: 0,
      checks: [
        {
          name: 'golden_links',
          category: 'accuracy',
          status: 'pass',
          weight: 20,
          score: 100,
          summary: '14/14 key political connections verified',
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
};

const MOCK_MEDIA = {
  items: [
    {
      domain: 'reuters.com',
      name: 'Reuters',
      country_code: 'GB',
      political_leaning: 'center',
      leaning_score: 0.0,
      reliability_tier: 'high',
      reliability_score: 0.96,
      human_verified: true,
      notes: null,
    },
  ],
  total: 1,
};

const MOCK_HITL = {
  queues: {
    unclassified_media: [
      {
        publisher: 'newportal.pl',
        suggested_domain: 'newportal.pl',
        publication_count: 42,
      },
    ],
    missing_top_bios: [
      {
        id: 'p-99',
        name: 'Jan Nowak',
        country_code: 'PL',
        description: null,
        connection_count: 5,
      },
    ],
    ner_junk_candidates: [
      {
        id: 'p-bad',
        name: 'A Christmas Carol',
        connection_count: 1,
        reason: 'Likely article headline fragment',
      },
    ],
    golden_link_gaps: [],
  },
};

function stubAdminFetch(user) {
  vi.stubGlobal(
    'fetch',
    vi.fn((url) => {
      const s = String(url);
      if (s.includes('/api/auth/me')) {
        return Promise.resolve({
          ok: true,
          json: () => Promise.resolve({ user, csrf_token: 'csrf-123' }),
        });
      }
      if (s.includes('/api/admin/overview')) {
        return Promise.resolve({
          ok: true,
          json: () => Promise.resolve(MOCK_OVERVIEW),
        });
      }
      if (s.includes('/api/admin/media-outlets')) {
        return Promise.resolve({
          ok: true,
          json: () => Promise.resolve(MOCK_MEDIA),
        });
      }
      return Promise.resolve({
        ok: true,
        json: () => Promise.resolve(MOCK_HITL),
      });
    })
  );
}

describe('AdminDashboardPage', () => {
  beforeEach(() => {
    vi.restoreAllMocks();
  });

  it('blocks regular non-admin users and guests from viewing admin content', async () => {
    stubAdminFetch({
      id: 2,
      name: 'Regular Member',
      email: 'member@example.com',
      role: 'user',
      is_active: true,
      created_at: '2026-12-28T00:00:00',
    });

    render(<AdminDashboardPage />);

    await waitFor(() => {
      expect(
        screen.getByText(/Admin or moderator access required/i)
      ).toBeInTheDocument();
    });
    expect(screen.queryByText('Key political connections')).not.toBeInTheDocument();
  });

  it('renders non-tech quality checks first, HITL review, media sources, and pipelines last (with zero static filler) for admins', async () => {
    stubAdminFetch({
      id: 1,
      name: 'Caatch Admin',
      email: 'admin@caatch.app',
      role: 'admin',
      is_active: true,
      created_at: '2026-12-28T00:00:00',
    });

    render(<AdminDashboardPage />);

    await waitFor(() => {
      expect(screen.getByText('Key political connections')).toBeInTheDocument();
    });

    // Friendly non-tech labels shown; static filler & ELK observability removed
    expect(screen.queryByText(/Where Human Intervention Is Required/i)).not.toBeInTheDocument();
    expect(screen.queryByText(/Kibana ELK/i)).not.toBeInTheDocument();
    expect(screen.getByText('Needs Human Review')).toBeInTheDocument();
    expect(screen.getByText('Media Sources & Reliability')).toBeInTheDocument();
    expect(screen.getByText('Reuters')).toBeInTheDocument();
    expect(screen.getByText('Pipelines & Evaluations')).toBeInTheDocument();

    // Verify minimalist layout: zero decorative SVG icons on admin dashboard
    expect(document.querySelectorAll('svg').length).toBe(0);

    // Verify section ordering: Data Quality -> Needs Review -> Media -> Pipelines LAST
    const sections = screen.getAllByRole('region');
    expect(sections[0]).toHaveAccessibleName('Data quality checks');
    expect(sections[sections.length - 1]).toHaveAccessibleName(
      'Pipelines and evaluations'
    );
  });
});
