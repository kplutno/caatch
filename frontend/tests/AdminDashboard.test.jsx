import { describe, it, expect, vi, beforeEach } from 'vitest';
import { render, screen, waitFor, within } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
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
    visible_publications: 6225,
    hidden_publications: 21262,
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
      passed_checks: 13,
      warned_checks: 0,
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
  recent_runs: [],
};

const MOCK_MISSING_BIOS_P1 = {
  items: [
    {
      id: 'p-top',
      name: 'Jan Nowak',
      country_code: 'PL',
      description: null,
      connection_count: 240,
      relevance_score: 88.2,
    },
  ],
  page: 1,
  page_size: 8,
  has_more: true,
  total: null,
  total_pages: null,
};

const MOCK_MISSING_BIOS_P2 = {
  items: [
    {
      id: 'p-second',
      name: 'Anna Kowalska',
      country_code: 'PL',
      description: null,
      connection_count: 15,
      relevance_score: 21.0,
    },
  ],
  page: 2,
  page_size: 8,
  has_more: false,
  total: null,
  total_pages: null,
};

const MOCK_DUPLICATES = {
  items: [
    {
      id: 'dup-1',
      status: 'pending',
      similarity_score: 0.91,
      description_similarity: 0.93,
      name_similarity: 0.88,
      shared_neighbors: 4,
      reasons: ['Description embedding 93%', 'Name similarity 88%', '4 shared links'],
      person_a: {
        id: 'pa-1',
        name: 'Radosław Sikorski',
        country_code: 'PL',
        description: 'Polish Foreign Minister and diplomat.',
        connection_count: 140,
      },
      person_b: {
        id: 'pb-1',
        name: 'Radek Sikorski',
        country_code: 'PL',
        description: 'Minister of Foreign Affairs of Poland.',
        connection_count: 12,
      },
      created_at: '2026-12-29T12:00:00',
    },
  ],
  total: 1,
  page: 1,
  page_size: 6,
  total_pages: 1,
};

const MOCK_MEDIA_P1 = {
  items: [
    {
      domain: 'reuters.com',
      name: 'Reuters',
      country_code: 'GB',
      political_leaning: 'center',
      leaning_score: 0.0,
      reliability_tier: 'high',
      reliability_score: 0.96,
      is_visible: true,
      is_filtered_out: false,
      visibility_reason: 'Visible: rated high reliability and approved by a moderator.',
      publication_count: 420,
      human_verified: true,
      notes: null,
    },
    {
      domain: 'newblog.pl',
      name: 'New Blog PL',
      country_code: 'PL',
      political_leaning: 'unknown',
      leaning_score: 0.0,
      reliability_tier: 'unrated',
      reliability_score: 0.5,
      is_visible: false,
      is_filtered_out: true,
      visibility_reason:
        'Filtered out: unrated source (hidden by default until enabled or rated). Articles are still ingested and weighted.',
      publication_count: 85,
      human_verified: false,
      notes: null,
    },
  ],
  counts: { all: 20, unrated: 12, visible: 7, filtered: 13 },
  total: 20,
  page: 1,
  page_size: 15,
  total_pages: 2,
};

const MOCK_MEDIA_P2 = {
  items: [
    {
      domain: 'onet.pl',
      name: 'Onet',
      country_code: 'PL',
      political_leaning: 'center_left',
      leaning_score: -0.3,
      reliability_tier: 'high',
      reliability_score: 0.85,
      is_filtered_out: false,
      publication_count: 310,
      human_verified: true,
      notes: null,
    },
  ],
  counts: { all: 20, unrated: 12, visible: 7, filtered: 13 },
  total: 20,
  page: 2,
  page_size: 15,
  total_pages: 2,
};

const MOCK_PIPELINE_CATALOG = {
  items: [
    {
      pipeline_name: 'quality_check',
      label: 'Data quality check',
      description: 'Runs all 13 automated quality checks.',
      schedule: 'Daily 05:45 UTC',
      k8s_cronjob: 'caatch-quality-check',
      execution_mode: 'k8s_cronjob',
      trigger_endpoint: null,
      trigger_method: 'POST',
      total_runs: 6,
      latest_run: {
        id: 'run-fail-1',
        pipeline_name: 'quality_check',
        status: 'failed',
        started_at: '2026-12-29T14:00:00',
        finished_at: '2026-12-29T14:00:02',
        duration_ms: 2100,
        summary: null,
        error_message: 'RuntimeError: database timeout',
        error_traceback: 'Traceback (most recent call last):\nRuntimeError: database timeout',
        kibana_logs_url:
          'http://localhost:5601/app/discover#/?_a=(dataViewId:caatch-logs-dev,query:run-fail-1)',
      },
    },
    {
      pipeline_name: 'deduplicate',
      label: 'Automatic duplicate cleanup',
      description: 'Safely merges high-confidence duplicates.',
      schedule: 'Daily 04:15 UTC',
      k8s_cronjob: 'caatch-dedup',
      execution_mode: 'k8s_cronjob',
      trigger_endpoint: null,
      trigger_method: 'POST',
      total_runs: 2,
      latest_run: {
        id: 'run-ok-2',
        pipeline_name: 'deduplicate',
        status: 'succeeded',
        started_at: '2026-12-29T04:15:00',
        finished_at: '2026-12-29T04:15:10',
        duration_ms: 10000,
        summary: null,
        error_message: null,
        error_traceback: null,
        kibana_logs_url: 'http://localhost:5601/app/discover#/?_a=(query:run-ok-2)',
      },
    },
  ],
};

const MOCK_QC_LAST_5_RUNS = {
  pipeline_name: 'quality_check',
  items: [
    MOCK_PIPELINE_CATALOG.items[0].latest_run,
    {
      id: 'run-ok-prev',
      pipeline_name: 'quality_check',
      status: 'succeeded',
      started_at: '2026-12-28T20:00:00',
      finished_at: '2026-12-28T20:00:01',
      duration_ms: 1120,
      summary: null,
      error_message: null,
      error_traceback: null,
      kibana_logs_url: 'http://localhost:5601/app/discover#/?_a=(query:run-ok-prev)',
    },
  ],
};

function stubAdminFetch(user) {
  const fetchMock = vi.fn((url) => {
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
    if (s.includes('/api/admin/missing-bios')) {
      return Promise.resolve({
        ok: true,
        json: () =>
          Promise.resolve(
            s.includes('page=2') ? MOCK_MISSING_BIOS_P2 : MOCK_MISSING_BIOS_P1
          ),
      });
    }
    if (s.includes('/api/admin/duplicate-people')) {
      return Promise.resolve({
        ok: true,
        json: () => Promise.resolve(MOCK_DUPLICATES),
      });
    }
    if (s.includes('/api/admin/media-outlets')) {
      return Promise.resolve({
        ok: true,
        json: () =>
          Promise.resolve(s.includes('page=2') ? MOCK_MEDIA_P2 : MOCK_MEDIA_P1),
      });
    }
    if (s.includes('/api/system/pipelines/catalog')) {
      return Promise.resolve({
        ok: true,
        json: () => Promise.resolve(MOCK_PIPELINE_CATALOG),
      });
    }
    if (s.includes('/api/system/pipelines/quality_check/runs')) {
      return Promise.resolve({
        ok: true,
        json: () => Promise.resolve(MOCK_QC_LAST_5_RUNS),
      });
    }
    return Promise.resolve({
      ok: true,
      json: () => Promise.resolve({ status: 'ok' }),
    });
  });
  vi.stubGlobal('fetch', fetchMock);
  return fetchMock;
}

describe('AdminDashboardPage', () => {
  beforeEach(() => {
    vi.restoreAllMocks();
    window.history.replaceState({}, '', '/admin');
  });

  it('blocks regular non-admin users from viewing admin content', async () => {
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
    expect(screen.queryByRole('tablist')).not.toBeInTheDocument();
  });

  it('renders clean Human Feedback (no form/recent list, fast missing bios, duplicate review, media filtering) and on-demand Pipeline tiles with Kibana log links and zero SVG icons', async () => {
    const user = userEvent.setup();
    const fetchMock = stubAdminFetch({
      id: 1,
      name: 'Caatch Admin',
      email: 'admin@example.com',
      role: 'admin',
      is_active: true,
      created_at: '2026-12-28T00:00:00',
    });

    render(<AdminDashboardPage />);

    // Tab 1: Data Health loads ONLY /api/admin/overview on mount (lazy tabs!)
    await waitFor(() => {
      expect(screen.getByText('Key political connections')).toBeInTheDocument();
    });
    expect(
      fetchMock.mock.calls.some(([u]) => String(u).includes('/api/admin/missing-bios'))
    ).toBe(false);
    expect(
      fetchMock.mock.calls.some(([u]) => String(u).includes('/api/system/pipelines/catalog'))
    ).toBe(false);
    expect(document.querySelectorAll('svg').length).toBe(0);

    // Tab 2: Human Feedback (written feedback form & recent feedbacks removed!)
    await user.click(screen.getByRole('tab', { name: 'Human Feedback' }));
    await waitFor(() => {
      expect(screen.getByText('Jan Nowak (PL)')).toBeInTheDocument();
    });
    expect(
      screen.queryByRole('button', { name: 'Submit feedback' })
    ).not.toBeInTheDocument();
    expect(screen.queryByText(/Recent feedback/i)).not.toBeInTheDocument();

    // Missing biographies sorted by most linked with pagination
    expect(screen.getByText('240 links')).toBeInTheDocument();
    const biosNav = screen.getByRole('navigation', {
      name: 'Missing biographies pagination',
    });
    await user.click(within(biosNav).getByRole('button', { name: 'Next' }));
    await waitFor(() => {
      expect(screen.getByText('Anna Kowalska (PL)')).toBeInTheDocument();
    });

    // Duplicate people side-by-side review & merge buttons
    expect(screen.getByText('91% match')).toBeInTheDocument();
    expect(screen.getByText('Radosław Sikorski (PL)')).toBeInTheDocument();
    expect(screen.getByText('Radek Sikorski (PL)')).toBeInTheDocument();
    expect(
      screen.getByRole('button', { name: 'Merge into Radosław Sikorski' })
    ).toBeInTheDocument();
    expect(
      screen.getByRole('button', { name: 'Not duplicates' })
    ).toBeInTheDocument();

    // Media filtering & inline rating + simplified filters (Visible / Filtered out / All) + info tooltips
    expect(screen.getByText('Reuters')).toBeInTheDocument();
    expect(screen.getByText('New Blog PL')).toBeInTheDocument();
    expect(screen.getByText('Visibility')).toBeInTheDocument();
    expect(
      screen.getByRole('button', { name: 'About Visibility column' })
    ).toBeInTheDocument();
    expect(
      screen.getByRole('button', { name: 'Visibility info for newblog.pl' })
    ).toBeInTheDocument();
    expect(
      screen.getByRole('button', { name: 'Toggle visibility for reuters.com' })
    ).toHaveTextContent('Visible');
    expect(
      screen.getByRole('button', { name: 'Toggle visibility for newblog.pl' })
    ).toHaveTextContent('Filtered out');

    // Toggling Filtered out -> Visible sends `{ is_visible: true }` cleanly
    await user.click(
      screen.getByRole('button', { name: 'Toggle visibility for newblog.pl' })
    );
    await waitFor(() => {
      const patchCall = fetchMock.mock.calls.find(
        ([u, opts]) =>
          String(u).includes('/api/admin/media-outlets/newblog.pl') &&
          opts?.method === 'PATCH'
      );
      expect(patchCall).toBeTruthy();
      expect(JSON.parse(patchCall[1].body)).toEqual({ is_visible: true });
    });

    const outletsNav = screen.getByRole('navigation', {
      name: 'Media outlets pagination',
    });
    await user.click(within(outletsNav).getByRole('button', { name: 'Next' }));
    await waitFor(() => {
      expect(screen.getByText('Onet')).toBeInTheDocument();
    });
    expect(document.querySelectorAll('svg').length).toBe(0);

    // Tab 3: Pipelines & Evaluations (runs NOT fetched until tile is unwrapped!)
    await user.click(
      screen.getByRole('tab', { name: 'Pipelines & Evaluations' })
    );
    await waitFor(() => {
      expect(screen.getByText('Data quality check')).toBeInTheDocument();
    });
    expect(screen.getByText('Automatic duplicate cleanup')).toBeInTheDocument();
    expect(
      fetchMock.mock.calls.some(([u]) =>
        String(u).includes('/api/system/pipelines/quality_check/runs')
      )
    ).toBe(false);

    // Failed pipeline tile displays direct Kibana logs link
    const kibanaLink = screen.getByRole('link', {
      name: 'View logs in Kibana',
    });
    expect(kibanaLink).toHaveAttribute(
      'href',
      expect.stringContaining('http://localhost:5601/app/discover')
    );

    // Click tile to dynamically load last 5 runs on demand
    await user.click(
      screen.getByRole('button', {
        name: 'Show last 5 runs for Data quality check',
      })
    );
    await waitFor(() => {
      expect(screen.getByText('Last 5 runs')).toBeInTheDocument();
      expect(screen.getByText('2026-12-28 20:00 · 1.12s')).toBeInTheDocument();
    });
    expect(
      fetchMock.mock.calls.some(([u]) =>
        String(u).includes('/api/system/pipelines/quality_check/runs?limit=5')
      )
    ).toBe(true);
    expect(document.querySelectorAll('svg').length).toBe(0);
  });

  it('shows Pipelines read-only for moderators while allowing Human Feedback actions', async () => {
    const user = userEvent.setup();
    stubAdminFetch({
      id: 3,
      name: 'Caatch Moderator',
      email: 'mod@example.com',
      role: 'moderator',
      is_active: true,
      created_at: '2026-12-28T00:00:00',
    });

    render(<AdminDashboardPage />);

    await waitFor(() => {
      expect(screen.getByText('Key political connections')).toBeInTheDocument();
    });

    await user.click(screen.getByRole('tab', { name: 'Human Feedback' }));
    await waitFor(() => {
      expect(
        screen.getByRole('button', { name: 'Merge into Radosław Sikorski' })
      ).toBeInTheDocument();
    });
    expect(
      screen.queryByRole('button', { name: 'Scan now' })
    ).not.toBeInTheDocument();

    await user.click(
      screen.getByRole('tab', { name: 'Pipelines & Evaluations' })
    );
    await waitFor(() => {
      expect(screen.getByText('Data quality check')).toBeInTheDocument();
    });
    expect(screen.getByText(/Scheduled Kubernetes CronJobs/i)).toBeInTheDocument();
    expect(
      screen.queryByRole('button', { name: 'Run' })
    ).not.toBeInTheDocument();
  });

  it('keeps working sections visible if one Human Feedback endpoint fails', async () => {
    const user = userEvent.setup();
    vi.stubGlobal(
      'fetch',
      vi.fn((url) => {
        const s = String(url);
        if (s.includes('/api/auth/me')) {
          return Promise.resolve({
            ok: true,
            json: () =>
              Promise.resolve({
                user: {
                  id: 1,
                  name: 'Admin',
                  email: 'admin@example.com',
                  role: 'admin',
                  is_active: true,
                  created_at: '2026-12-28T00:00:00',
                },
                csrf_token: 'csrf-123',
              }),
          });
        }
        if (s.includes('/api/admin/overview')) {
          return Promise.resolve({
            ok: true,
            json: () => Promise.resolve(MOCK_OVERVIEW),
          });
        }
        if (s.includes('/api/admin/missing-bios')) {
          return Promise.resolve({ ok: false, status: 500, json: () => Promise.resolve({}) });
        }
        if (s.includes('/api/admin/duplicate-people')) {
          return Promise.resolve({
            ok: true,
            json: () => Promise.resolve(MOCK_DUPLICATES),
          });
        }
        if (s.includes('/api/admin/media-outlets')) {
          return Promise.resolve({
            ok: true,
            json: () => Promise.resolve(MOCK_MEDIA_P1),
          });
        }
        return Promise.resolve({ ok: true, json: () => Promise.resolve({}) });
      })
    );

    render(<AdminDashboardPage />);
    await waitFor(() => {
      expect(screen.getByText('Key political connections')).toBeInTheDocument();
    });

    await user.click(screen.getByRole('tab', { name: 'Human Feedback' }));
    await waitFor(() => {
      expect(screen.getByText('Reuters')).toBeInTheDocument();
      expect(screen.getByText('Radosław Sikorski (PL)')).toBeInTheDocument();
    });
    expect(screen.getByRole('alert')).toHaveTextContent(/missing biographies/i);
  });
});
