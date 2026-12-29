import { describe, it, expect, vi, beforeEach } from 'vitest';
import { render, screen, waitFor } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import PersonDetailPage from '../src/app/person/page';
import PersonTimelineSubpage from '../src/app/person/timeline/page';

const mockReplace = vi.fn();
const mockPush = vi.fn();
let mockSearchParams = new URLSearchParams('id=p-1');

vi.mock('next/navigation', () => ({
  useRouter: () => ({ replace: mockReplace, push: mockPush }),
  useSearchParams: () => mockSearchParams,
}));

const PERSON_DETAIL = {
  id: 'p-1',
  name: 'Donald Tusk',
  type: 'person',
  external_id: 'Q44761',
  description:
    'Prime Minister of Poland and former President of the European Council.',
  country_code: 'PL',
  country_name: 'Poland',
  city: 'Gdańsk',
  occurred_at: '1957-04-22T00:00:00',
  connection_count: 18,
  relevance_score: 6.8,
};

const CONNECTIONS_PAGE_1 = {
  items: [
    {
      id: 'c-1',
      label: 'ATTENDED',
      description: 'Participant',
      counterpart_id: 'e-1',
      counterpart_name: 'European Council Summit 2025',
      counterpart_type: 'event',
      counterpart_description: 'Meeting of EU heads of state.',
      counterpart_country_name: 'Belgium',
      counterpart_city: 'Brussels',
      counterpart_occurred_at: '2025-10-20T00:00:00',
      freshness: 0.85,
      weight: 1.28,
      is_ongoing: false,
      sources: [],
    },
  ],
  total: 18,
  page: 1,
  page_size: 15,
  total_pages: 2,
};

describe('PersonDetailPage', () => {
  beforeEach(() => {
    mockReplace.mockReset();
    mockPush.mockReset();
    mockSearchParams = new URLSearchParams('id=p-1');
    vi.stubGlobal(
      'fetch',
      vi.fn().mockImplementation((url) => {
        if (String(url).includes('/connections')) {
          return Promise.resolve({
            ok: true,
            status: 200,
            json: () => Promise.resolve(CONNECTIONS_PAGE_1),
          });
        }
        return Promise.resolve({
          ok: true,
          status: 200,
          json: () => Promise.resolve(PERSON_DETAIL),
        });
      })
    );
  });

  it('shows only name and description (no location, IDs, link count, weight, or share button) and paginates via API', async () => {
    const user = userEvent.setup();
    render(<PersonDetailPage />);

    await waitFor(() => {
      expect(
        screen.getByRole('heading', { name: 'Donald Tusk' })
      ).toBeInTheDocument();
      expect(
        screen.getByText('European Council Summit 2025')
      ).toBeInTheDocument();
    });

    // Profile card shows description
    expect(
      screen.getByText(/Prime Minister of Poland/i)
    ).toBeInTheDocument();

    // Hidden fields must NOT be rendered
    expect(screen.queryByText(/Gdańsk/i)).not.toBeInTheDocument();
    expect(screen.queryByText('Q44761')).not.toBeInTheDocument();
    expect(screen.queryByText(/18 links/i)).not.toBeInTheDocument();
    expect(screen.queryByText('6.8')).not.toBeInTheDocument();
    expect(screen.queryByText('1.28')).not.toBeInTheDocument();
    expect(
      screen.queryByRole('button', { name: /share/i })
    ).not.toBeInTheDocument();

    // Verify backend DB-paginated connections endpoint defaults to Storylines only with smart sorting
    expect(global.fetch).toHaveBeenCalledWith(
      expect.stringContaining(
        '/api/persons/p-1/connections?page=1&page_size=15&entity_type=event&sort=smart&storylines_only=true&include_sources=false'
      ),
      expect.any(Object)
    );

    // "All" tab and sort toggle pills are removed; entity type badge is not shown
    expect(screen.queryByRole('tab', { name: 'All' })).not.toBeInTheDocument();
    expect(screen.getByRole('tab', { name: 'Current' })).toHaveAttribute(
      'aria-selected',
      'true'
    );
    expect(screen.getByRole('tab', { name: 'Historical' })).toHaveAttribute(
      'aria-selected',
      'false'
    );
    expect(screen.queryByRole('button', { name: 'Recent' })).not.toBeInTheDocument();
    expect(screen.queryByText('Event')).not.toBeInTheDocument();

    // Pagination controls present & navigate to ?page=2
    expect(screen.getByText('Page 1 of 2')).toBeInTheDocument();
    await user.click(screen.getByRole('button', { name: /next/i }));
    expect(mockReplace).toHaveBeenCalledWith('/person?id=p-1&page=2', {
      scroll: false,
    });

    // Category tab switches cleanly to Publications
    await user.click(screen.getByRole('tab', { name: 'Publications' }));
    expect(mockReplace).toHaveBeenCalledWith('/person?id=p-1&tab=publication', {
      scroll: false,
    });
  });

  it('does not freeze on the loading skeleton when clicking the already-active tab', async () => {
    const user = userEvent.setup();
    render(<PersonDetailPage />);

    await waitFor(() => {
      expect(
        screen.getByText('European Council Summit 2025')
      ).toBeInTheDocument();
    });

    await user.click(screen.getByRole('tab', { name: 'Current' }));

    // Must remain interactive with content visible (never stuck on loading skeleton)
    expect(mockReplace).not.toHaveBeenCalled();
    expect(
      screen.getByText('European Council Summit 2025')
    ).toBeInTheDocument();
    expect(
      screen.queryByLabelText('Loading linked items')
    ).not.toBeInTheDocument();
  });

  it('hides the entity type badge on tiles when a specific category tab is active', async () => {
    mockSearchParams = new URLSearchParams('id=p-1&tab=event');
    render(<PersonDetailPage />);

    await waitFor(() => {
      expect(
        screen.getByText('European Council Summit 2025')
      ).toBeInTheDocument();
    });

    expect(screen.queryByText('Event')).not.toBeInTheDocument();
  });

  it('shows user-friendly message when ?id= is missing', async () => {
    mockSearchParams = new URLSearchParams();
    render(<PersonDetailPage />);

    expect(
      screen.getByText(/this person could not be found/i)
    ).toBeInTheDocument();
  });

  it('displays separate publication creation date and post-ingestion updated date on Publications tab', async () => {
    mockSearchParams = new URLSearchParams('id=p-1&tab=publication');
    vi.stubGlobal(
      'fetch',
      vi.fn().mockImplementation((url) => {
        if (String(url).includes('/connections')) {
          return Promise.resolve({
            ok: true,
            status: 200,
            json: () =>
              Promise.resolve({
                items: [
                  {
                    id: 'c-pub-1',
                    label: 'MENTIONS',
                    counterpart_id: 'pub-1',
                    counterpart_name: 'EU leaders agree on defense package',
                    counterpart_type: 'publication',
                    counterpart_url:
                      'https://reuters.com/world/eu-defense-package',
                    counterpart_publisher: 'Reuters',
                    counterpart_published_at: '2026-12-27T10:00:00',
                    counterpart_source_updated_at: '2026-12-28T18:00:00',
                    freshness: 0.9,
                    weight: 0.99,
                    is_ongoing: false,
                    sources: [],
                  },
                ],
                total: 1,
                page: 1,
                page_size: 15,
                total_pages: 1,
              }),
          });
        }
        return Promise.resolve({
          ok: true,
          status: 200,
          json: () => Promise.resolve(PERSON_DETAIL),
        });
      })
    );

    render(<PersonDetailPage />);

    await waitFor(() => {
      expect(
        screen.getByRole('link', { name: /eu leaders agree on defense package/i })
      ).toBeInTheDocument();
    });

    expect(screen.getByText('Reuters')).toBeInTheDocument();
    expect(screen.getByText(/published dec 27, 2026/i)).toBeInTheDocument();
    expect(screen.getByText(/updated dec 28, 2026/i)).toBeInTheDocument();
    // Entity type badge remains hidden when filtered to Publications tab
    expect(screen.queryByText('Publication')).not.toBeInTheDocument();
  });

  it('fetches fresh uncached tab connections when switching tabs', async () => {
    const user = userEvent.setup();
    render(<PersonDetailPage />);

    await waitFor(() => {
      expect(
        screen.getByText('European Council Summit 2025')
      ).toBeInTheDocument();
    });

    const pubsTab = screen.getByRole('tab', { name: 'Publications' });
    await user.click(pubsTab);

    await waitFor(() => {
      expect(mockReplace).toHaveBeenCalledWith('/person?id=p-1&tab=publication', {
        scroll: false,
      });
    });

    // Verify all connection fetches explicitly disable browser/client caching
    const connFetchCalls = global.fetch.mock.calls.filter(([u]) =>
      String(u).includes('/connections?')
    );
    expect(connFetchCalls.length).toBeGreaterThan(0);
    for (const [, opts] of connFetchCalls) {
      expect(opts?.cache).toBe('no-store');
    }
  });

  it('displays Fiction badge when person is marked is_fictional', async () => {
    vi.stubGlobal(
      'fetch',
      vi.fn().mockImplementation((url) => {
        if (String(url).includes('/connections')) {
          return Promise.resolve({
            ok: true,
            status: 200,
            json: () => Promise.resolve(CONNECTIONS_PAGE_1),
          });
        }
        return Promise.resolve({
          ok: true,
          status: 200,
          json: () =>
            Promise.resolve({
              ...PERSON_DETAIL,
              name: 'Harry Potter',
              is_fictional: true,
            }),
        });
      })
    );

    render(<PersonDetailPage />);

    await waitFor(() => {
      expect(
        screen.getByRole('heading', { name: 'Harry Potter' })
      ).toBeInTheDocument();
      expect(screen.getByText('Fiction')).toBeInTheDocument();
    });
  });

  it('unwraps storyline events on tile click and shows a simple Details button to open the storyline page', async () => {
    const user = userEvent.setup();
    vi.stubGlobal(
      'fetch',
      vi.fn().mockImplementation((url) => {
        const s = String(url);
        if (s.includes('/connections')) {
          return Promise.resolve({
            ok: true,
            status: 200,
            json: () =>
              Promise.resolve({
                items: [
                  {
                    id: 'c-story-1',
                    label: 'ATTENDED',
                    counterpart_id: 'story-1',
                    counterpart_name: 'US–Cuba Military Strikes',
                    counterpart_type: 'event',
                    counterpart_description:
                      'Major global storyline covering 12 developments across 6 countries.',
                    counterpart_is_parent_event: true,
                    counterpart_event_size: 'major',
                    counterpart_event_scope: 'global',
                    counterpart_subevent_count: 12,
                    counterpart_occurred_at: '2026-12-29T09:00:00',
                    freshness: 0.95,
                    weight: 1.9,
                    is_ongoing: false,
                    sources: [],
                  },
                ],
                total: 1,
                page: 1,
                page_size: 15,
                total_pages: 1,
              }),
          });
        }
        if (s.includes('/api/events/story-1/subevents')) {
          return Promise.resolve({
            ok: true,
            status: 200,
            json: () =>
              Promise.resolve({
                items: [
                  {
                    id: 'sub-1',
                    name: 'World leaders condemn US strike on Cuba',
                    type: 'event',
                    country_code: 'GB',
                    occurred_at: '2026-12-29T10:00:00',
                  },
                ],
                total: 12,
                page: 1,
                page_size: 8,
                total_pages: 2,
              }),
          });
        }
        return Promise.resolve({
          ok: true,
          status: 200,
          json: () => Promise.resolve(PERSON_DETAIL),
        });
      })
    );

    render(<PersonDetailPage />);

    await waitFor(() => {
      expect(screen.getByText('US–Cuba Military Strikes')).toBeInTheDocument();
      expect(screen.getByText('Major · Global · 12 events')).toBeInTheDocument();
    });

    // Sub-events are NOT fetched and Details button is NOT shown until unwrapped
    expect(
      global.fetch.mock.calls.some(([u]) => String(u).includes('/subevents'))
    ).toBe(false);
    expect(
      screen.queryByRole('link', { name: 'Details' })
    ).not.toBeInTheDocument();

    // Clicking anywhere on the Storyline tile unwraps its events without navigating away
    await user.click(screen.getByText('US–Cuba Military Strikes'));

    await waitFor(() => {
      expect(
        screen.getByRole('link', {
          name: 'World leaders condemn US strike on Cuba',
        })
      ).toHaveAttribute('href', '/event?id=sub-1&from_person=p-1');
    });
    expect(global.fetch).toHaveBeenCalledWith(
      expect.stringContaining(
        '/api/events/story-1/subevents?page=1&page_size=8&person_id=p-1'
      ),
      expect.any(Object)
    );
    // Simple Details button opens the full Storyline page
    expect(screen.getByRole('link', { name: 'Details' })).toHaveAttribute(
      'href',
      '/event?id=story-1&from_person=p-1'
    );
    expect(mockPush).not.toHaveBeenCalled();

    // Clicking the right-edge full-height arrow button collapses the unwrapped drawer
    await user.click(
      screen.getByRole('button', {
        name: /Collapse US–Cuba Military Strikes/i,
      })
    );
    expect(
      screen.queryByRole('link', { name: 'Details' })
    ).not.toBeInTheDocument();
  });

  it('switches to Historical tab, changes granularity, and loads older timeline buckets on scroll/click', async () => {
    const user = userEvent.setup();
    const TIMELINE_PAGE_1 = {
      person_id: 'p-1',
      granularity: 'monthly',
      major_only: true,
      max_per_bucket: 4,
      total_buckets: 2,
      has_more: true,
      next_before: '2025-10-01',
      buckets: [
        {
          bucket_key: '2025-10',
          bucket_label: 'October 2025',
          bucket_start: '2025-10-01',
          bucket_end: '2025-10-31',
          total_events_in_bucket: 6,
          events: [
            {
              id: 'ev-hist-1',
              name: 'EU Defence Summit in Brussels',
              description: 'Major EU leadership summit on defence funding.',
              occurred_at: '2025-10-20T00:00:00',
              ended_at: null,
              country_code: 'BE',
              country_name: 'Belgium',
              is_parent_event: true,
              event_size: 'major',
              event_scope: 'regional',
              subevent_count: 5,
              importance_score: 9.5,
            },
          ],
        },
      ],
    };

    const TIMELINE_PAGE_2 = {
      person_id: 'p-1',
      granularity: 'monthly',
      major_only: true,
      max_per_bucket: 4,
      total_buckets: 2,
      has_more: false,
      next_before: null,
      buckets: [
        {
          bucket_key: '2023-12',
          bucket_label: 'December 2023',
          bucket_start: '2023-12-01',
          bucket_end: '2023-12-31',
          total_events_in_bucket: 1,
          events: [
            {
              id: 'ev-hist-2',
              name: 'Sworn in as Prime Minister of Poland',
              description: 'Third cabinet takes office in Warsaw.',
              occurred_at: '2023-12-13T00:00:00',
              ended_at: null,
              country_code: 'PL',
              country_name: 'Poland',
              is_parent_event: false,
              event_size: 'major',
              event_scope: 'national',
              subevent_count: 0,
              importance_score: 8.2,
            },
          ],
        },
      ],
    };

    mockSearchParams = new URLSearchParams('id=p-1&tab=timeline');
    vi.stubGlobal(
      'fetch',
      vi.fn().mockImplementation((url) => {
        const s = String(url);
        if (s.includes('/timeline')) {
          if (s.includes('before=2025-10-01')) {
            return Promise.resolve({
              ok: true,
              status: 200,
              json: () => Promise.resolve(TIMELINE_PAGE_2),
            });
          }
          return Promise.resolve({
            ok: true,
            status: 200,
            json: () => Promise.resolve(TIMELINE_PAGE_1),
          });
        }
        return Promise.resolve({
          ok: true,
          status: 200,
          json: () => Promise.resolve(PERSON_DETAIL),
        });
      })
    );

    render(<PersonDetailPage />);

    await waitFor(() => {
      expect(screen.getByText('October 2025')).toBeInTheDocument();
      expect(
        screen.getByRole('link', { name: /EU Defence Summit in Brussels/i })
      ).toHaveAttribute(
        'href',
        '/event?id=ev-hist-1&from_person=p-1&from_tab=timeline'
      );
    });

    // Connections API should NOT be called while on the Historical timeline tab
    expect(
      global.fetch.mock.calls.some(([u]) => String(u).includes('/connections'))
    ).toBe(false);
    expect(screen.getByText('Top 1 of 6 events')).toBeInTheDocument();

    // Load older buckets via cursor pagination
    await user.click(
      screen.getByRole('button', { name: /Load earlier events/i })
    );

    await waitFor(() => {
      expect(screen.getByText('December 2023')).toBeInTheDocument();
      expect(
        screen.getByText('Sworn in as Prime Minister of Poland')
      ).toBeInTheDocument();
    });
    expect(global.fetch).toHaveBeenCalledWith(
      expect.stringContaining(
        '/api/persons/p-1/timeline?granularity=monthly&major_only=true&max_per_bucket=4&limit=10&before=2025-10-01'
      ),
      expect.objectContaining({ cache: 'no-store' })
    );
    expect(screen.getByText('End of recorded timeline')).toBeInTheDocument();

    // Switching granularity updates URL param
    await user.click(screen.getByRole('button', { name: 'Weekly' }));
    expect(mockReplace).toHaveBeenCalledWith(
      '/person?id=p-1&tab=timeline&granularity=weekly',
      { scroll: false }
    );
    await user.click(screen.getByRole('button', { name: 'Daily' }));
    expect(mockReplace).toHaveBeenCalledWith(
      '/person?id=p-1&tab=timeline&granularity=daily',
      { scroll: false }
    );
  });

  it('opens directly on Historical timeline via /person/timeline subpage', async () => {
    mockSearchParams = new URLSearchParams('id=p-1');
    vi.stubGlobal(
      'fetch',
      vi.fn().mockImplementation((url) => {
        if (String(url).includes('/timeline')) {
          return Promise.resolve({
            ok: true,
            status: 200,
            json: () =>
              Promise.resolve({
                person_id: 'p-1',
                granularity: 'monthly',
                major_only: true,
                max_per_bucket: 4,
                total_buckets: 0,
                has_more: false,
                next_before: null,
                buckets: [],
              }),
          });
        }
        return Promise.resolve({
          ok: true,
          status: 200,
          json: () => Promise.resolve(PERSON_DETAIL),
        });
      })
    );

    render(<PersonTimelineSubpage />);

    await waitFor(() => {
      expect(screen.getByRole('tab', { name: 'Historical' })).toHaveAttribute(
        'aria-selected',
        'true'
      );
      expect(
        screen.getByText(/No dated major historical events recorded yet/i)
      ).toBeInTheDocument();
    });
  });
});
