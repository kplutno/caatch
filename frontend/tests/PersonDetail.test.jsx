import { describe, it, expect, vi, beforeEach } from 'vitest';
import { render, screen, waitFor } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import PersonDetailPage from '../src/app/person/page';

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

    // Verify backend DB-paginated connections endpoint defaults to big Events with smart sorting
    expect(global.fetch).toHaveBeenCalledWith(
      expect.stringContaining(
        '/api/persons/p-1/connections?page=1&page_size=15&entity_type=event&sort=smart&major_only=true&include_sources=false'
      ),
      expect.any(Object)
    );

    // "All" tab and sort toggle pills are removed; entity type badge is not shown
    expect(screen.queryByRole('tab', { name: 'All' })).not.toBeInTheDocument();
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

  it('links event name and navigates to event details when clicking event tile', async () => {
    const user = userEvent.setup();
    render(<PersonDetailPage />);

    const eventLink = await screen.findByRole('link', {
      name: 'European Council Summit 2025',
    });
    expect(eventLink).toHaveAttribute('href', '/event?id=e-1&from_person=p-1');

    // Clicking the event description area inside the tile navigates to the event page
    await user.click(screen.getByText('Meeting of EU heads of state.'));
    expect(mockPush).toHaveBeenCalledWith('/event?id=e-1&from_person=p-1');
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

  it('shows Storyline badge and dynamically unwraps sub-events when clicking the right-hand expand button', async () => {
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
                    counterpart_name: 'US Military Strikes on Cuba',
                    counterpart_type: 'event',
                    counterpart_description:
                      'Major global event grouping 12 related developments.',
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
      expect(screen.getByText('Storyline')).toBeInTheDocument();
      expect(screen.getByText('Major · Global · 12 events')).toBeInTheDocument();
    });

    // Sub-events are NOT fetched until user clicks the expand button
    expect(
      global.fetch.mock.calls.some(([u]) => String(u).includes('/subevents'))
    ).toBe(false);

    const expandBtn = screen.getByRole('button', {
      name: /Expand US Military Strikes on Cuba/i,
    });
    expect(expandBtn).toHaveAttribute('aria-expanded', 'false');
    await user.click(expandBtn);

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
    expect(mockPush).not.toHaveBeenCalled();

    // Collapsing hides the drawer
    await user.click(
      screen.getByRole('button', {
        name: /Collapse US Military Strikes on Cuba/i,
      })
    );
    expect(
      screen.queryByRole('link', {
        name: 'World leaders condemn US strike on Cuba',
      })
    ).not.toBeInTheDocument();
  });
});
