import { describe, it, expect, vi, beforeEach } from 'vitest';
import { render, screen, waitFor } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import PeopleFeedPage from '../src/app/page';

const mockReplace = vi.fn();
const mockPush = vi.fn();
let mockSearchParams = new URLSearchParams();

vi.mock('next/navigation', () => ({
  useRouter: () => ({ replace: mockReplace, push: mockPush }),
  useSearchParams: () => mockSearchParams,
}));

const PAGE_1_RESPONSE = {
  items: [
    {
      id: 'p-1',
      name: 'Winston Churchill',
      type: 'person',
      description: 'Prime Minister of the United Kingdom.',
      country_code: 'GB',
      country_name: 'United Kingdom',
      city: 'London',
      occurred_at: '1874-11-30T00:00:00',
      ended_at: '1965-01-24T00:00:00',
      connection_count: 5,
      relevance_score: 3.4,
      connection_breakdown: { event: 4, organization: 1 },
      top_connections: [
        {
          id: 'c-1',
          label: 'ATTENDED',
          counterpart_id: 'ev-1',
          counterpart_name: 'Yalta Conference',
          counterpart_type: 'event',
          counterpart_occurred_at: '1945-02-04T00:00:00',
          counterpart_ended_at: '1945-02-11T00:00:00',
          counterpart_is_parent_event: true,
          counterpart_subevent_count: 42,
          freshness: 0.72,
          weight: 1.08,
          is_ongoing: false,
        },
        {
          id: 'c-2',
          label: 'ATTENDED',
          counterpart_id: 'ev-2',
          counterpart_name: 'Potsdam Conference',
          counterpart_type: 'event',
          counterpart_occurred_at: '1945-07-17T00:00:00',
          freshness: 0.70,
          weight: 1.05,
          is_ongoing: false,
        },
        {
          id: 'c-3',
          label: 'ATTENDED',
          counterpart_id: 'ev-3',
          counterpart_name: 'Tehran Conference',
          counterpart_type: 'event',
          counterpart_occurred_at: '1943-11-28T00:00:00',
          freshness: 0.65,
          weight: 0.98,
          is_ongoing: false,
        },
        {
          id: 'c-4',
          label: 'ATTENDED',
          counterpart_id: 'ev-4',
          counterpart_name: 'Fourth Event Should Be Capped',
          counterpart_type: 'event',
          counterpart_occurred_at: '1941-08-14T00:00:00',
          freshness: 0.60,
          weight: 0.90,
          is_ongoing: false,
        },
        {
          id: 'c-5',
          label: 'MEMBER_OF',
          counterpart_id: 'org-1',
          counterpart_name: 'Conservative Party',
          counterpart_type: 'organization',
          freshness: 0.25,
          weight: 0.31,
          is_ongoing: false,
        },
      ],
      sources: [],
    },
    {
      id: 'p-2',
      name: 'Harry S. Truman',
      type: 'person',
      description: '33rd president of the United States.',
      occurred_at: '1884-05-08T00:00:00',
      ended_at: '1972-12-26T00:00:00',
      connection_count: 1,
      relevance_score: 0.8,
      connection_breakdown: { event: 1 },
      top_connections: [],
      sources: [],
    },
  ],
  total: 3,
  page: 1,
  page_size: 30,
  total_pages: 2,
};

const PAGE_2_RESPONSE = {
  items: [
    {
      id: 'p-3',
      name: 'Joseph Stalin',
      type: 'person',
      description: 'Leader of the Soviet Union.',
      occurred_at: '1878-12-18T00:00:00',
      ended_at: '1953-03-05T00:00:00',
      connection_count: 1,
      relevance_score: 0.5,
      connection_breakdown: { event: 1 },
      top_connections: [],
      sources: [],
    },
  ],
  total: 3,
  page: 2,
  page_size: 30,
  total_pages: 2,
};

function makeFetchMock({
  user = null,
  personsOk = true,
  page2 = false,
} = {}) {
  let personCalls = 0;
  return vi.fn((url) => {
    const s = String(url);
    if (s.includes('/api/auth/me')) {
      return Promise.resolve({
        ok: true,
        json: () => Promise.resolve({ user, csrf_token: null }),
      });
    }
    if (!personsOk) {
      return Promise.resolve({ ok: false, status: 500 });
    }
    personCalls += 1;
    const payload = page2 && personCalls >= 2 ? PAGE_2_RESPONSE : PAGE_1_RESPONSE;
    return Promise.resolve({
      ok: true,
      json: () => Promise.resolve(payload),
    });
  });
}

describe('catch PeopleFeedPage', () => {
  beforeEach(() => {
    mockReplace.mockReset();
    mockPush.mockReset();
    mockSearchParams = new URLSearchParams();
    vi.stubGlobal('fetch', makeFetchMock());
  });

  it('makes the entire person tile clickable, hides Admin link for guests, and shows only birthday, bio, and up to 3 vertical events', async () => {
    render(<PeopleFeedPage />);

    expect(screen.getByRole('heading', { name: 'catch' })).toBeInTheDocument();
    expect(screen.queryByRole('link', { name: 'Admin' })).not.toBeInTheDocument();
    expect(screen.getByRole('link', { name: 'Log in' })).toHaveAttribute(
      'href',
      '/account'
    );

    await waitFor(() => {
      expect(screen.getByText('Winston Churchill')).toBeInTheDocument();
    });

    // Total people count must not be displayed on the first page
    expect(screen.queryByText(/3 people/i)).not.toBeInTheDocument();
    expect(screen.getByRole('button', { name: 'Load more' })).toBeInTheDocument();

    // Entire person tile (containing name, birthday, death date if deceased, bio, and events) is wrapped in Link
    const personTileLink = screen.getByRole('link', {
      name: 'Winston Churchill',
    });
    expect(personTileLink).toHaveAttribute('href', '/person?id=p-1');
    expect(personTileLink).toHaveTextContent(
      'Born Nov 30, 1874 · Died Jan 24, 1965'
    );
    expect(personTileLink).toHaveTextContent(
      'Prime Minister of the United Kingdom.'
    );
    expect(personTileLink).toHaveTextContent('Yalta Conference');
    // Main people page must NOT indicate whether an event is a Storyline or show subevent count
    expect(screen.queryByText('Storyline')).not.toBeInTheDocument();
    expect(screen.queryByText('Parent')).not.toBeInTheDocument();
    expect(screen.queryByText('(42)')).not.toBeInTheDocument();

    // Vertical list shows up to 3 past events only (4th event & org hidden)
    const eventList = screen.getByRole('list', {
      name: /Recent events for Winston Churchill/i,
    });
    expect(eventList.querySelectorAll('li')).toHaveLength(3);
    expect(
      screen.queryByText('Fourth Event Should Be Capped')
    ).not.toBeInTheDocument();
    expect(screen.queryByText('Conservative Party')).not.toBeInTheDocument();
  });

  it('shows Admin link ONLY for admin or moderator users', async () => {
    vi.stubGlobal(
      'fetch',
      makeFetchMock({
        user: {
          id: 1,
          name: 'Ada Admin',
          email: 'admin@example.com',
          role: 'admin',
          is_active: true,
          created_at: '2026-12-28T00:00:00',
        },
      })
    );
    render(<PeopleFeedPage />);

    await waitFor(() => {
      expect(screen.getByRole('link', { name: 'Admin' })).toHaveAttribute(
        'href',
        '/admin'
      );
      expect(screen.getByRole('link', { name: 'Ada Admin' })).toHaveAttribute(
        'href',
        '/account'
      );
    });
  });

  it('loads the next page when Load more is clicked', async () => {
    const user = userEvent.setup();
    vi.stubGlobal('fetch', makeFetchMock({ page2: true }));

    render(<PeopleFeedPage />);
    await screen.findByText('Winston Churchill');

    await user.click(screen.getByRole('button', { name: /load more/i }));

    await waitFor(() => {
      expect(screen.getByText('Joseph Stalin')).toBeInTheDocument();
    });
  });

  it('syncs Poland scope filter to API and URL query params', async () => {
    const user = userEvent.setup();
    render(<PeopleFeedPage />);
    await screen.findByText('Winston Churchill');

    await user.click(screen.getByRole('button', { name: 'Poland' }));

    await waitFor(() => {
      expect(global.fetch).toHaveBeenCalledWith(
        expect.stringContaining('scope=POLAND'),
        expect.any(Object)
      );
      expect(mockReplace).toHaveBeenCalledWith('/?scope=POLAND', {
        scroll: false,
      });
    });
  });

  it('shows only a user-friendly error when API fails', async () => {
    vi.stubGlobal('fetch', makeFetchMock({ personsOk: false }));

    render(<PeopleFeedPage />);

    await waitFor(() => {
      expect(screen.getByRole('alert')).toHaveTextContent(
        /unable to load people right now/i
      );
    });
    expect(screen.queryByText(/no matching people/i)).not.toBeInTheDocument();
  });

  it('opens event details when clicking a recent event row on a person tile', async () => {
    const user = userEvent.setup();
    render(<PeopleFeedPage />);

    const eventTitle = await screen.findByText('Yalta Conference');
    await user.click(eventTitle);

    expect(mockPush).toHaveBeenCalledWith('/event?id=ev-1&from_person=p-1');
  });

  it('shows time for events happening today and only the date for older events', async () => {
    const now = new Date();
    const todayEventDate = new Date(
      now.getFullYear(),
      now.getMonth(),
      now.getDate(),
      9,
      15,
      0
    );
    const todayIso = todayEventDate.toISOString();
    const expectedTodayTime = todayEventDate.toLocaleTimeString('en-US', {
      hour: '2-digit',
      minute: '2-digit',
      hour12: false,
    });

    vi.stubGlobal(
      'fetch',
      vi.fn((url) => {
        if (String(url).includes('/api/auth/me')) {
          return Promise.resolve({
            ok: true,
            json: () => Promise.resolve({ user: null, csrf_token: null }),
          });
        }
        return Promise.resolve({
          ok: true,
          json: () =>
            Promise.resolve({
              items: [
                {
                  id: 'p-today',
                  name: 'Donald Tusk',
                  type: 'person',
                  description: 'Prime Minister of Poland.',
                  connection_count: 2,
                  relevance_score: 5.0,
                  top_connections: [
                    {
                      id: 'c-today',
                      label: 'ATTENDED',
                      counterpart_id: 'ev-today',
                      counterpart_name: 'Morning Cabinet Briefing',
                      counterpart_type: 'event',
                      counterpart_occurred_at: todayIso,
                      freshness: 1.0,
                      weight: 1.5,
                      is_ongoing: false,
                    },
                    {
                      id: 'c-older',
                      label: 'ATTENDED',
                      counterpart_id: 'ev-older',
                      counterpart_name: 'Earlier EU Summit',
                      counterpart_type: 'event',
                      counterpart_occurred_at: '2025-10-20T14:30:00',
                      freshness: 0.7,
                      weight: 1.0,
                      is_ongoing: false,
                    },
                  ],
                  sources: [],
                },
              ],
              total: 1,
              page: 1,
              page_size: 30,
              total_pages: 1,
            }),
        });
      })
    );

    render(<PeopleFeedPage />);

    await waitFor(() => {
      expect(screen.getByText('Morning Cabinet Briefing')).toBeInTheDocument();
    });

    expect(
      screen.getByText(`Today, ${expectedTodayTime}`)
    ).toBeInTheDocument();
    expect(screen.getByText('Oct 20, 2025')).toBeInTheDocument();
    expect(screen.queryByText(/14:30/)).not.toBeInTheDocument();
  });

  it('shows the unified loading spinner while searching or switching filters', async () => {
    const user = userEvent.setup();
    let resolveDelayed;
    vi.stubGlobal(
      'fetch',
      vi.fn((url) => {
        const s = String(url);
        if (s.includes('/api/auth/me')) {
          return Promise.resolve({
            ok: true,
            json: () => Promise.resolve({ user: null, csrf_token: null }),
          });
        }
        if (s.includes('scope=EUROPE')) {
          return new Promise((resolve) => {
            resolveDelayed = () =>
              resolve({
                ok: true,
                json: () =>
                  Promise.resolve({
                    items: [],
                    total: 0,
                    page: 1,
                    page_size: 30,
                    total_pages: 1,
                  }),
              });
          });
        }
        return makeFetchMock()(url);
      })
    );

    render(<PeopleFeedPage />);
    await screen.findByText('Winston Churchill');

    // Switching scope shows the unified spinner beside the filter bar (not inside the search bar)
    await user.click(screen.getByRole('button', { name: 'Europe' }));
    expect(
      await screen.findByRole('status', { name: 'Updating results' })
    ).toBeInTheDocument();
    expect(
      screen.queryByRole('status', { name: 'Filtering people' })
    ).not.toBeInTheDocument();

    resolveDelayed();
    await waitFor(() => {
      expect(
        screen.queryByRole('status', { name: 'Updating results' })
      ).not.toBeInTheDocument();
    });

    // Typing in the search bar shows the spinner beside the filter bar during debounce/fetch
    await user.type(screen.getByLabelText('Search people'), 'tusk');
    expect(
      screen.getByRole('status', { name: 'Updating results' })
    ).toBeInTheDocument();
  });
});
