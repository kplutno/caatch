import { describe, it, expect, vi, beforeEach } from 'vitest';
import { render, screen, waitFor } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import PeopleFeedPage from '../src/app/page';

const mockReplace = vi.fn();
let mockSearchParams = new URLSearchParams();

vi.mock('next/navigation', () => ({
  useRouter: () => ({ replace: mockReplace }),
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
      sources: [
        {
          id: 'src-1',
          target_type: 'person',
          target_id: 'p-1',
          source_name: 'wikipedia',
          external_id: 'Winston Churchill',
          url: 'https://en.wikipedia.org/wiki/Winston_Churchill',
          fetched_at: '2026-12-28T12:00:00',
        },
      ],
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

describe('catch PeopleFeedPage', () => {
  beforeEach(() => {
    mockReplace.mockReset();
    mockSearchParams = new URLSearchParams();
    vi.stubGlobal(
      'fetch',
      vi.fn().mockResolvedValue({
        ok: true,
        json: () => Promise.resolve(PAGE_1_RESPONSE),
      })
    );
  });

  it('renders simplified person cards with only birthday, description, and up to 3 vertical past events', async () => {
    render(<PeopleFeedPage />);

    expect(screen.getByRole('heading', { name: 'catch' })).toBeInTheDocument();
    expect(screen.queryByPlaceholderText(/city/i)).not.toBeInTheDocument();

    // Only World, Europe, US, Poland filters exist
    expect(screen.getByRole('button', { name: 'World' })).toBeInTheDocument();
    expect(screen.getByRole('button', { name: 'Europe' })).toBeInTheDocument();
    expect(screen.getByRole('button', { name: 'US' })).toBeInTheDocument();
    expect(screen.getByRole('button', { name: 'Poland' })).toBeInTheDocument();

    await waitFor(() => {
      expect(screen.getByText('Winston Churchill')).toBeInTheDocument();
      expect(screen.getByText('Harry S. Truman')).toBeInTheDocument();
    });

    const personLink = screen.getByRole('link', { name: 'Winston Churchill' });
    expect(personLink).toHaveAttribute('href', '/person?id=p-1');

    // Birthday + description shown
    expect(screen.getByText(/Born Nov 30, 1874/i)).toBeInTheDocument();
    expect(
      screen.getByText('Prime Minister of the United Kingdom.')
    ).toBeInTheDocument();

    // Vertical list shows up to 3 past events only (4th event & org hidden)
    const eventList = screen.getByRole('list', {
      name: /Recent events for Winston Churchill/i,
    });
    expect(eventList.querySelectorAll('li')).toHaveLength(3);
    expect(screen.getByText('Yalta Conference')).toBeInTheDocument();
    expect(screen.getByText('Potsdam Conference')).toBeInTheDocument();
    expect(screen.getByText('Tehran Conference')).toBeInTheDocument();
    expect(
      screen.queryByText('Fourth Event Should Be Capped')
    ).not.toBeInTheDocument();
    expect(screen.queryByText('Conservative Party')).not.toBeInTheDocument();

    // Clutter removed: no location, no score badge, no event count, no external links
    expect(screen.queryByText('London, United Kingdom')).not.toBeInTheDocument();
    expect(screen.queryByText('3.4')).not.toBeInTheDocument();
    expect(screen.queryByText('4 events')).not.toBeInTheDocument();
    expect(screen.queryByRole('link', { name: /wikipedia/i })).not.toBeInTheDocument();
  });

  it('loads the next page when Load more is clicked', async () => {
    const user = userEvent.setup();
    global.fetch
      .mockResolvedValueOnce({
        ok: true,
        json: () => Promise.resolve(PAGE_1_RESPONSE),
      })
      .mockResolvedValueOnce({
        ok: true,
        json: () => Promise.resolve(PAGE_2_RESPONSE),
      });

    render(<PeopleFeedPage />);
    await screen.findByText('Winston Churchill');

    await user.click(screen.getByRole('button', { name: /load more/i }));

    await waitFor(() => {
      expect(screen.getByText('Joseph Stalin')).toBeInTheDocument();
    });
    expect(global.fetch).toHaveBeenCalledWith(
      expect.stringContaining('page=2')
    );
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

  it('shows only a user-friendly error (no empty-state or developer message) when API fails', async () => {
    vi.stubGlobal(
      'fetch',
      vi.fn().mockResolvedValue({
        ok: false,
        status: 500,
      })
    );

    render(<PeopleFeedPage />);

    await waitFor(() => {
      expect(screen.getByRole('alert')).toHaveTextContent(
        /unable to load people right now/i
      );
    });
    expect(screen.getByRole('button', { name: /retry/i })).toBeInTheDocument();
    expect(screen.queryByText(/no matching people/i)).not.toBeInTheDocument();
    expect(screen.queryByText(/no people found/i)).not.toBeInTheDocument();
    expect(screen.queryByText(/ingest data/i)).not.toBeInTheDocument();
  });
});
