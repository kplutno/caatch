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
      connection_count: 4,
      relevance_score: 3.4,
      connection_breakdown: { event: 2, organization: 1, place: 1 },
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
          label: 'MEMBER_OF',
          counterpart_id: 'org-1',
          counterpart_name: 'Conservative Party',
          counterpart_type: 'organization',
          start_time: '1924-01-01T00:00:00',
          end_time: '1965-01-24T00:00:00',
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
        {
          id: 'src-2',
          target_type: 'person',
          target_id: 'p-1',
          source_name: 'wikidata',
          external_id: 'Q8016',
          url: 'https://www.wikidata.org/wiki/Q8016',
          fetched_at: '2026-12-28T12:00:00',
        },
        {
          id: 'src-3',
          target_type: 'person',
          target_id: 'p-1',
          source_name: 'gdelt_news',
          external_id: 'g-1',
          url: 'https://reuters.com/world/churchill',
          title: 'reuters.com: Historical retrospective',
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

  it('renders people ranked by relevance with shareable detail links and simple geo filters', async () => {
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

    expect(screen.getByText('1874–1965')).toBeInTheDocument();
    expect(screen.queryByText('London, United Kingdom')).not.toBeInTheDocument();
    expect(screen.getByText('3.4')).toBeInTheDocument();
    expect(screen.getByText('Yalta Conference')).toBeInTheDocument();
    expect(screen.queryByText('Conservative Party')).not.toBeInTheDocument();
    expect(screen.getByText('2 events')).toBeInTheDocument();

    // First page shows ONLY the Wikipedia link (if available) and NO Wikidata/News/event links
    const wikiLinks = screen.getAllByRole('link', { name: /wikipedia/i });
    expect(wikiLinks).toHaveLength(1);
    expect(wikiLinks[0]).toHaveAttribute(
      'href',
      'https://en.wikipedia.org/wiki/Winston_Churchill'
    );
    expect(screen.queryByRole('link', { name: /wikidata/i })).not.toBeInTheDocument();
    expect(screen.queryByRole('link', { name: /reuters/i })).not.toBeInTheDocument();
    expect(screen.queryByRole('link', { name: /yalta conference/i })).not.toBeInTheDocument();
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
