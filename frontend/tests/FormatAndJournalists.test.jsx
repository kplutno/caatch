import { render, screen } from '@testing-library/react';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';

import { formatSourceLabel } from '../src/app/lib/format';

const mockReplace = vi.fn();
let currentParams = new URLSearchParams('id=e-1');

vi.mock('next/navigation', () => ({
  useRouter: () => ({ replace: mockReplace }),
  useSearchParams: () => currentParams,
}));

import EventDetailPage from '../src/app/event/page';
import PersonDetailPage from '../src/app/person/page';

describe('formatSourceLabel', () => {
  it('never leaks raw rss_feed or gdelt_news labels and resolves actual press outlets', () => {
    expect(
      formatSourceLabel(
        'rss_feed',
        'Onet: Donald Tusk zapowiada pakiet obronny',
        'https://wiadomosci.onet.pl/kraj/tusk-pakiet'
      )
    ).toBe('Onet');

    expect(
      formatSourceLabel(
        'rss_feed',
        'RSS: Breaking update without outlet prefix',
        'https://www.tvn24.pl/polska/sejm-glosowanie'
      )
    ).toBe('TVN24');

    expect(
      formatSourceLabel(
        'rss_feed',
        null,
        'https://www.lemonde.fr/international/article/eu-summit'
      )
    ).toBe('Le Monde');

    expect(
      formatSourceLabel(
        'gdelt_news',
        null,
        'https://www.reuters.com/world/europe/nato-talks'
      )
    ).toBe('Reuters');

    expect(
      formatSourceLabel(
        'wiki_current_events',
        null,
        'https://www.politico.eu/article/brussels-defense'
      )
    ).toBe('Politico Europe');

    expect(formatSourceLabel('sejm_rp', null, 'https://sejm.gov.pl')).toBe(
      'Sejm RP'
    );
  });
});

describe('EventDetail grouped syndicated articles', () => {
  beforeEach(() => {
    mockReplace.mockReset();
    currentParams = new URLSearchParams('id=e-1');
    global.fetch = vi.fn(async (url) => {
      const u = String(url);
      if (u.includes('/api/events/e-1/publications')) {
        return {
          ok: true,
          status: 200,
          json: async () => ({
            items: [
              {
                id: 'c-1',
                label: 'MENTIONS',
                counterpart_id: 'pub-1',
                counterpart_name: 'EU leaders adopt security pact in Warsaw',
                counterpart_type: 'publication',
                counterpart_publisher: 'Reuters',
                counterpart_url: 'https://reuters.com/warsaw-pact',
                counterpart_published_at: '2026-12-29T09:00:00',
                freshness: 0.9,
                weight: 1.4,
                is_ongoing: false,
                article_copies_count: 3,
                also_published_on: [
                  {
                    publication_id: 'pub-2',
                    title: 'PILNE: EU leaders adopt security pact in Warsaw - Onet',
                    publisher: 'Onet',
                    url: 'https://onet.pl/warsaw-pact',
                    published_at: '2026-12-29T09:10:00',
                  },
                  {
                    publication_id: 'pub-3',
                    title: 'EU leaders adopt security pact in Warsaw',
                    publisher: 'Wirtualna Polska',
                    url: 'https://wp.pl/warsaw-pact',
                    published_at: '2026-12-29T09:15:00',
                  },
                ],
                sources: [],
              },
            ],
            total: 1,
            page: 1,
            page_size: 20,
            total_pages: 1,
          }),
        };
      }
      return {
        ok: true,
        status: 200,
        json: async () => ({
          id: 'e-1',
          name: 'Warsaw Security Summit',
          description: 'European leaders gathered in Warsaw.',
          occurred_at: '2026-12-29T08:00:00',
          sources: [],
        }),
      };
    });
  });

  afterEach(() => {
    vi.restoreAllMocks();
  });

  it('displays clickable outlet links for grouped cross-page copies', async () => {
    render(<EventDetailPage />);

    expect(
      await screen.findByText('EU leaders adopt security pact in Warsaw')
    ).toBeInTheDocument();
    expect(screen.getByText('Also shared on:')).toBeInTheDocument();

    const onetLink = screen.getByRole('link', { name: 'Onet' });
    expect(onetLink).toHaveAttribute('href', 'https://onet.pl/warsaw-pact');
    const wpLink = screen.getByRole('link', { name: 'Wirtualna Polska' });
    expect(wpLink).toHaveAttribute('href', 'https://wp.pl/warsaw-pact');
  });
});

describe('PersonDetail journalist badge and smart event sort toggle', () => {
  beforeEach(() => {
    mockReplace.mockReset();
    currentParams = new URLSearchParams('id=j-1&tab=event');
    global.fetch = vi.fn(async (url) => {
      const u = String(url);
      if (u.includes('/connections')) {
        return {
          ok: true,
          status: 200,
          json: async () => ({
            items: [],
            total: 0,
            page: 1,
            page_size: 15,
            total_pages: 1,
          }),
        };
      }
      return {
        ok: true,
        status: 200,
        json: async () => ({
          id: 'j-1',
          name: 'Kamil Dziubka',
          description: 'Journalist at Onet.',
          is_journalist: true,
          is_fictional: false,
        }),
      };
    });
  });

  afterEach(() => {
    vi.restoreAllMocks();
  });

  it('renders Journalist badge, defaults to Current tab without All tab or sort toggle', async () => {
    render(<PersonDetailPage />);

    expect(
      await screen.findByRole('heading', { name: 'Kamil Dziubka' })
    ).toBeInTheDocument();
    expect(screen.getByText('Journalist')).toBeInTheDocument();
    expect(screen.queryByRole('tab', { name: 'All' })).not.toBeInTheDocument();
    expect(
      screen.queryByRole('group', { name: 'Sort events' })
    ).not.toBeInTheDocument();
    expect(
      screen.getByRole('tab', { name: 'Current', selected: true })
    ).toBeInTheDocument();
    expect(
      screen.getByRole('tab', { name: 'Historical', selected: false })
    ).toBeInTheDocument();
  });
});
