import { describe, it, expect, vi, beforeEach } from 'vitest';
import { render, screen, waitFor } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import EventDetailPage from '../src/app/event/page';

const mockReplace = vi.fn();
let mockSearchParams = new URLSearchParams('id=ev-1&from_person=p-1');

vi.mock('next/navigation', () => ({
  useRouter: () => ({ replace: mockReplace }),
  useSearchParams: () => mockSearchParams,
}));

const EVENT_DETAIL = {
  id: 'ev-1',
  name: 'European Council Summit 2025',
  type: 'event',
  description: 'Meeting of EU heads of state on European defense policy.',
  country_code: 'BE',
  country_name: 'Belgium',
  city: 'Brussels',
  occurred_at: '2025-10-20T00:00:00',
  sources: [
    {
      id: 'src-1',
      target_type: 'event',
      target_id: 'ev-1',
      source_name: 'gdelt_news',
      external_id: 'gdelt-1',
      url: 'https://example.org/fallback-mention',
      title: 'Example: Fallback event report',
      published_at: '2025-10-20T09:00:00',
      fetched_at: '2025-10-20T10:00:00',
    },
  ],
};

const MENTIONS_PAGE_1 = {
  items: [
    {
      id: 'c-pub-1',
      label: 'MENTIONS',
      counterpart_id: 'pub-1',
      counterpart_name: 'EU leaders agree on defense package in Brussels',
      counterpart_type: 'publication',
      counterpart_description: 'Summary of the summit communiqué.',
      counterpart_url: 'https://reuters.com/world/eu-defense-package',
      counterpart_publisher: 'Reuters',
      counterpart_published_at: '2025-10-20T12:00:00',
      counterpart_source_updated_at: '2025-10-21T08:00:00',
      freshness: 0.9,
      weight: 1.1,
      is_ongoing: false,
      sources: [],
    },
  ],
  total: 18,
  page: 1,
  page_size: 15,
  total_pages: 2,
};

describe('EventDetailPage', () => {
  beforeEach(() => {
    mockReplace.mockReset();
    mockSearchParams = new URLSearchParams('id=ev-1&from_person=p-1');
    vi.stubGlobal(
      'fetch',
      vi.fn().mockImplementation((url) => {
        if (String(url).includes('/publications')) {
          return Promise.resolve({
            ok: true,
            status: 200,
            json: () => Promise.resolve(MENTIONS_PAGE_1),
          });
        }
        return Promise.resolve({
          ok: true,
          status: 200,
          json: () => Promise.resolve(EVENT_DETAIL),
        });
      })
    );
  });

  it('renders event title, short description, and paginated mentions only', async () => {
    const user = userEvent.setup();
    render(<EventDetailPage />);

    await waitFor(() => {
      expect(
        screen.getByRole('heading', { name: 'European Council Summit 2025' })
      ).toBeInTheDocument();
      expect(
        screen.getByText(
          'Meeting of EU heads of state on European defense policy.'
        )
      ).toBeInTheDocument();
    });

    // Back link points back to the originating person
    expect(
      screen.getByRole('link', { name: /back to person/i })
    ).toHaveAttribute('href', '/person?id=p-1');

    // Entire mention tile is wrapped in a clickable link with concise publisher + date meta
    const mentionTileLink = screen.getByRole('link', {
      name: /eu leaders agree on defense package in brussels/i,
    });
    expect(mentionTileLink).toHaveAttribute(
      'href',
      'https://reuters.com/world/eu-defense-package'
    );
    expect(mentionTileLink).toHaveAttribute('target', '_blank');
    expect(mentionTileLink).toHaveTextContent('Reuters · Oct 20, 2025');
    // Extra noisy description / updated labels are hidden to keep tiles simple
    expect(
      screen.queryByText('Summary of the summit communiqué.')
    ).not.toBeInTheDocument();
    expect(screen.getByText('18 mentions')).toBeInTheDocument();

    // Pagination advances to ?page=2 while keeping from_person
    await user.click(screen.getByRole('button', { name: /next/i }));
    expect(mockReplace).toHaveBeenCalledWith(
      '/event?id=ev-1&from_person=p-1&page=2',
      { scroll: false }
    );
  });

  it('falls back to event provenance sources when no publication entities exist', async () => {
    vi.stubGlobal(
      'fetch',
      vi.fn().mockImplementation((url) => {
        if (String(url).includes('/publications')) {
          return Promise.resolve({
            ok: true,
            status: 200,
            json: () =>
              Promise.resolve({
                items: [],
                total: 0,
                page: 1,
                page_size: 15,
                total_pages: 1,
              }),
          });
        }
        return Promise.resolve({
          ok: true,
          status: 200,
          json: () => Promise.resolve(EVENT_DETAIL),
        });
      })
    );

    render(<EventDetailPage />);

    await waitFor(() => {
      expect(
        screen.getByRole('link', { name: /example: fallback event report/i })
      ).toHaveAttribute('href', 'https://example.org/fallback-mention');
    });
  });

  it('shows friendly message when ?id= is missing', () => {
    mockSearchParams = new URLSearchParams();
    render(<EventDetailPage />);
    expect(
      screen.getByText(/this event could not be found/i)
    ).toBeInTheDocument();
  });

  it('decodes nested HTML entities, truncated trailing entities, tags, and CSV quotes in event and mention titles', async () => {
    vi.stubGlobal(
      'fetch',
      vi.fn().mockImplementation((url) => {
        if (String(url).includes('/publications')) {
          return Promise.resolve({
            ok: true,
            status: 200,
            json: () =>
              Promise.resolve({
                items: [
                  {
                    id: 'c-enc',
                    label: 'MENTIONS',
                    counterpart_id: 'pub-enc',
                    counterpart_name:
                      '"Answers to&amp;#xA0;<span>media</span> ""questions"""""',
                    counterpart_type: 'publication',
                    counterpart_url: 'https://example.org/clean',
                    counterpart_publisher: 'Example',
                    counterpart_published_at: '2026-12-29T09:00:00',
                    freshness: 0.9,
                    weight: 1.0,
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
          json: () =>
            Promise.resolve({
              ...EVENT_DETAIL,
              name: '&#x41B;&#x430;&#x432;&#x440;&#x43E;&#x432;: &#x432;&#x438;&#x43C;&#x43E;&#x433;&#x438; &#x420;&#x43E;&#x441;&#x456;&#x457; &#x43F;&#x440;&#x43E; &#x41D;&#x410;&#x422;&#x41E; &#x437;&#x430;&#x43B;&#x4…',
            }),
        });
      })
    );

    render(<EventDetailPage />);

    await waitFor(() => {
      expect(
        screen.getByRole('heading', {
          name: 'Лавров: вимоги Росії про НАТО зал…',
        })
      ).toBeInTheDocument();
      expect(
        screen.getByRole('link', {
          name: /Answers to media "questions"/i,
        })
      ).toBeInTheDocument();
    });
  });

  it('renders Storyline badge, size/scope metadata, and clickable storyline events list for Storylines', async () => {
    vi.stubGlobal(
      'fetch',
      vi.fn().mockImplementation((url) => {
        const s = String(url);
        if (s.includes('/subevents')) {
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
                    occurred_at: '2026-12-29T10:30:00',
                  },
                ],
                total: 12,
                page: 1,
                page_size: 10,
                total_pages: 2,
              }),
          });
        }
        if (s.includes('/publications')) {
          return Promise.resolve({
            ok: true,
            status: 200,
            json: () => Promise.resolve(MENTIONS_PAGE_1),
          });
        }
        return Promise.resolve({
          ok: true,
          status: 200,
          json: () =>
            Promise.resolve({
              ...EVENT_DETAIL,
              name: 'US Military Strikes on Cuba',
              is_parent_event: true,
              event_size: 'major',
              event_scope: 'global',
              subevent_count: 12,
            }),
        });
      })
    );

    render(<EventDetailPage />);

    await waitFor(() => {
      expect(screen.getByText('Storyline')).toBeInTheDocument();
      expect(
        screen.getByText('Major · Global · 12 events')
      ).toBeInTheDocument();
      expect(
        screen.getByRole('link', {
          name: /World leaders condemn US strike on Cuba/i,
        })
      ).toHaveAttribute('href', '/event?id=sub-1&from_person=p-1');
    });
  });
});
