import { describe, it, expect, vi, beforeEach } from 'vitest';
import { render, screen, waitFor } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import PublicationDetailPage from '../src/app/publication/page';
import OrganizationDetailPage from '../src/app/organization/page';
import PlaceDetailPage from '../src/app/place/page';

const mockReplace = vi.fn();
const mockPush = vi.fn();
let mockSearchParams = new URLSearchParams();

vi.mock('next/navigation', () => ({
  useRouter: () => ({ replace: mockReplace, push: mockPush }),
  useSearchParams: () => mockSearchParams,
}));

describe('Publication, Organization, and Place detail pages', () => {
  beforeEach(() => {
    mockReplace.mockReset();
    mockPush.mockReset();
  });

  it('renders Publication details, external article link, and clickable mentioned entities', async () => {
    mockSearchParams = new URLSearchParams('id=pub-1&from_person=p-1');
    vi.stubGlobal(
      'fetch',
      vi.fn().mockImplementation((url) => {
        if (String(url).includes('/api/publications/pub-1/mentions')) {
          return Promise.resolve({
            ok: true,
            status: 200,
            json: () =>
              Promise.resolve({
                items: [
                  {
                    id: 'c-1',
                    label: 'MENTIONS',
                    counterpart_id: 'p-1',
                    counterpart_name: 'Donald Tusk',
                    counterpart_type: 'person',
                    counterpart_description: 'Prime Minister of Poland.',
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
              id: 'pub-1',
              name: 'Warsaw hosts European security summit',
              type: 'publication',
              publisher: 'TVN24',
              country_name: 'Poland',
              url: 'https://tvn24.pl/polska/summit-123',
              description: 'European leaders gathered in Warsaw.',
              published_at: '2026-12-29T08:00:00',
              sources: [],
            }),
        });
      })
    );

    render(<PublicationDetailPage />);

    await waitFor(() => {
      expect(
        screen.getByRole('heading', {
          name: 'Warsaw hosts European security summit',
        })
      ).toBeInTheDocument();
    });

    expect(screen.getByText(/TVN24/i)).toBeInTheDocument();
    const articleBtn = screen.getByRole('link', {
      name: /read original article/i,
    });
    expect(articleBtn).toHaveAttribute(
      'href',
      'https://tvn24.pl/polska/summit-123'
    );

    const personTile = screen.getByRole('link', { name: /Donald Tusk/i });
    expect(personTile).toHaveAttribute('href', '/person?id=p-1');
  });

  it('renders Organization details and paginates/filters connections via API', async () => {
    const user = userEvent.setup();
    mockSearchParams = new URLSearchParams('id=org-1');
    vi.stubGlobal(
      'fetch',
      vi.fn().mockImplementation((url) => {
        if (String(url).includes('/api/organizations/org-1/connections')) {
          return Promise.resolve({
            ok: true,
            status: 200,
            json: () =>
              Promise.resolve({
                items: [
                  {
                    id: 'c-org-1',
                    label: 'MEMBER_OF',
                    counterpart_id: 'p-2',
                    counterpart_name: 'Ursula von der Leyen',
                    counterpart_type: 'person',
                    counterpart_description:
                      'President of the European Commission.',
                    freshness: 0.9,
                    weight: 1.2,
                    is_ongoing: true,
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
              id: 'org-1',
              name: 'European Commission',
              type: 'organization',
              city: 'Brussels',
              country_name: 'Belgium',
              description: 'Executive branch of the European Union.',
              sources: [],
            }),
        });
      })
    );

    render(<OrganizationDetailPage />);

    await waitFor(() => {
      expect(
        screen.getByRole('heading', { name: 'European Commission' })
      ).toBeInTheDocument();
    });

    expect(screen.getByText('Brussels, Belgium')).toBeInTheDocument();
    const memberTile = screen.getByRole('link', {
      name: /Ursula von der Leyen/i,
    });
    expect(memberTile).toHaveAttribute('href', '/person?id=p-2');

    await user.click(screen.getByRole('tab', { name: 'People' }));
    expect(mockReplace).toHaveBeenCalledWith(
      '/organization?id=org-1&tab=person',
      { scroll: false }
    );
  });

  it('renders Place details with place kind badge and clickable linked events', async () => {
    mockSearchParams = new URLSearchParams('id=pl-1');
    vi.stubGlobal(
      'fetch',
      vi.fn().mockImplementation((url) => {
        if (String(url).includes('/api/places/pl-1/connections')) {
          return Promise.resolve({
            ok: true,
            status: 200,
            json: () =>
              Promise.resolve({
                items: [
                  {
                    id: 'c-pl-1',
                    label: 'LOCATED_IN',
                    counterpart_id: 'ev-9',
                    counterpart_name: 'Warsaw Security Forum',
                    counterpart_type: 'event',
                    counterpart_occurred_at: '2026-12-28T00:00:00',
                    freshness: 0.85,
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
              id: 'pl-1',
              name: 'Warsaw',
              type: 'place',
              place_kind: 'city',
              region: 'Masovian Voivodeship',
              country_name: 'Poland',
              description: 'Capital and largest city of Poland.',
              sources: [],
            }),
        });
      })
    );

    render(<PlaceDetailPage />);

    await waitFor(() => {
      expect(
        screen.getByRole('heading', { name: 'Warsaw' })
      ).toBeInTheDocument();
    });

    expect(screen.getByText('city')).toBeInTheDocument();
    expect(
      screen.getByText('Masovian Voivodeship, Poland')
    ).toBeInTheDocument();
    const eventTile = screen.getByRole('link', {
      name: /Warsaw Security Forum/i,
    });
    expect(eventTile).toHaveAttribute('href', '/event?id=ev-9');
  });
});
