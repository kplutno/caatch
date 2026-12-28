import { describe, it, expect, vi, beforeEach } from 'vitest';
import { render, screen, waitFor } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import PersonDetailPage from '../src/app/person/page';

const mockReplace = vi.fn();
let mockSearchParams = new URLSearchParams('id=p-1');

vi.mock('next/navigation', () => ({
  useRouter: () => ({ replace: mockReplace }),
  useSearchParams: () => mockSearchParams,
}));

const PERSON_DETAIL = {
  id: 'p-1',
  name: 'Donald Tusk',
  type: 'person',
  external_id: 'Q44761',
  description: 'Prime Minister of Poland and former President of the European Council.',
  country_code: 'PL',
  country_name: 'Poland',
  city: 'Gdańsk',
  occurred_at: '1957-04-22T00:00:00',
  connection_count: 2,
  relevance_score: 6.8,
  connection_breakdown: { event: 1, organization: 1 },
  sources: [
    {
      id: 's-1',
      target_type: 'person',
      target_id: 'p-1',
      source_name: 'wikipedia',
      external_id: 'Donald Tusk',
      url: 'https://en.wikipedia.org/wiki/Donald_Tusk',
      fetched_at: '2026-12-28T12:00:00',
    },
  ],
  top_connections: [
    {
      id: 'c-1',
      label: 'ATTENDED',
      description: 'Participant',
      counterpart_id: 'e-1',
      counterpart_name: 'European Council Summit 2025',
      counterpart_type: 'event',
      counterpart_country_name: 'Belgium',
      counterpart_city: 'Brussels',
      counterpart_occurred_at: '2025-10-20T00:00:00',
      freshness: 0.85,
      weight: 1.28,
      is_ongoing: false,
      sources: [],
    },
    {
      id: 'c-2',
      label: 'MEMBER_OF',
      description: 'Member of',
      counterpart_id: 'o-1',
      counterpart_name: 'European Union',
      counterpart_type: 'organization',
      start_time: '2014-12-01T00:00:00',
      freshness: 1.0,
      weight: 1.25,
      is_ongoing: true,
      sources: [],
    },
  ],
};

describe('PersonDetailPage', () => {
  beforeEach(() => {
    mockReplace.mockReset();
    mockSearchParams = new URLSearchParams('id=p-1');
    vi.stubGlobal(
      'fetch',
      vi.fn().mockResolvedValue({
        ok: true,
        status: 200,
        json: () => Promise.resolve(PERSON_DETAIL),
      })
    );
  });

  it('loads person from ?id= query param and filters connections via ?tab=', async () => {
    const user = userEvent.setup();
    render(<PersonDetailPage />);

    await waitFor(() => {
      expect(
        screen.getByRole('heading', { name: 'Donald Tusk' })
      ).toBeInTheDocument();
    });

    expect(screen.getByText('Gdańsk, Poland')).toBeInTheDocument();
    expect(
      screen.getByText('European Council Summit 2025')
    ).toBeInTheDocument();
    expect(screen.getByText('European Union')).toBeInTheDocument();

    await user.click(screen.getByRole('tab', { name: /events/i }));
    expect(mockReplace).toHaveBeenCalledWith('/person?id=p-1&tab=event', {
      scroll: false,
    });
  });

  it('shows clear message when ?id= is missing', async () => {
    mockSearchParams = new URLSearchParams();
    render(<PersonDetailPage />);

    expect(
      screen.getByText(/missing person id in url/i)
    ).toBeInTheDocument();
  });
});
