import { describe, it, expect, vi, beforeEach } from 'vitest';
import { render, screen, waitFor } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import AccountPage from '../src/app/account/page';

describe('AccountPage', () => {
  beforeEach(() => {
    vi.restoreAllMocks();
  });

  it('allows signing in and paginates the admin user directory', async () => {
    const user = userEvent.setup();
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
        if (s.includes('/api/auth/login')) {
          return Promise.resolve({
            ok: true,
            json: () =>
              Promise.resolve({
                user: {
                  id: 1,
                  name: 'Caatch Admin',
                  email: 'admin@example.com',
                  role: 'admin',
                  is_active: true,
                  created_at: '2026-12-28T00:00:00',
                },
                csrf_token: 'tok-1',
              }),
          });
        }
        if (s.includes('/api/users') && s.includes('page=2')) {
          return Promise.resolve({
            ok: true,
            json: () =>
              Promise.resolve({
                items: [
                  {
                    id: 11,
                    name: 'Page Two Member',
                    email: 'member11@example.com',
                    role: 'user',
                    is_active: true,
                    created_at: '2026-12-28T00:00:00',
                  },
                ],
                total: 11,
                page: 2,
                page_size: 10,
                total_pages: 2,
              }),
          });
        }
        if (s.includes('/api/users')) {
          return Promise.resolve({
            ok: true,
            json: () =>
              Promise.resolve({
                items: [
                  {
                    id: 1,
                    name: 'Caatch Admin',
                    email: 'admin@example.com',
                    role: 'admin',
                    is_active: true,
                    created_at: '2026-12-28T00:00:00',
                  },
                  {
                    id: 2,
                    name: 'Caatch Moderator',
                    email: 'mod@example.com',
                    role: 'moderator',
                    is_active: true,
                    created_at: '2026-12-28T00:00:00',
                  },
                ],
                total: 11,
                page: 1,
                page_size: 10,
                total_pages: 2,
              }),
          });
        }
        return Promise.resolve({ ok: true, json: () => Promise.resolve({}) });
      })
    );

    render(<AccountPage />);

    await waitFor(() => {
      expect(screen.getByLabelText('Email')).toBeInTheDocument();
    });

    await user.type(screen.getByLabelText('Email'), 'admin@example.com');
    await user.type(screen.getByLabelText('Password'), 'TestOnlyPass999');
    const signInBtns = screen.getAllByRole('button', { name: 'Sign in' });
    await user.click(signInBtns[signInBtns.length - 1]);

    await waitFor(() => {
      expect(screen.getAllByText('Caatch Admin').length).toBeGreaterThanOrEqual(
        1
      );
      expect(screen.getByRole('link', { name: 'Open Admin' })).toHaveAttribute(
        'href',
        '/admin'
      );
      expect(screen.getByText(/Users & Roles \(11\)/i)).toBeInTheDocument();
      expect(screen.getByText('Page 1 of 2')).toBeInTheDocument();
    });

    await user.click(screen.getByRole('button', { name: 'Next' }));
    await waitFor(() => {
      expect(screen.getByText('Page Two Member')).toBeInTheDocument();
      expect(screen.getByText('Page 2 of 2')).toBeInTheDocument();
    });
  });

  it('hides Admin controls for standard Member accounts', async () => {
    vi.stubGlobal(
      'fetch',
      vi.fn(() =>
        Promise.resolve({
          ok: true,
          json: () =>
            Promise.resolve({
              user: {
                id: 5,
                name: 'Regular Member',
                email: 'member@example.com',
                role: 'user',
                is_active: true,
                created_at: '2026-12-28T00:00:00',
              },
              csrf_token: 'tok-2',
            }),
        })
      )
    );

    render(<AccountPage />);

    await waitFor(() => {
      expect(screen.getByText('Regular Member')).toBeInTheDocument();
    });
    expect(screen.queryByRole('link', { name: 'Open Admin' })).not.toBeInTheDocument();
    expect(screen.queryByText(/Users & Roles/i)).not.toBeInTheDocument();
  });
});
