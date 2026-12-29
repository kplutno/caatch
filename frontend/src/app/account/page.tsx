'use client';

import { useCallback, useEffect, useState } from 'react';
import Link from 'next/link';
import {
  ArrowLeftIcon,
  ShieldCheckIcon,
  UserCircleIcon,
} from '@heroicons/react/24/outline';
import { LoadingSpinner } from '../components/LoadingSpinner';
import {
  AuthUser,
  UserRole,
  apiFetch,
  fetchCurrentUser,
  isAdminOrModerator,
  setCsrfToken,
} from '../lib/auth';

const ROLE_LABELS: Record<UserRole, string> = {
  user: 'Member',
  moderator: 'Moderator',
  admin: 'Admin',
};

const USERS_PAGE_SIZE = 10;

interface PaginatedUsersResponse {
  items: AuthUser[];
  total: number;
  page: number;
  page_size: number;
  total_pages: number;
}

export default function AccountPage() {
  const [user, setUser] = useState<AuthUser | null>(null);
  const [loading, setLoading] = useState(true);
  const [mode, setMode] = useState<'login' | 'register'>('login');

  // Auth form fields
  const [name, setName] = useState('');
  const [email, setEmail] = useState('');
  const [password, setPassword] = useState('');

  // Profile & password change
  const [profileName, setProfileName] = useState('');
  const [currentPassword, setCurrentPassword] = useState('');
  const [newPassword, setNewPassword] = useState('');

  // Admin-only SQL-paginated user directory
  const [directory, setDirectory] = useState<AuthUser[]>([]);
  const [dirPage, setDirPage] = useState(1);
  const [dirTotal, setDirTotal] = useState(0);
  const [dirTotalPages, setDirTotalPages] = useState(1);
  const [dirSearch, setDirSearch] = useState('');
  const [dirLoading, setDirLoading] = useState(false);

  const [busy, setBusy] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [notice, setNotice] = useState<string | null>(null);

  const loadDirectory = useCallback(
    async (
      u: AuthUser | null,
      targetPage: number = 1,
      searchTerm: string = ''
    ) => {
      if (u?.role !== 'admin') {
        setDirectory([]);
        setDirTotal(0);
        setDirPage(1);
        setDirTotalPages(1);
        return;
      }
      setDirLoading(true);
      try {
        const params = new URLSearchParams({
          page: String(targetPage),
          page_size: String(USERS_PAGE_SIZE),
        });
        if (searchTerm.trim()) {
          params.set('search', searchTerm.trim());
        }
        const res = await apiFetch(`/api/users?${params.toString()}`);
        if (res.ok) {
          const data = (await res.json()) as PaginatedUsersResponse;
          setDirectory(Array.isArray(data.items) ? data.items : []);
          setDirTotal(Number(data.total || 0));
          setDirPage(Number(data.page || targetPage));
          setDirTotalPages(Math.max(1, Number(data.total_pages || 1)));
        } else {
          setError('Unable to load user directory right now.');
        }
      } catch {
        setError('Unable to load user directory right now.');
      } finally {
        setDirLoading(false);
      }
    },
    []
  );

  useEffect(() => {
    let active = true;
    fetchCurrentUser()
      .then(async (u) => {
        if (!active) return;
        setUser(u);
        if (u) {
          setProfileName(u.name);
          await loadDirectory(u, 1, '');
        }
      })
      .catch(() => {
        if (active) {
          setError('Unable to load account details right now.');
        }
      })
      .finally(() => {
        if (active) setLoading(false);
      });
    return () => {
      active = false;
    };
  }, [loadDirectory]);

  const handleAuthSubmit = async (e: React.FormEvent) => {
    e.preventDefault();
    setBusy(true);
    setError(null);
    setNotice(null);
    try {
      const endpoint = mode === 'login' ? '/api/auth/login' : '/api/auth/register';
      const payload =
        mode === 'login'
          ? { email: email.trim(), password }
          : { name: name.trim(), email: email.trim(), password };
      const res = await apiFetch(endpoint, {
        method: 'POST',
        body: JSON.stringify(payload),
      });
      const data = await res.json();
      if (!res.ok) {
        throw new Error(data.detail || 'Authentication failed. Please try again.');
      }
      if (data.csrf_token) setCsrfToken(data.csrf_token);
      const signedIn = data.user as AuthUser;
      setUser(signedIn);
      setProfileName(signedIn.name);
      setPassword('');
      setDirSearch('');
      setNotice(
        mode === 'login'
          ? `Welcome back, ${signedIn.name}.`
          : 'Your account has been created.'
      );
      await loadDirectory(signedIn, 1, '');
    } catch (err: unknown) {
      setError(err instanceof Error ? err.message : 'Unable to sign in.');
    } finally {
      setBusy(false);
    }
  };

  const handleLogout = async () => {
    setBusy(true);
    setError(null);
    setNotice(null);
    try {
      await apiFetch('/api/auth/logout', { method: 'POST' });
      setCsrfToken(null);
      setUser(null);
      setDirectory([]);
      setDirTotal(0);
      setDirPage(1);
      setDirTotalPages(1);
      setDirSearch('');
      setNotice('You have been signed out.');
    } finally {
      setBusy(false);
    }
  };

  const handleUpdateProfile = async (e: React.FormEvent) => {
    e.preventDefault();
    if (!profileName.trim()) return;
    setBusy(true);
    setError(null);
    setNotice(null);
    try {
      const res = await apiFetch('/api/auth/me', {
        method: 'PATCH',
        body: JSON.stringify({ name: profileName.trim() }),
      });
      const data = await res.json();
      if (!res.ok) throw new Error(data.detail || 'Unable to update profile.');
      setUser(data.user);
      setNotice('Profile name updated.');
    } catch (err: unknown) {
      setError(err instanceof Error ? err.message : 'Unable to update profile.');
    } finally {
      setBusy(false);
    }
  };

  const handleChangePassword = async (e: React.FormEvent) => {
    e.preventDefault();
    setBusy(true);
    setError(null);
    setNotice(null);
    try {
      const res = await apiFetch('/api/auth/change-password', {
        method: 'POST',
        body: JSON.stringify({
          current_password: currentPassword,
          new_password: newPassword,
        }),
      });
      const data = await res.json();
      if (!res.ok) throw new Error(data.detail || 'Unable to update password.');
      if (data.csrf_token) setCsrfToken(data.csrf_token);
      setCurrentPassword('');
      setNewPassword('');
      setNotice('Password updated. All older sessions have been signed out.');
    } catch (err: unknown) {
      setError(err instanceof Error ? err.message : 'Unable to change password.');
    } finally {
      setBusy(false);
    }
  };

  const handleAdminUpdateUser = async (
    targetId: number,
    patch: { role?: UserRole; is_active?: boolean }
  ) => {
    setBusy(true);
    setError(null);
    setNotice(null);
    try {
      const res = await apiFetch(`/api/users/${targetId}`, {
        method: 'PATCH',
        body: JSON.stringify(patch),
      });
      const data = await res.json();
      if (!res.ok) throw new Error(data.detail || 'Unable to update user.');
      setNotice(`Updated permissions for ${data.email}.`);
      await loadDirectory(user, dirPage, dirSearch);
    } catch (err: unknown) {
      setError(err instanceof Error ? err.message : 'Unable to update user.');
    } finally {
      setBusy(false);
    }
  };

  const handleDirectorySearch = async (e: React.FormEvent) => {
    e.preventDefault();
    await loadDirectory(user, 1, dirSearch);
  };

  const handleDirectoryPageChange = async (nextPage: number) => {
    if (nextPage < 1 || nextPage > dirTotalPages || dirLoading) return;
    await loadDirectory(user, nextPage, dirSearch);
  };

  return (
    <div className="min-h-screen bg-[#F7F6F3] text-[#141413] flex flex-col">
      <header className="sticky top-0 z-20 h-12 border-b border-[#E5E3DD] bg-white/95 backdrop-blur-md">
        <div className="w-full max-w-2xl h-full mx-auto px-4 sm:px-6 flex items-center justify-between gap-4">
          <div className="flex items-center gap-3">
            <Link
              href="/"
              className="inline-flex items-center gap-1.5 text-xs font-medium text-[#5E5C57] hover:text-[#141413]"
            >
              <ArrowLeftIcon className="w-3.5 h-3.5" />
              <span>People</span>
            </Link>
            <span className="text-[#D4D1C9] text-xs">/</span>
            <h1 className="text-[15px] font-bold tracking-[-0.02em]">Account</h1>
          </div>

          {isAdminOrModerator(user) && (
            <Link
              href="/admin"
              className="inline-flex items-center gap-1.5 text-xs font-semibold text-[#E54D2E] hover:text-[#C93B1E]"
            >
              <ShieldCheckIcon className="w-4 h-4" />
              <span>Admin</span>
            </Link>
          )}
        </div>
      </header>

      <main className="flex-1 w-full max-w-2xl mx-auto px-4 sm:px-6 py-6 space-y-5">
        {error && (
          <div
            role="alert"
            className="rounded-md border border-[#F2C6BC] bg-[#FFF5F2] px-4 py-2.5 text-xs text-[#A82B13]"
          >
            {error}
          </div>
        )}
        {notice && (
          <div
            role="status"
            className="rounded-md border border-emerald-200 bg-emerald-50 px-4 py-2.5 text-xs text-emerald-800"
          >
            {notice}
          </div>
        )}

        {loading ? (
          <div className="rounded-lg border border-[#E5E3DD] bg-white p-8 flex justify-center">
            <LoadingSpinner label="Loading account…" showLabel />
          </div>
        ) : !user ? (
          <section className="rounded-lg border border-[#E5E3DD] bg-white p-6 space-y-5 shadow-[0_1px_2px_rgba(20,20,19,0.03)]">
            <div className="flex gap-2 border-b border-[#EFECE6] pb-3">
              <button
                type="button"
                onClick={() => {
                  setMode('login');
                  setError(null);
                }}
                className={`h-8 px-3 rounded-md text-xs font-semibold cursor-pointer ${
                  mode === 'login'
                    ? 'bg-[#141413] text-white'
                    : 'text-[#5E5C57] hover:text-[#141413]'
                }`}
              >
                Sign in
              </button>
              <button
                type="button"
                onClick={() => {
                  setMode('register');
                  setError(null);
                }}
                className={`h-8 px-3 rounded-md text-xs font-semibold cursor-pointer ${
                  mode === 'register'
                    ? 'bg-[#141413] text-white'
                    : 'text-[#5E5C57] hover:text-[#141413]'
                }`}
              >
                Create account
              </button>
            </div>

            <form onSubmit={handleAuthSubmit} className="space-y-3.5">
              {mode === 'register' && (
                <div className="space-y-1">
                  <label
                    htmlFor="auth-name"
                    className="block text-xs font-medium text-[#5E5C57]"
                  >
                    Name
                  </label>
                  <input
                    id="auth-name"
                    type="text"
                    required
                    value={name}
                    onChange={(e) => setName(e.target.value)}
                    placeholder="Your name"
                    className="w-full h-9 px-3 rounded-md border border-[#E5E3DD] text-xs focus:outline-none focus:border-[#E54D2E]"
                  />
                </div>
              )}

              <div className="space-y-1">
                <label
                  htmlFor="auth-email"
                  className="block text-xs font-medium text-[#5E5C57]"
                >
                  Email
                </label>
                <input
                  id="auth-email"
                  type="email"
                  required
                  value={email}
                  onChange={(e) => setEmail(e.target.value)}
                  placeholder="you@example.com"
                  className="w-full h-9 px-3 rounded-md border border-[#E5E3DD] text-xs focus:outline-none focus:border-[#E54D2E]"
                />
              </div>

              <div className="space-y-1">
                <label
                  htmlFor="auth-password"
                  className="block text-xs font-medium text-[#5E5C57]"
                >
                  Password
                </label>
                <input
                  id="auth-password"
                  type="password"
                  required
                  minLength={mode === 'register' ? 10 : 1}
                  value={password}
                  onChange={(e) => setPassword(e.target.value)}
                  placeholder="••••••••••"
                  className="w-full h-9 px-3 rounded-md border border-[#E5E3DD] text-xs focus:outline-none focus:border-[#E54D2E]"
                />
                {mode === 'register' && (
                  <p className="text-[11px] text-[#8A8780]">
                    At least 10 characters with an uppercase letter, a lowercase
                    letter, and a number.
                  </p>
                )}
              </div>

              <button
                type="submit"
                disabled={busy}
                className="w-full h-9 rounded-md bg-[#E54D2E] hover:bg-[#CF3E21] disabled:opacity-50 text-white text-xs font-semibold cursor-pointer transition-colors"
              >
                {busy
                  ? 'Please wait...'
                  : mode === 'login'
                    ? 'Sign in'
                    : 'Create account'}
              </button>
            </form>
          </section>
        ) : (
          <>
            {/* Signed-in Summary Card */}
            <section className="rounded-lg border border-[#E5E3DD] bg-white p-5 flex flex-wrap items-center justify-between gap-4">
              <div className="flex items-center gap-3">
                <UserCircleIcon className="w-10 h-10 text-[#8A8780]" />
                <div>
                  <div className="flex items-center gap-2">
                    <span className="text-sm font-bold">{user.name}</span>
                    <span className="inline-flex px-2 py-0.5 rounded text-[11px] font-semibold bg-[#F3F2EE] border border-[#E5E3DD] text-[#5E5C57]">
                      {ROLE_LABELS[user.role]}
                    </span>
                  </div>
                  <p className="text-xs text-[#6B6965]">{user.email}</p>
                </div>
              </div>

              <div className="flex items-center gap-2">
                {isAdminOrModerator(user) && (
                  <Link
                    href="/admin"
                    className="inline-flex items-center gap-1.5 h-8 px-3 rounded-md bg-[#141413] text-white text-xs font-semibold"
                  >
                    <ShieldCheckIcon className="w-3.5 h-3.5" />
                    <span>Open Admin</span>
                  </Link>
                )}
                <button
                  type="button"
                  disabled={busy}
                  onClick={handleLogout}
                  className="h-8 px-3 rounded-md border border-[#D8D5CD] bg-white hover:bg-[#F3F2EE] text-xs font-semibold cursor-pointer"
                >
                  Sign out
                </button>
              </div>
            </section>

            {/* Profile Name Update */}
            <form
              onSubmit={handleUpdateProfile}
              className="rounded-lg border border-[#E5E3DD] bg-white p-5 space-y-3"
            >
              <h2 className="text-xs font-bold uppercase tracking-wider text-[#6B6965]">
                Profile
              </h2>
              <div className="flex gap-2">
                <input
                  type="text"
                  required
                  value={profileName}
                  onChange={(e) => setProfileName(e.target.value)}
                  aria-label="Display name"
                  className="flex-1 h-8 px-3 rounded-md border border-[#E5E3DD] text-xs"
                />
                <button
                  type="submit"
                  disabled={busy}
                  className="h-8 px-4 rounded-md bg-[#141413] text-white text-xs font-semibold cursor-pointer"
                >
                  Save name
                </button>
              </div>
            </form>

            {/* Password Change */}
            <form
              onSubmit={handleChangePassword}
              className="rounded-lg border border-[#E5E3DD] bg-white p-5 space-y-3"
            >
              <h2 className="text-xs font-bold uppercase tracking-wider text-[#6B6965]">
                Change Password
              </h2>
              <div className="grid grid-cols-1 sm:grid-cols-2 gap-2.5">
                <input
                  type="password"
                  required
                  value={currentPassword}
                  onChange={(e) => setCurrentPassword(e.target.value)}
                  placeholder="Current password"
                  aria-label="Current password"
                  className="h-8 px-3 rounded-md border border-[#E5E3DD] text-xs"
                />
                <input
                  type="password"
                  required
                  minLength={10}
                  value={newPassword}
                  onChange={(e) => setNewPassword(e.target.value)}
                  placeholder="New password (10+ chars)"
                  aria-label="New password"
                  className="h-8 px-3 rounded-md border border-[#E5E3DD] text-xs"
                />
              </div>
              <button
                type="submit"
                disabled={busy}
                className="h-8 px-4 rounded-md border border-[#D8D5CD] bg-white hover:bg-[#F3F2EE] text-xs font-semibold cursor-pointer"
              >
                Update password
              </button>
            </form>

            {/* Admin-Only Paginated User & Role Management */}
            {user.role === 'admin' && (
              <section
                aria-label="Users and roles"
                className="rounded-lg border border-[#E5E3DD] bg-white overflow-hidden"
              >
                <div className="px-5 py-3 border-b border-[#EFECE6] flex flex-wrap items-center justify-between gap-3">
                  <div className="flex items-center gap-2">
                    <h2 className="text-xs font-bold uppercase tracking-wider text-[#6B6965]">
                      Users & Roles ({dirTotal})
                    </h2>
                    {dirLoading && <LoadingSpinner label="Loading users" />}
                  </div>

                  <form
                    onSubmit={handleDirectorySearch}
                    className="flex items-center gap-1.5"
                  >
                    <input
                      type="text"
                      value={dirSearch}
                      onChange={(e) => setDirSearch(e.target.value)}
                      placeholder="Filter by name or email…"
                      aria-label="Filter users"
                      className="h-7 px-2.5 rounded border border-[#E5E3DD] bg-white text-xs w-44 focus:outline-none focus:border-[#141413]"
                    />
                    <button
                      type="submit"
                      disabled={dirLoading}
                      className="h-7 px-2.5 rounded border border-[#D8D5CD] bg-white hover:bg-[#F3F2EE] text-[11px] font-medium cursor-pointer"
                    >
                      Filter
                    </button>
                  </form>
                </div>

                {directory.length === 0 ? (
                  <p className="px-5 py-4 text-xs text-[#6B6965]">
                    {dirLoading ? 'Loading users…' : 'No matching users.'}
                  </p>
                ) : (
                  <div className="divide-y divide-[#EFECE6]">
                    {directory.map((u) => (
                      <div
                        key={u.id}
                        className="px-5 py-2.5 flex flex-wrap items-center justify-between gap-3 text-xs"
                      >
                        <div>
                          <span className="font-semibold">{u.name}</span>
                          <span className="ml-2 text-[#6B6965]">{u.email}</span>
                        </div>
                        <div className="flex items-center gap-2">
                          <select
                            aria-label={`Role for ${u.email}`}
                            value={u.role}
                            disabled={busy}
                            onChange={(e) =>
                              handleAdminUpdateUser(u.id, {
                                role: e.target.value as UserRole,
                              })
                            }
                            className="h-7 px-2 rounded border border-[#E5E3DD] bg-white text-xs"
                          >
                            <option value="user">Member</option>
                            <option value="moderator">Moderator</option>
                            <option value="admin">Admin</option>
                          </select>
                          <button
                            type="button"
                            disabled={busy}
                            onClick={() =>
                              handleAdminUpdateUser(u.id, {
                                is_active: !u.is_active,
                              })
                            }
                            className={`h-7 px-2.5 rounded border text-[11px] font-semibold cursor-pointer ${
                              u.is_active
                                ? 'border-[#E5E3DD] text-[#5E5C57] hover:bg-[#F3F2EE]'
                                : 'border-emerald-200 bg-emerald-50 text-emerald-700'
                            }`}
                          >
                            {u.is_active ? 'Deactivate' : 'Activate'}
                          </button>
                        </div>
                      </div>
                    ))}
                  </div>
                )}

                <nav
                  aria-label="User directory pagination"
                  className="px-5 py-2.5 border-t border-[#EFECE6] bg-[#FAF9F6] flex items-center justify-between text-xs text-[#6B6965]"
                >
                  <span className="tabular-nums">
                    Page {dirPage} of {dirTotalPages}
                  </span>
                  <div className="flex items-center gap-2">
                    <button
                      type="button"
                      disabled={dirPage <= 1 || dirLoading}
                      onClick={() => handleDirectoryPageChange(dirPage - 1)}
                      className="h-7 px-2.5 rounded border border-[#D8D5CD] bg-white hover:bg-[#F3F2EE] disabled:opacity-40 text-xs font-medium text-[#141413] cursor-pointer disabled:cursor-default"
                    >
                      Previous
                    </button>
                    <button
                      type="button"
                      disabled={dirPage >= dirTotalPages || dirLoading}
                      onClick={() => handleDirectoryPageChange(dirPage + 1)}
                      className="h-7 px-2.5 rounded border border-[#D8D5CD] bg-white hover:bg-[#F3F2EE] disabled:opacity-40 text-xs font-medium text-[#141413] cursor-pointer disabled:cursor-default"
                    >
                      Next
                    </button>
                  </div>
                </nav>
              </section>
            )}
          </>
        )}
      </main>
    </div>
  );
}
