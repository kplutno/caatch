"""Production-grade authentication, password hashing, JWT, CSRF, RBAC & rate limiting.

Security controls implemented:
- Memory-hard password hashing via `hashlib.scrypt` (N=16384, r=8, p=1) + random 16B salt
  and constant-time `hmac.compare_digest` verification (timing-safe dummy check on miss).
- Password strength enforcement (>=10 chars, upper, lower, digit).
- Signed HS256 JWT tokens with `exp`, `iat`, `iss`, `sub`, `role`, and server-side
  `token_version` revocation (password change, logout, or demotion revokes all prior tokens).
- `HttpOnly`, `SameSite=Lax`, env-controlled `Secure` cookies + double-submit CSRF verification.
- Sliding-window per-IP rate limiting + 5-strike per-account lockout (15 min).
- Strict RBAC (`require_current_user`, `require_moderator_or_admin`, `require_admin`)
  for authenticated active accounts only.
- Security response headers middleware (`nosniff`, `DENY`, `Referrer-Policy`, `Permissions-Policy`).
"""

import asyncio
import base64
import hashlib
import hmac
import json
import os
import secrets
import time
from collections import defaultdict, deque
from datetime import UTC, datetime, timedelta
from typing import Annotated, Any

from fastapi import Depends, HTTPException, Request, Response, status
from sqlmodel import col, select
from sqlmodel.ext.asyncio.session import AsyncSession
from starlette.datastructures import MutableHeaders
from starlette.types import ASGIApp, Message, Receive, Scope, Send

from app.database import get_session
from app.models.user import User, UserRole
from app.observability import log_security_event

ACCESS_COOKIE_NAME = "caatch_access"
CSRF_COOKIE_NAME = "caatch_csrf"
CSRF_HEADER_NAME = "X-CSRF-Token"

_SCRYPT_N = 16384
_SCRYPT_R = 8
_SCRYPT_P = 1
_SCRYPT_DKLEN = 32

_ACCESS_TOKEN_TTL_SECONDS = int(os.getenv("ACCESS_TOKEN_TTL_SECONDS", "3600"))
_MAX_FAILED_LOGINS = 5
_LOCKOUT_MINUTES = 15

# Precomputed scrypt pad so unknown-email logins spend identical CPU time as real lookups
_TIMING_PAD_SALT = b"caatch_timing_pad"
_TIMING_PAD_KEY = hashlib.scrypt(
    b"caatch-constant-time-login-pad",
    salt=_TIMING_PAD_SALT,
    n=_SCRYPT_N,
    r=_SCRYPT_R,
    p=_SCRYPT_P,
    dklen=_SCRYPT_DKLEN,
)


class SlidingWindowRateLimiter:
    """Bounded-memory per-IP/subject sliding-window rate limiter."""

    def __init__(self, *, max_buckets: int = 10_000) -> None:
        self._buckets: dict[str, deque[float]] = defaultdict(deque)
        self._max_buckets = max_buckets

    def clear(self) -> None:
        self._buckets.clear()

    def check(
        self,
        request: Request,
        *,
        action: str,
        max_requests: int = 15,
        window_seconds: int = 300,
        subject: str | None = None,
    ) -> None:
        client_ip = request.client.host if request.client else "unknown"
        key = f"{action}:{subject or client_ip}"
        now = time.monotonic()
        cutoff = now - window_seconds

        # Bound memory against spoofed-IP bucket exhaustion DoS
        if len(self._buckets) >= self._max_buckets and key not in self._buckets:
            stale_keys = [
                k for k, dq in self._buckets.items() if not dq or dq[-1] < cutoff
            ]
            for k in stale_keys:
                self._buckets.pop(k, None)
            if len(self._buckets) >= self._max_buckets:
                oldest_key = min(
                    self._buckets,
                    key=lambda k: self._buckets[k][-1] if self._buckets[k] else 0.0,
                )
                self._buckets.pop(oldest_key, None)

        bucket = self._buckets[key]
        while bucket and bucket[0] < cutoff:
            bucket.popleft()
        if len(bucket) >= max_requests:
            log_security_event(
                "rate_limit_exceeded",
                outcome="failure",
                client_ip=client_ip,
                details={"action": action, "max_requests": max_requests},
            )
            raise HTTPException(
                status_code=status.HTTP_429_TOO_MANY_REQUESTS,
                detail="Too many attempts. Please wait a few minutes and try again.",
                headers={"Retry-After": str(window_seconds)},
            )
        bucket.append(now)


rate_limiter = SlidingWindowRateLimiter()


class _EphemeralJwtSecret:
    """Lazily generates a high-entropy per-process JWT key when running locally without env config."""

    def __init__(self) -> None:
        self._jwt_key: bytes | None = None

    def get(self) -> bytes:
        if self._jwt_key is None:
            self._jwt_key = secrets.token_bytes(32)
        return self._jwt_key


_EPHEMERAL_JWT_SECRET = _EphemeralJwtSecret()


def user_role_name(user: User) -> str:
    """Return the canonical string value of a user's RBAC role."""
    return user.role.value if isinstance(user.role, UserRole) else str(user.role)


def _jwt_secret() -> bytes:
    env_secret = os.getenv("CAATCH_JWT_SECRET", "").strip()
    if env_secret:
        return env_secret.encode("utf-8")
    environment = os.getenv("ENVIRONMENT", "dev").lower()
    if environment in {"staging", "prod", "production"}:
        raise RuntimeError(
            "CAATCH_JWT_SECRET must be explicitly configured in staging/prod"
        )
    return _EPHEMERAL_JWT_SECRET.get()


def _cookie_secure() -> bool:
    raw = os.getenv("COOKIE_SECURE", "").strip().lower()
    if raw in {"true", "1", "yes"}:
        return True
    if raw in {"false", "0", "no"}:
        return False
    return os.getenv("ENVIRONMENT", "dev").lower() in {"staging", "prod", "production"}


def normalize_email(email: str) -> str:
    return email.strip().lower()


def validate_password_strength(password: str) -> None:
    """Enforce NIST/OWASP-aligned password complexity without archaic special-char traps."""
    if len(password) < 10:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="Password must be at least 10 characters long.",
        )
    if len(password) > 128:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="Password must be 128 characters or fewer.",
        )
    has_upper = any(c.isupper() for c in password)
    has_lower = any(c.islower() for c in password)
    has_digit = any(c.isdigit() for c in password)
    if not (has_upper and has_lower and has_digit):
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="Password must include at least one uppercase letter, one lowercase letter, and one number.",
        )


def hash_password(password: str) -> str:
    """Hash a plaintext password using scrypt with a 16-byte CSPRNG salt."""
    salt = secrets.token_bytes(16)
    dk = hashlib.scrypt(
        password.encode("utf-8"),
        salt=salt,
        n=_SCRYPT_N,
        r=_SCRYPT_R,
        p=_SCRYPT_P,
        dklen=_SCRYPT_DKLEN,
    )
    salt_b64 = base64.urlsafe_b64encode(salt).decode("ascii")
    dk_b64 = base64.urlsafe_b64encode(dk).decode("ascii")
    return f"scrypt${_SCRYPT_N}${_SCRYPT_R}${_SCRYPT_P}${salt_b64}${dk_b64}"


def verify_password(password: str, stored_hash: str) -> bool:
    """Verify a password against a stored scrypt hash in constant time."""
    if not stored_hash or not stored_hash.startswith("scrypt$"):
        # Perform constant-time scrypt derivation to prevent timing side channels
        hashlib.scrypt(
            password.encode("utf-8"),
            salt=_TIMING_PAD_SALT,
            n=_SCRYPT_N,
            r=_SCRYPT_R,
            p=_SCRYPT_P,
            dklen=_SCRYPT_DKLEN,
        )
        return False
    try:
        _, n_s, r_s, p_s, salt_b64, dk_b64 = stored_hash.split("$", 5)
        salt = base64.urlsafe_b64decode(salt_b64.encode("ascii"))
        expected_dk = base64.urlsafe_b64decode(dk_b64.encode("ascii"))
        derived = hashlib.scrypt(
            password.encode("utf-8"),
            salt=salt,
            n=int(n_s),
            r=int(r_s),
            p=int(p_s),
            dklen=len(expected_dk),
        )
        return hmac.compare_digest(derived, expected_dk)
    except (ValueError, TypeError):
        return False


def verify_timing_consistent_fallback(password: str) -> None:
    """Run constant-time scrypt derivation on unknown/inactive accounts to prevent email enumeration."""
    derived = hashlib.scrypt(
        password.encode("utf-8"),
        salt=_TIMING_PAD_SALT,
        n=_SCRYPT_N,
        r=_SCRYPT_R,
        p=_SCRYPT_P,
        dklen=_SCRYPT_DKLEN,
    )
    hmac.compare_digest(derived, _TIMING_PAD_KEY)


async def hash_password_async(password: str) -> str:
    """Run memory-hard scrypt password hashing off the asyncio event loop."""
    return await asyncio.to_thread(hash_password, password)


async def verify_password_async(password: str, stored_hash: str) -> bool:
    """Run constant-time scrypt verification off the asyncio event loop."""
    return await asyncio.to_thread(verify_password, password, stored_hash)


async def verify_timing_consistent_fallback_async(password: str) -> None:
    """Run constant-time timing-pad scrypt off the asyncio event loop."""
    await asyncio.to_thread(verify_timing_consistent_fallback, password)


def _b64url_encode(data: bytes) -> str:
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode("ascii")


def _b64url_decode(segment: str) -> bytes:
    padding = "=" * (-len(segment) % 4)
    return base64.urlsafe_b64decode((segment + padding).encode("ascii"))


def create_access_token(
    user: User,
    *,
    ttl_seconds: int = _ACCESS_TOKEN_TTL_SECONDS,
) -> str:
    """Issue a signed HS256 JWT bound to `user.id`, `user.role`, and `user.token_version`."""
    now = int(time.time())
    header = {"alg": "HS256", "typ": "JWT"}
    payload: dict[str, Any] = {
        "iss": "caatch",
        "sub": str(user.id),
        "email": str(user.email),
        "role": str(getattr(user.role, "value", user.role)),
        "tv": int(user.token_version),
        "iat": now,
        "exp": now + max(1, ttl_seconds),
    }
    h_seg = _b64url_encode(json.dumps(header, separators=(",", ":")).encode("utf-8"))
    p_seg = _b64url_encode(json.dumps(payload, separators=(",", ":")).encode("utf-8"))
    signing_input = f"{h_seg}.{p_seg}".encode("ascii")
    sig = hmac.new(_jwt_secret(), signing_input, hashlib.sha256).digest()
    return f"{h_seg}.{p_seg}.{_b64url_encode(sig)}"


def decode_access_token(token: str) -> dict[str, Any] | None:
    """Validate HS256 signature, issuer, and expiration; return claims or None."""
    try:
        parts = token.split(".")
        if len(parts) != 3:
            return None
        h_seg, p_seg, s_seg = parts
        header = json.loads(_b64url_decode(h_seg).decode("utf-8"))
        if header.get("alg") != "HS256":
            return None
        signing_input = f"{h_seg}.{p_seg}".encode("ascii")
        expected_sig = hmac.new(_jwt_secret(), signing_input, hashlib.sha256).digest()
        actual_sig = _b64url_decode(s_seg)
        if not hmac.compare_digest(expected_sig, actual_sig):
            return None
        payload = json.loads(_b64url_decode(p_seg).decode("utf-8"))
        if payload.get("iss") != "caatch":
            return None
        exp = int(payload.get("exp", 0))
        if int(time.time()) >= exp:
            return None
        return payload if isinstance(payload, dict) else None
    except Exception:  # noqa: BLE001
        return None


def set_auth_cookies(response: Response, token: str) -> str:
    """Attach `HttpOnly` access cookie and readable double-submit CSRF cookie."""
    csrf_token = secrets.token_urlsafe(32)
    secure = _cookie_secure()
    response.set_cookie(
        key=ACCESS_COOKIE_NAME,
        value=token,
        httponly=True,
        secure=secure,
        samesite="lax",
        max_age=_ACCESS_TOKEN_TTL_SECONDS,
        path="/",
    )
    response.set_cookie(
        key=CSRF_COOKIE_NAME,
        value=csrf_token,
        httponly=False,
        secure=secure,
        samesite="lax",
        max_age=_ACCESS_TOKEN_TTL_SECONDS,
        path="/",
    )
    return csrf_token


def clear_auth_cookies(response: Response) -> None:
    response.delete_cookie(key=ACCESS_COOKIE_NAME, path="/")
    response.delete_cookie(key=CSRF_COOKIE_NAME, path="/")


def check_rate_limit(
    request: Request,
    *,
    action: str,
    max_requests: int = 15,
    window_seconds: int = 300,
    subject: str | None = None,
) -> None:
    """Enforce bounded-memory per-IP/subject sliding-window rate limits on sensitive endpoints."""
    rate_limiter.check(
        request,
        action=action,
        max_requests=max_requests,
        window_seconds=window_seconds,
        subject=subject,
    )


def _extract_token_and_source(request: Request) -> tuple[str | None, str]:
    auth_header = request.headers.get("Authorization", "")
    if auth_header.lower().startswith("bearer "):
        tok = auth_header[7:].strip()
        if tok:
            return tok, "bearer"
    cookie_tok = request.cookies.get(ACCESS_COOKIE_NAME)
    if cookie_tok:
        return cookie_tok, "cookie"
    return None, "none"


def _verify_csrf_if_cookie_mutating(request: Request, source: str) -> None:
    if source != "cookie":
        return
    if request.method.upper() in {"GET", "HEAD", "OPTIONS"}:
        return
    csrf_cookie = request.cookies.get(CSRF_COOKIE_NAME, "")
    csrf_header = request.headers.get(CSRF_HEADER_NAME, "")
    if (
        not csrf_cookie
        or not csrf_header
        or not hmac.compare_digest(csrf_cookie, csrf_header)
    ):
        log_security_event(
            "csrf_validation_failed",
            outcome="failure",
            client_ip=request.client.host if request.client else "unknown",
            details={"path": request.url.path, "method": request.method},
        )
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="CSRF verification failed. Please refresh the page and try again.",
        )


async def get_optional_current_user(
    request: Request,
    session: Annotated[AsyncSession, Depends(get_session)],
) -> User | None:
    """Return the authenticated active User if a valid JWT/cookie is present, else None."""
    token, source = _extract_token_and_source(request)
    if not token:
        return None
    claims = decode_access_token(token)
    if not claims:
        return None
    _verify_csrf_if_cookie_mutating(request, source)
    try:
        user_id = int(claims["sub"])
    except (KeyError, ValueError, TypeError):
        return None
    user = await session.get(User, user_id)
    if user is None or not user.is_active:
        return None
    if int(claims.get("tv", -1)) != int(user.token_version):
        return None
    return user


async def require_current_user(
    user: Annotated[User | None, Depends(get_optional_current_user)],
) -> User:
    if user is None:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Authentication required.",
            headers={"WWW-Authenticate": "Bearer"},
        )
    return user


async def require_moderator_or_admin(
    request: Request,
    user: Annotated[User | None, Depends(get_optional_current_user)],
) -> User:
    """Require an authenticated `admin` or `moderator` account."""
    if user is None:
        log_security_event(
            "rbac_unauthenticated",
            outcome="failure",
            client_ip=request.client.host if request.client else "unknown",
            details={"path": request.url.path, "required": "moderator_or_admin"},
        )
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Please sign in to access this page.",
        )
    role_val = user_role_name(user)
    if role_val not in {UserRole.ADMIN.value, UserRole.MODERATOR.value}:
        log_security_event(
            "rbac_forbidden",
            outcome="failure",
            user_email=str(user.email),
            user_role=role_val,
            client_ip=request.client.host if request.client else "unknown",
            details={"path": request.url.path, "required": "moderator_or_admin"},
        )
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="Admin or moderator permissions required.",
        )
    return user


async def require_admin(
    request: Request,
    user: Annotated[User | None, Depends(get_optional_current_user)],
) -> User:
    """Require an authenticated `admin` account."""
    if user is None:
        log_security_event(
            "rbac_unauthenticated",
            outcome="failure",
            client_ip=request.client.host if request.client else "unknown",
            details={"path": request.url.path, "required": "admin"},
        )
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Administrator authentication required.",
        )
    role_val = user_role_name(user)
    if role_val != UserRole.ADMIN.value:
        log_security_event(
            "rbac_forbidden",
            outcome="failure",
            user_email=str(user.email),
            user_role=role_val,
            client_ip=request.client.host if request.client else "unknown",
            details={"path": request.url.path, "required": "admin"},
        )
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="Administrator permissions required.",
        )
    return user


async def ensure_bootstrap_admin(session: AsyncSession) -> None:
    """Idempotently seed a bootstrap admin account when configured via environment."""
    email = os.getenv("BOOTSTRAP_ADMIN_EMAIL", "").strip().lower()
    password = os.getenv("BOOTSTRAP_ADMIN_PASSWORD", "").strip()
    name = os.getenv("BOOTSTRAP_ADMIN_NAME", "Caatch Admin").strip() or "Caatch Admin"
    if not email or not password:
        return
    existing = (
        await session.exec(select(User).where(col(User.email) == email))
    ).first()
    if existing is not None:
        if str(getattr(existing.role, "value", existing.role)) != UserRole.ADMIN.value:
            existing.role = UserRole.ADMIN
            session.add(existing)
            await session.commit()
        return
    admin = User(
        name=name,
        email=email,
        password_hash=await hash_password_async(password),
        role=UserRole.ADMIN,
        is_active=True,
        token_version=1,
    )
    session.add(admin)
    await session.commit()


def is_account_locked(user: User, *, now: datetime | None = None) -> bool:
    if user.locked_until is None:
        return False
    ref = (now or datetime.now(UTC)).replace(tzinfo=None)
    return user.locked_until > ref


def record_failed_login(user: User, *, now: datetime | None = None) -> None:
    ref = (now or datetime.now(UTC)).replace(tzinfo=None)
    user.failed_login_attempts = int(user.failed_login_attempts or 0) + 1
    if user.failed_login_attempts >= _MAX_FAILED_LOGINS:
        user.locked_until = ref + timedelta(minutes=_LOCKOUT_MINUTES)


def record_successful_login(user: User, *, now: datetime | None = None) -> None:
    ref = (now or datetime.now(UTC)).replace(tzinfo=None)
    user.failed_login_attempts = 0
    user.locked_until = None
    user.last_login_at = ref


class SecurityHeadersMiddleware:
    """Pure ASGI middleware attaching OWASP-recommended HTTP response security headers."""

    def __init__(self, app: ASGIApp) -> None:
        self.app = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return

        path = str(scope.get("path", ""))

        async def send_with_headers(message: Message) -> None:
            if message["type"] == "http.response.start":
                headers = MutableHeaders(scope=message)
                headers.setdefault("X-Content-Type-Options", "nosniff")
                headers.setdefault("X-Frame-Options", "DENY")
                headers.setdefault("X-Permitted-Cross-Domain-Policies", "none")
                headers.setdefault("Referrer-Policy", "strict-origin-when-cross-origin")
                headers.setdefault(
                    "Permissions-Policy",
                    "camera=(), microphone=(), geolocation=()",
                )
                if not path.startswith(("/docs", "/redoc", "/openapi.json")):
                    headers.setdefault(
                        "Content-Security-Policy",
                        "default-src 'none'; frame-ancestors 'none'; base-uri 'none'",
                    )
                if _cookie_secure():
                    headers.setdefault(
                        "Strict-Transport-Security",
                        "max-age=31536000; includeSubDomains",
                    )
                if path.startswith(("/api/auth", "/api/admin", "/api/users")):
                    headers.setdefault("Cache-Control", "no-store")
            await send(message)

        await self.app(scope, receive, send_with_headers)
