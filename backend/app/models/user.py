"""User account, role-based access control (RBAC), and authentication schemas."""

from datetime import UTC, datetime
from enum import StrEnum

from pydantic import BaseModel, EmailStr, NaiveDatetime
from pydantic import Field as PydanticField
from sqlmodel import AutoString, Field, SQLModel


class UserRole(StrEnum):
    USER = "user"
    MODERATOR = "moderator"
    ADMIN = "admin"


class UserBase(SQLModel):
    model_config = {"use_enum_values": True}

    name: str = Field(min_length=1, max_length=120)
    email: EmailStr = Field(unique=True, index=True)


class User(UserBase, table=True):
    id: int | None = Field(default=None, primary_key=True)
    password_hash: str = Field(default="", max_length=256)
    role: UserRole = Field(default=UserRole.USER, sa_type=AutoString, index=True)
    is_active: bool = Field(default=True)
    token_version: int = Field(default=1)
    failed_login_attempts: int = Field(default=0)
    locked_until: NaiveDatetime | None = Field(default=None, nullable=True)
    created_at: NaiveDatetime = Field(
        default_factory=lambda: datetime.now(UTC).replace(tzinfo=None)
    )
    last_login_at: NaiveDatetime | None = Field(default=None, nullable=True)


class UserCreate(BaseModel):
    name: str = PydanticField(min_length=1, max_length=120)
    email: EmailStr
    password: str = PydanticField(min_length=10, max_length=128)
    role: UserRole = UserRole.USER


class UserRead(SQLModel):
    model_config = {"use_enum_values": True}

    id: int
    name: str
    email: EmailStr
    role: UserRole
    is_active: bool
    created_at: NaiveDatetime
    last_login_at: NaiveDatetime | None = None


class RegisterRequest(BaseModel):
    """Public self-registration payload — intentionally omits `role` to prevent escalation."""

    name: str = PydanticField(min_length=1, max_length=120)
    email: EmailStr
    password: str = PydanticField(min_length=10, max_length=128)


class LoginRequest(BaseModel):
    email: EmailStr
    password: str = PydanticField(min_length=1, max_length=128)


class ProfileUpdateRequest(BaseModel):
    name: str = PydanticField(min_length=1, max_length=120)


class PasswordChangeRequest(BaseModel):
    current_password: str = PydanticField(min_length=1, max_length=128)
    new_password: str = PydanticField(min_length=10, max_length=128)


class AdminUserUpdateRequest(BaseModel):
    role: UserRole | None = None
    is_active: bool | None = None
