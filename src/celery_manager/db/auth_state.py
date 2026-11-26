"""Durable browser sessions and login backoff shared by all API processes."""
from datetime import datetime

from sqlalchemy import DateTime, Integer, String, Text
from sqlalchemy.orm import Mapped, mapped_column

from celery_manager.db.identity import label_text
from celery_manager.db.models import Base


class BrowserSession(Base):
    __tablename__ = "browser_sessions"
    session_id: Mapped[str] = mapped_column(String(64), primary_key=True)
    username: Mapped[str] = mapped_column(label_text(255), index=True)
    source: Mapped[str] = mapped_column(String(16))
    subject: Mapped[str | None] = mapped_column(label_text(255), nullable=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    expires_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), index=True)
    revoked_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    # Sign-in through the built-in OIDC flow only: the provider's refresh
    # token and the role last read with it.
    refresh_token: Mapped[str | None] = mapped_column(Text, nullable=True)
    role: Mapped[str | None] = mapped_column(String(16), nullable=True)
    roles_checked_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)


class LoginBackoff(Base):
    __tablename__ = "login_backoff"
    key: Mapped[str] = mapped_column(String(64), primary_key=True)
    attempts: Mapped[int] = mapped_column(Integer)
    blocked_until: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), index=True)
