"""Подписка. Все изменения — в одной транзакции под блокировкой строки пользователя;
повтор того же платежа (тот же telegram_charge_id) ничего не меняет."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

from sqlalchemy import select
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession

from app.db import Payment, User


def now() -> datetime:
    return datetime.now(UTC)


async def ensure_user(session: AsyncSession, user_id: int, *, username: str | None = None,
                      first_name: str | None = None, language_code: str | None = None,
                      trial_days: int = 0) -> User:
    """Создать пользователя с пробным периодом или обновить профиль. Пробный период — только при создании."""
    stmt = (insert(User)
            .values(id=user_id, username=username, first_name=first_name, language_code=language_code,
                    active_until=now() + timedelta(days=trial_days) if trial_days else None)
            .on_conflict_do_update(index_elements=[User.id],
                                   set_={"username": username, "first_name": first_name,
                                         "language_code": language_code, "is_blocked": False})
            .returning(User))
    return (await session.execute(stmt)).scalar_one()


async def apply_payment(session: AsyncSession, *, user_id: int, telegram_charge_id: str,
                        provider_charge_id: str | None, currency: str, amount: int, days: int,
                        payload: str) -> tuple[datetime, bool]:
    """Продлить подписку. Возвращает (активна до, применён ли платёж сейчас)."""
    async with session.begin():
        await session.execute(insert(User).values(id=user_id).on_conflict_do_nothing())
        user = (await session.execute(select(User).where(User.id == user_id).with_for_update())).scalar_one()
        inserted = (await session.execute(
            insert(Payment)
            .values(user_id=user_id, telegram_charge_id=telegram_charge_id, provider_charge_id=provider_charge_id,
                    currency=currency, amount=amount, days=days, payload=payload)
            .on_conflict_do_nothing(index_elements=[Payment.telegram_charge_id])
            .returning(Payment.id))).scalar_one_or_none()
        if inserted is None:
            return user.active_until, False
        base = max(user.active_until or now(), now())
        user.active_until = base + timedelta(days=days)
        return user.active_until, True


async def refund_payment(session: AsyncSession, telegram_charge_id: str) -> Payment | None:
    """Отметить возврат и снять оплаченные дни. Повторный вызов — без изменений (None)."""
    async with session.begin():
        payment = (await session.execute(
            select(Payment).where(Payment.telegram_charge_id == telegram_charge_id).with_for_update())).scalar_one_or_none()
        if payment is None or payment.status != "paid":
            return None
        user = (await session.execute(select(User).where(User.id == payment.user_id).with_for_update())).scalar_one()
        payment.status = "refunded"
        payment.refunded_at = now()
        if user.active_until:
            user.active_until = max(now(), user.active_until - timedelta(days=payment.days))
        return payment


def is_active(user: User | None) -> bool:
    return bool(user and user.active_until and user.active_until > now())
