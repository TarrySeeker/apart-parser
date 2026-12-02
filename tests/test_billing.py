import asyncio
from datetime import timedelta

from sqlalchemy import func, select

from app import billing
from app.db import Payment, User


async def _pay(sm, charge="ch-1", user_id=42, days=30):
    async with sm() as s:
        return await billing.apply_payment(s, user_id=user_id, telegram_charge_id=charge, provider_charge_id=None,
                                           currency="XTR", amount=250, days=days, payload=f"sub:{days}")


async def test_trial_only_on_first_start(sessionmaker):
    async with sessionmaker() as s:
        u = await billing.ensure_user(s, 1, username="a", trial_days=3)
        first = u.active_until
        await s.commit()
    async with sessionmaker() as s:
        u = await billing.ensure_user(s, 1, username="b", trial_days=3)
        await s.commit()
    assert u.active_until == first and u.username == "b"


async def test_payment_idempotent(sessionmaker):
    until1, applied1 = await _pay(sessionmaker)
    until2, applied2 = await _pay(sessionmaker)  # Telegram прислал тот же апдейт повторно
    assert applied1 and not applied2
    assert until1 == until2
    async with sessionmaker() as s:
        assert await s.scalar(select(func.count()).select_from(Payment)) == 1


async def test_payment_concurrent_duplicates(sessionmaker):
    results = await asyncio.gather(*(_pay(sessionmaker) for _ in range(5)))
    assert sum(applied for _u, applied in results) == 1


async def test_payment_extends_from_current_end(sessionmaker):
    async with sessionmaker() as s:
        await billing.ensure_user(s, 42, trial_days=3)
        await s.commit()
    until1, _ = await _pay(sessionmaker, "a")
    until2, _ = await _pay(sessionmaker, "b")
    assert until2 - until1 == timedelta(days=30)


async def test_refund(sessionmaker):
    until, _ = await _pay(sessionmaker, "r")
    async with sessionmaker() as s:
        assert (await billing.refund_payment(s, "r")) is not None
    async with sessionmaker() as s:
        assert (await billing.refund_payment(s, "r")) is None  # повтор ничего не меняет
        user = await s.get(User, 42)
        assert user.active_until < until
