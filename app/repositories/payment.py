import uuid

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.models.outbox import OutboxEvent
from app.models.payment import Payment


class PaymentRepository:
    """Инкапсулирует всю работу с БД для платежей и связанных outbox-событий."""

    def __init__(self, db: AsyncSession) -> None:
        self.db = db

    async def get_by_id(self, payment_id: uuid.UUID) -> Payment | None:
        result = await self.db.execute(select(Payment).where(Payment.id == payment_id))
        return result.scalar_one_or_none()

    async def get_by_idempotency_key(self, idempotency_key: str) -> Payment | None:
        result = await self.db.execute(
            select(Payment).where(Payment.idempotency_key == idempotency_key)
        )
        return result.scalar_one_or_none()

    async def create(self, payment: Payment, outbox_event: OutboxEvent) -> Payment:
        """Атомарно сохраняет платёж и outbox-событие.

        Может бросить ``sqlalchemy.exc.IntegrityError`` при гонке по
        idempotency_key — обработка на уровне сервиса.
        """
        self.db.add(payment)
        self.db.add(outbox_event)
        await self.db.commit()
        await self.db.refresh(payment)
        return payment

    async def rollback(self) -> None:
        await self.db.rollback()
