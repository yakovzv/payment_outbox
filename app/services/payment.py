import logging
import uuid

from fastapi import HTTPException, status
from sqlalchemy.exc import IntegrityError

from app.models.outbox import OutboxEvent
from app.models.payment import Payment
from app.repositories.payment import PaymentRepository
from app.schemas.payment import PaymentCreate

logger = logging.getLogger(__name__)


class PaymentService:
    """Логика обработки платежей: идемпотентность, гонки, поиск."""

    def __init__(self, repository: PaymentRepository) -> None:
        self.repository = repository

    async def create_payment(
        self, body: PaymentCreate, idempotency_key: str
    ) -> Payment:
        existing_payment = await self.repository.get_by_idempotency_key(idempotency_key)
        if existing_payment:
            logger.info(
                "идемпотентный запрос key=%s — возвращаем payment_id=%s",
                idempotency_key,
                existing_payment.id,
            )
            return existing_payment

        payment = Payment(
            id=uuid.uuid4(),
            amount=body.amount,
            currency=body.currency.value,
            description=body.description,
            metadata_=body.metadata,
            status="pending",
            idempotency_key=idempotency_key,
            webhook_url=body.webhook_url,
        )

        outbox_event = OutboxEvent(
            id=uuid.uuid4(),
            event_type="payment.new",
            payload={"payment_id": str(payment.id)},
            status="pending",
            retries=0,
        )

        try:
            payment = await self.repository.create(payment, outbox_event)
        except IntegrityError:
            await self.repository.rollback()
            payment = await self.repository.get_by_idempotency_key(idempotency_key)
            if payment is None:
                logger.error(
                    "IntegrityError для key=%s, но платёж не найден",
                    idempotency_key,
                )
                raise HTTPException(
                    status_code=status.HTTP_409_CONFLICT,
                    detail="Конфликт: не удалось создать платёж",
                )
            logger.info(
                "гонка для key=%s — возвращаем payment_id=%s",
                idempotency_key,
                payment.id,
            )
            return payment

        logger.info("платёж создан: %s", payment.id)
        return payment

    async def get_payment(self, payment_id: uuid.UUID) -> Payment:
        payment = await self.repository.get_by_id(payment_id)
        if payment is None:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail=f"Платёж {payment_id} не найден",
            )
        return payment
