import logging
import uuid
from typing import Annotated

from fastapi import APIRouter, Header, HTTPException, status
from sqlalchemy import select
from sqlalchemy.exc import IntegrityError

from app.api.deps import APIKeyDep, DBSession
from app.models.outbox import OutboxEvent
from app.models.payment import Payment
from app.schemas.payment import PaymentCreate, PaymentCreateResponse, PaymentResponse

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/api/v1/payments", tags=["payments"])


@router.post(
    "",
    status_code=status.HTTP_202_ACCEPTED,
    response_model=PaymentCreateResponse,
    summary="Create a new payment",
)
async def create_payment(
    body: PaymentCreate,
    db: DBSession,
    _: APIKeyDep,
    idempotency_key: Annotated[str | None, Header()] = None,
) -> PaymentCreateResponse:
    if not idempotency_key:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail="Заголовок Idempotency-Key обязателен",
        )

    existing = await db.execute(
        select(Payment).where(Payment.idempotency_key == idempotency_key)
    )
    existing_payment = existing.scalar_one_or_none()
    if existing_payment:
        logger.info(
            "идемпотентный запрос key=%s — возвращаем payment_id=%s",
            idempotency_key,
            existing_payment.id,
        )
        return PaymentCreateResponse(
            payment_id=existing_payment.id,
            status=existing_payment.status,
            created_at=existing_payment.created_at,
        )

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
        db.add(payment)
        db.add(outbox_event)
        await db.commit()
        await db.refresh(payment)
    except IntegrityError:
        await db.rollback()
        result = await db.execute(
            select(Payment).where(Payment.idempotency_key == idempotency_key)
        )
        payment = result.scalar_one_or_none()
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

    logger.info("платёж создан: %s", payment.id)
    return PaymentCreateResponse(
        payment_id=payment.id,
        status=payment.status,
        created_at=payment.created_at,
    )


@router.get(
    "/{payment_id}",
    response_model=PaymentResponse,
    summary="Get payment by ID",
)
async def get_payment(
    payment_id: uuid.UUID,
    db: DBSession,
    _: APIKeyDep,
) -> PaymentResponse:
    result = await db.execute(select(Payment).where(Payment.id == payment_id))
    payment = result.scalar_one_or_none()
    if payment is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Платёж {payment_id} не найден",
        )
    return PaymentResponse.model_validate(payment)
