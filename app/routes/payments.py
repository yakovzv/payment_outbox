import uuid
from typing import Annotated

from fastapi import APIRouter, Depends, Header, HTTPException, status

from app.api.deps import APIKeyDep, DBSession
from app.repositories.payment import PaymentRepository
from app.schemas.payment import PaymentCreate, PaymentCreateResponse, PaymentResponse
from app.services.payment import PaymentService

router = APIRouter(prefix="/api/v1/payments", tags=["payments"])


def get_payment_service(db: DBSession) -> PaymentService:
    return PaymentService(PaymentRepository(db))


PaymentServiceDep = Annotated[PaymentService, Depends(get_payment_service)]


@router.post(
    "",
    status_code=status.HTTP_202_ACCEPTED,
    response_model=PaymentCreateResponse,
    summary="Create a new payment",
)
async def create_payment(
    body: PaymentCreate,
    service: PaymentServiceDep,
    _: APIKeyDep,
    idempotency_key: Annotated[str | None, Header()] = None,
) -> PaymentCreateResponse:
    if not idempotency_key:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail="Заголовок Idempotency-Key обязателен",
        )

    payment = await service.create_payment(body, idempotency_key)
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
    service: PaymentServiceDep,
    _: APIKeyDep,
) -> PaymentResponse:
    payment = await service.get_payment(payment_id)
    return PaymentResponse.model_validate(payment)
