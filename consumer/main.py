import asyncio
import json
import logging
import random
import uuid
from datetime import datetime, timezone

import aio_pika
import httpx
from faststream import FastStream
from faststream.rabbit import RabbitBroker, RabbitExchange, RabbitQueue
from faststream.rabbit.schemas import ExchangeType
from sqlalchemy import select

from app.config import settings
from app.database import AsyncSessionLocal
from app.models.payment import Payment

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)-8s %(name)s — %(message)s",
)
logger = logging.getLogger(__name__)

PAYMENTS_EXCHANGE_NAME = "payments"
PAYMENTS_DLX_EXCHANGE_NAME = "payments.dlx"
PAYMENTS_NEW_QUEUE_NAME = "payments.new"
PAYMENTS_DEAD_QUEUE_NAME = "payments.dead"

WEBHOOK_MAX_RETRIES = 3

broker = RabbitBroker(url=settings.rabbitmq_url)
app = FastStream(broker)


async def _declare_topology() -> None:
    connection = await aio_pika.connect_robust(settings.rabbitmq_url)
    async with connection:
        channel = await connection.channel()

        payments_ex = await channel.declare_exchange(
            PAYMENTS_EXCHANGE_NAME, aio_pika.ExchangeType.DIRECT, durable=True
        )
        dlx_ex = await channel.declare_exchange(
            PAYMENTS_DLX_EXCHANGE_NAME, aio_pika.ExchangeType.FANOUT, durable=True
        )
        payments_queue = await channel.declare_queue(
            PAYMENTS_NEW_QUEUE_NAME,
            durable=True,
            arguments={"x-dead-letter-exchange": PAYMENTS_DLX_EXCHANGE_NAME},
        )
        await payments_queue.bind(payments_ex, routing_key=PAYMENTS_NEW_QUEUE_NAME)

        dead_queue = await channel.declare_queue(PAYMENTS_DEAD_QUEUE_NAME, durable=True)
        await dead_queue.bind(dlx_ex)

    logger.info("топология rmq готова")


@app.on_startup
async def on_startup() -> None:
    await _declare_topology()
    logger.info("consumer запущен")


async def _send_webhook(
    webhook_url: str,
    payment_id: uuid.UUID,
    payment_status: str,
    processed_at: datetime,
) -> None:
    payload = {
        "payment_id": str(payment_id),
        "status": payment_status,
        "processed_at": processed_at.isoformat(),
    }

    async with httpx.AsyncClient(timeout=10.0) as client:
        for attempt in range(WEBHOOK_MAX_RETRIES):
            try:
                response = await client.post(webhook_url, json=payload)
                response.raise_for_status()
                logger.info("webhook %s доставлен (попытка %d)", payment_id, attempt + 1)
                return
            except Exception as exc:
                wait = 2 ** attempt
                logger.warning("webhook %s попытка %d: %s, повтор через %dс", payment_id, attempt + 1, exc, wait)
                if attempt < WEBHOOK_MAX_RETRIES - 1:
                    await asyncio.sleep(wait)

    logger.error("webhook %s — все попытки исчерпаны, пишем в dlq", payment_id)
    await _publish_to_dlq(payload)


async def _publish_to_dlq(payload: dict) -> None:
    try:
        await broker.publish(
            message=json.dumps(payload),
            exchange=PAYMENTS_DLX_EXCHANGE_NAME,
            routing_key="",
            content_type="application/json",
        )
        logger.info("dlq: %s", payload)
    except Exception as exc:
        logger.exception("не удалось записать в dlq: %s", exc)


async def _process_payment(pid: uuid.UUID) -> str:
    delay = random.uniform(2, 5)
    await asyncio.sleep(delay)
    outcome = "succeeded" if random.random() < 0.9 else "failed"
    logger.info("платёж %s — %s за %.2fс", pid, outcome, delay)
    return outcome


async def _update_payment_status(
    pid: uuid.UUID,
    new_status: str,
    processed_at: datetime,
) -> Payment | None:
    async with AsyncSessionLocal() as session:
        async with session.begin():
            result = await session.execute(select(Payment).where(Payment.id == pid))
            payment = result.scalar_one_or_none()
            if payment is None:
                logger.error("платёж %s не найден в бд", pid)
                return None
            payment.status = new_status
            payment.processed_at = processed_at
        await session.refresh(payment)
        return payment


payments_queue = RabbitQueue(
    name=PAYMENTS_NEW_QUEUE_NAME,
    durable=True,
    arguments={"x-dead-letter-exchange": PAYMENTS_DLX_EXCHANGE_NAME},
)

payments_exchange = RabbitExchange(
    name=PAYMENTS_EXCHANGE_NAME,
    type=ExchangeType.DIRECT,
    durable=True,
)


@broker.subscriber(payments_queue, payments_exchange)
async def handle_payment_new(body: dict) -> None:
    try:
        pid = uuid.UUID(body["payment_id"])
    except (KeyError, ValueError) as exc:
        logger.error("кривое сообщение: %s — %r", exc, body)
        return

    logger.info("получен платёж %s", pid)

    outcome = await _process_payment(pid)
    processed_at = datetime.now(timezone.utc)

    payment = await _update_payment_status(pid, outcome, processed_at)
    if payment is None:
        return

    if payment.webhook_url:
        await _send_webhook(payment.webhook_url, pid, outcome, processed_at)
    else:
        logger.debug("нет webhook для %s", pid)


if __name__ == "__main__":
    asyncio.run(app.run())