import asyncio
import json
import logging
from datetime import datetime, timezone

from faststream.rabbit import RabbitBroker
from sqlalchemy import select, update
from sqlalchemy.dialects.postgresql import insert as pg_insert

from app.config import settings
from app.database import AsyncSessionLocal
from app.models.outbox import OutboxEvent

logger = logging.getLogger(__name__)

MAX_RETRIES = 3
BATCH_SIZE = 50
PAYMENTS_EXCHANGE = "payments"
PAYMENTS_NEW_ROUTING_KEY = "payments.new"


async def _publish_batch(broker: RabbitBroker) -> None:
    async with AsyncSessionLocal() as session:
        async with session.begin():
            result = await session.execute(
                select(OutboxEvent)
                .where(
                    OutboxEvent.status.in_(["pending", "failed"]),
                    OutboxEvent.retries < MAX_RETRIES,
                )
                .order_by(OutboxEvent.created_at)
                .limit(BATCH_SIZE)
                .with_for_update(skip_locked=True)
            )
            events = result.scalars().all()

            if not events:
                return

            for event in events:
                try:
                    await broker.publish(
                        message=json.dumps(event.payload),
                        exchange=PAYMENTS_EXCHANGE,
                        routing_key=PAYMENTS_NEW_ROUTING_KEY,
                        content_type="application/json",
                    )
                    event.status = "processed"
                    event.processed_at = datetime.now(timezone.utc)
                    logger.info(
                        "outbox событие опубликовано: %s тип=%s",
                        event.id,
                        event.event_type,
                    )
                except Exception as exc:
                    event.retries += 1
                    if event.retries >= MAX_RETRIES:
                        event.status = "failed"
                        logger.error(
                            "outbox событие %s окончательно не доставлено после %d попыток: %s",
                            event.id,
                            event.retries,
                            exc,
                        )
                    else:
                        event.status = "failed"
                        logger.warning(
                            "outbox событие %s не доставлено (попытка %d/%d): %s",
                            event.id,
                            event.retries,
                            MAX_RETRIES,
                            exc,
                        )


async def run_outbox_publisher(broker: RabbitBroker) -> None:
    logger.info("outbox publisher запущен (интервал=%.1fс)", settings.outbox_poll_interval)
    while True:
        try:
            await _publish_batch(broker)
        except asyncio.CancelledError:
            logger.info("outbox publisher остановлен")
            raise
        except Exception as exc:
            logger.exception("ошибка в outbox publisher: %s", exc)

        await asyncio.sleep(settings.outbox_poll_interval)
