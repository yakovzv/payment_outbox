import asyncio
import logging
import logging.config
from contextlib import asynccontextmanager
from typing import AsyncGenerator

import aio_pika
from fastapi import FastAPI
from faststream.rabbit import RabbitBroker, RabbitExchange, RabbitQueue
from faststream.rabbit.schemas import ExchangeType

from app.routes.payments import router as payments_router
from app.config import settings
from app.outbox.publisher import run_outbox_publisher

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)-8s %(name)s — %(message)s",
)
logger = logging.getLogger(__name__)


PAYMENTS_EXCHANGE = RabbitExchange(
    name="payments",
    type=ExchangeType.DIRECT,
    durable=True,
)
PAYMENTS_DLX_EXCHANGE = RabbitExchange(
    name="payments.dlx",
    type=ExchangeType.FANOUT,
    durable=True,
)
PAYMENTS_NEW_QUEUE = RabbitQueue(
    name="payments.new",
    durable=True,
    arguments={"x-dead-letter-exchange": "payments.dlx"},
)
PAYMENTS_DEAD_QUEUE = RabbitQueue(
    name="payments.dead",
    durable=True,
)

broker = RabbitBroker(url=settings.rabbitmq_url)


async def _declare_rabbit_topology() -> None:
    """Declare exchanges and queues using raw aio-pika to ensure DLX binding."""
    connection = await aio_pika.connect_robust(settings.rabbitmq_url)
    async with connection:
        channel = await connection.channel()
        # Main exchange
        payments_ex = await channel.declare_exchange(
            "payments", aio_pika.ExchangeType.DIRECT, durable=True
        )
        # DLX exchange
        dlx_ex = await channel.declare_exchange(
            "payments.dlx", aio_pika.ExchangeType.FANOUT, durable=True
        )
        # Main queue with DLX argument
        payments_queue = await channel.declare_queue(
            "payments.new",
            durable=True,
            arguments={"x-dead-letter-exchange": "payments.dlx"},
        )
        await payments_queue.bind(payments_ex, routing_key="payments.new")
        # Dead-letter queue bound to DLX
        dead_queue = await channel.declare_queue("payments.dead", durable=True)
        await dead_queue.bind(dlx_ex)
        logger.info("топология rmq готова")


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncGenerator[None, None]:
    logger.info("сервис запускается…")

    await _declare_rabbit_topology()

    await broker.connect()
    logger.info("broker подключён")

    publisher_task = asyncio.create_task(
        run_outbox_publisher(broker),
        name="outbox-publisher",
    )
    logger.info("outbox publisher запущен")

    try:
        yield
    finally:
        logger.info("сервис останавливается…")
        publisher_task.cancel()
        try:
            await publisher_task
        except asyncio.CancelledError:
            pass
        await broker.close()
        logger.info("остановка завершена")


app = FastAPI(
    title="Payment Service",
    description="Async payment microservice with Outbox pattern and RabbitMQ",
    version="1.0.0",
    lifespan=lifespan,
)

app.include_router(payments_router)


@app.get("/health", tags=["health"])
async def health_check() -> dict:
    return {"status": "ok"}
