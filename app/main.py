"""FastAPI entrypoint with DB pool, payment client, and background worker lifecycle."""

from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager
import logging

from fastapi import FastAPI

from app.config import settings
from app.db import close_db_pool, init_db_pool
from app.payment_client import close_payment_client, init_payment_client
from app.routes import router
from app.workers import (
    reconcile_unknown_payments_once,
    recover_crashed_sagas_once,
    run_periodic_worker,
    sweep_expired_reservations_once,
)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s [%(name)s] %(message)s",
)


@asynccontextmanager
async def lifespan(_app: FastAPI):
    pool = await init_db_pool()
    await init_payment_client()

    stop_event = asyncio.Event()
    tasks = [
        asyncio.create_task(
            run_periodic_worker(
                "expiry_reaper",
                settings.expiry_sweep_interval_seconds,
                sweep_expired_reservations_once,
                pool,
                stop_event,
            )
        ),
        asyncio.create_task(
            run_periodic_worker(
                "payment_reconciler",
                settings.reconcile_interval_seconds,
                reconcile_unknown_payments_once,
                pool,
                stop_event,
            )
        ),
        asyncio.create_task(
            run_periodic_worker(
                "saga_crash_recovery",
                settings.recovery_interval_seconds,
                recover_crashed_sagas_once,
                pool,
                stop_event,
            )
        ),
    ]

    try:
        yield
    finally:
        stop_event.set()
        for t in tasks:
            t.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        await close_payment_client()
        await close_db_pool()


app = FastAPI(
    title="Omnichannel Inventory Reservation & Allocation Engine",
    version="1.0.0",
    lifespan=lifespan,
)
app.include_router(router)
