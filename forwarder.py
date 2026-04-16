"""
Home Assistant WebSocket -> TimescaleDB forwarder.

Subscribes to HA state_changed events, filters to configured entities,
and inserts readings into a TimescaleDB hypertable.
"""

import asyncio
import json
import logging
import os
import signal
from datetime import datetime, timezone

import aiohttp
import asyncpg

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
)
logger = logging.getLogger(__name__)

HA_URL = os.environ["HA_URL"]
HA_TOKEN = os.environ["HA_TOKEN"]
DATABASE_URL = os.environ["DATABASE_URL"]
ENTITIES = {e.strip() for e in os.environ.get("ENTITIES", "").split(",") if e.strip()}

INIT_SQL = """
CREATE TABLE IF NOT EXISTS sensor_readings (
    time        TIMESTAMPTZ NOT NULL,
    entity_id   TEXT        NOT NULL,
    state       DOUBLE PRECISION,
    raw_state   TEXT
);
SELECT create_hypertable('sensor_readings', 'time', if_not_exists => TRUE);
"""

INSERT_SQL = """
INSERT INTO sensor_readings (time, entity_id, state, raw_state)
VALUES ($1, $2, $3, $4)
"""


def parse_float(value: str) -> float | None:
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


async def ha_websocket(pool: asyncpg.Pool) -> None:
    """Connect to HA WebSocket API and forward state changes."""
    async with aiohttp.ClientSession() as session:
        async with session.ws_connect(HA_URL) as ws:
            # Authenticate
            msg = await ws.receive_json()
            if msg["type"] != "auth_required":
                raise RuntimeError(f"Expected auth_required, got {msg['type']}")

            await ws.send_json({"type": "auth", "access_token": HA_TOKEN})
            msg = await ws.receive_json()
            if msg["type"] != "auth_ok":
                raise RuntimeError(f"Auth failed: {msg}")
            logger.info("Authenticated with Home Assistant")

            # Subscribe to state_changed events
            await ws.send_json({"id": 1, "type": "subscribe_events", "event_type": "state_changed"})
            msg = await ws.receive_json()
            if not msg.get("success"):
                raise RuntimeError(f"Subscription failed: {msg}")
            logger.info("Subscribed (filtering %d entities)", len(ENTITIES))

            # Process events
            async for ws_msg in ws:
                if ws_msg.type in (aiohttp.WSMsgType.CLOSED, aiohttp.WSMsgType.ERROR):
                    break
                if ws_msg.type != aiohttp.WSMsgType.TEXT:
                    continue

                data = json.loads(ws_msg.data)
                if data.get("type") != "event":
                    continue

                new_state = data["event"]["data"].get("new_state")
                if new_state is None:
                    continue

                entity_id = new_state["entity_id"]
                if ENTITIES and entity_id not in ENTITIES:
                    continue

                state_value = new_state["state"]
                if state_value in ("unavailable", "unknown"):
                    continue

                last_changed = new_state.get("last_changed")
                ts = datetime.fromisoformat(last_changed) if last_changed else datetime.now(timezone.utc)

                await pool.execute(INSERT_SQL, ts, entity_id, parse_float(state_value), state_value)
                logger.debug("%s = %s", entity_id, state_value)


async def main() -> None:
    pool = await asyncpg.create_pool(DATABASE_URL)
    async with pool.acquire() as conn:
        await conn.execute(INIT_SQL)
    logger.info("Database initialised")

    loop = asyncio.get_running_loop()
    stop = loop.create_future()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, stop.set_result, None)

    while not stop.done():
        try:
            await ha_websocket(pool)
        except Exception:
            logger.exception("WebSocket disconnected, reconnecting in 10s")
            try:
                await asyncio.wait_for(stop, timeout=10)
            except asyncio.TimeoutError:
                continue
            break

    await pool.close()
    logger.info("Shutdown complete")


if __name__ == "__main__":
    asyncio.run(main())
