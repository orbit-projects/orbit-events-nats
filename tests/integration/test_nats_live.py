"""Opt-in integration checks against an existing NATS JetStream test stream."""

from __future__ import annotations

import asyncio
import os
from typing import Any
from uuid import uuid4

import pytest
from orbit.events import Event

from orbit_events_nats import NatsConfig, NatsEventTransport


@pytest.mark.live
def test_publish_and_consume_event_with_jetstream() -> None:
    """JetStream stores a published event and delivers it to a durable consumer."""
    asyncio.run(_publish_and_consume_event())


async def _publish_and_consume_event() -> None:
    server = os.environ.get("ORBIT_NATS_URL")
    stream = os.environ.get("ORBIT_NATS_STREAM")
    if not server or not stream:
        pytest.skip("Set ORBIT_NATS_URL and ORBIT_NATS_STREAM for an isolated JetStream test.")

    suffix = uuid4().hex
    subject_prefix = f"orbit.integration.{suffix}"
    event_name = f"probe.{suffix}"
    transport = NatsEventTransport(
        NatsConfig(
            servers=(server,),
            stream=stream,
            subject_prefix=subject_prefix,
            durable_prefix=f"orbit-{suffix}",
            connect_timeout_seconds=5,
            publish_timeout_seconds=10,
        )
    )
    received = asyncio.Event()
    messages: list[Event[Any]] = []

    async def handler(event: Event[Any]) -> None:
        messages.append(event)
        received.set()

    try:
        await transport.subscribe(event_name, handler)
        await transport.publish(Event(name=event_name, payload={"probe": suffix}))
        await asyncio.wait_for(received.wait(), timeout=15)
        assert len(messages) == 1
        assert messages[0].name == event_name
        assert messages[0].payload == {"probe": suffix}
    finally:
        await transport.close()
