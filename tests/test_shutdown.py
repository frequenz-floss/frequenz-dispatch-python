# License: MIT
# Copyright © 2025 Frequenz Energy-as-a-Service GmbH

"""Tests that stopping the dispatcher cleans everything it started up again."""

import asyncio
from collections.abc import Awaitable, Callable
from contextlib import suppress
from dataclasses import replace
from datetime import datetime, timedelta, timezone
from typing import cast

import async_solipsism
import pytest
from frequenz.channels import Broadcast, Receiver, Sender
from frequenz.client.dispatch.recurrence import RecurrenceRule
from frequenz.client.dispatch.test.generator import DispatchGenerator
from frequenz.client.dispatch.types import Dispatch as BaseDispatch
from frequenz.client.dispatch.types import DispatchId
from frequenz.sdk.actor import Actor
from pytest import fixture
from typing_extensions import override

from frequenz.dispatch import ActorDispatcher, Dispatch, DispatchInfo
from frequenz.dispatch._actor_dispatcher import DispatchActorId
from frequenz.dispatch._stopping import cancel_service, stop_actors

_TIMEOUT = 30.0
"""How long to wait for a shutdown before calling it a hang.

The tests run on a simulated clock, so this is not real waiting time, it only
turns a hang into a failed test instead of a test that never ends.
"""

_SLOW_STOP = 5.0
"""How long an actor in these tests takes to stop, in simulated seconds.

Stopping is deliberately slow, so that a caller that stops an actor without
waiting for it fails these tests instead of passing by luck.
"""

_ActorFactory = Callable[[DispatchInfo, Receiver[DispatchInfo]], Awaitable[Actor]]


@fixture
def event_loop_policy() -> async_solipsism.EventLoopPolicy:
    """Set the event loop policy to use async_solipsism."""
    policy = async_solipsism.EventLoopPolicy()
    asyncio.set_event_loop_policy(policy)
    return policy


def _now() -> datetime:
    """Return the current time in UTC."""
    return datetime.now(tz=timezone.utc)


class _SleepingActor(Actor):
    """An actor that runs until it is stopped, and is slow to stop."""

    def __init__(
        self, initial_dispatch: DispatchInfo, receiver: Receiver[DispatchInfo]
    ) -> None:
        """Initialize the actor.

        Args:
            initial_dispatch: The dispatch that started this actor.
            receiver: The receiver for dispatch updates.
        """
        super().__init__(name="SleepingActor")
        self.initial_dispatch = initial_dispatch
        self.receiver = receiver

    async def _run(self) -> None:
        try:
            while True:
                await asyncio.sleep(1)
        finally:
            await asyncio.sleep(_SLOW_STOP)


class _FailingStopActor(_SleepingActor):
    """An actor that fails to stop, and keeps running when asked to stop."""

    @override
    async def stop(self, msg: str | None = None) -> None:
        """Fail to stop.

        Args:
            msg: The message that was meant for the actor.

        Raises:
            RuntimeError: Always.
        """
        raise RuntimeError("Stopping this actor fails on purpose")

    async def force_stop(self) -> None:
        """Stop the actor for real, so a test can clean it up."""
        await super(_SleepingActor, self).stop("Test over")


class _FailingCleanupActor(_SleepingActor):
    """An actor whose own cleanup fails when it is stopped."""

    @override
    async def _run(self) -> None:
        try:
            while True:
                await asyncio.sleep(1)
        finally:
            raise RuntimeError("The cleanup of this actor fails on purpose")


def _recording_factory(
    actors: list[Actor], *, first_fails_to_stop: bool = False
) -> _ActorFactory:
    """Return an actor factory that records every actor it creates.

    Args:
        actors: The list to record the created actors in.
        first_fails_to_stop: Whether the first actor should fail to stop.

    Returns:
        The actor factory.
    """

    async def factory(
        initial_dispatch: DispatchInfo, receiver: Receiver[DispatchInfo]
    ) -> Actor:
        actor: Actor
        if first_fails_to_stop and not actors:
            actor = _FailingStopActor(initial_dispatch, receiver)
        else:
            actor = _SleepingActor(initial_dispatch, receiver)
        actors.append(actor)
        return actor

    return factory


def _started_dispatch(
    generator: DispatchGenerator,
    dispatch_type: str,
    dispatch_id: int = 1,
    *,
    active: bool = True,
) -> BaseDispatch:
    """Return a dispatch of the given type that is running right now.

    Args:
        generator: The generator to create the dispatch with.
        dispatch_type: The type of the dispatch.
        dispatch_id: The ID of the dispatch.
        active: Whether the dispatch is active. An inactive one is a stop.

    Returns:
        A started dispatch, or a stop for one.
    """
    return replace(
        generator.generate_dispatch(),
        id=DispatchId(dispatch_id),
        type=dispatch_type,
        active=active,
        dry_run=False,
        start_time=_now() - timedelta(minutes=1),
        duration=timedelta(minutes=10),
        recurrence=RecurrenceRule(),
    )


def _channel_of(service: ActorDispatcher, dispatch_id: int) -> Broadcast[DispatchInfo]:
    """Return the update channel of the actor for the given dispatch.

    Args:
        service: The actor dispatcher that started the actor.
        dispatch_id: The ID of the dispatch the actor was started for.

    Returns:
        The channel the actor gets its dispatch updates from.
    """
    # pylint: disable-next=protected-access
    status = service._actors[DispatchActorId(dispatch_id)]
    assert status.actor_and_channel is not None
    return status.actor_and_channel.channel


async def _running_actor_dispatcher(
    factory: _ActorFactory, dispatch_ids: tuple[int, ...]
) -> tuple[ActorDispatcher, Sender[Dispatch]]:
    """Return a started actor dispatcher with one actor per given dispatch.

    Args:
        factory: The factory to create the actors with.
        dispatch_ids: The IDs of the dispatches to start actors for.

    Returns:
        The actor dispatcher and the sender its dispatches come from.
    """
    channel = Broadcast[Dispatch](name="shutdown test channel")
    service = ActorDispatcher(
        actor_factory=factory,
        running_status_receiver=channel.new_receiver(),
        dispatch_identity=lambda dispatch: DispatchActorId(dispatch.id),
    )
    service.start()
    await asyncio.sleep(1)

    generator = DispatchGenerator()
    sender = channel.new_sender()
    for dispatch_id in dispatch_ids:
        await sender.send(
            Dispatch(_started_dispatch(generator, "SHUTDOWN_TEST", dispatch_id))
        )
        await asyncio.sleep(1)

    return service, sender


async def test_stopping_actor_dispatcher_stops_its_actors() -> None:
    """Test that stopping the actor dispatcher stops the actors it started."""
    actors: list[Actor] = []
    service, _ = await _running_actor_dispatcher(_recording_factory(actors), (1,))

    assert len(actors) == 1
    assert actors[0].is_running is True

    await asyncio.wait_for(service.stop(), timeout=_TIMEOUT)

    assert actors[0].is_running is False


async def test_actor_dispatcher_stops_every_actor_even_if_one_fails(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Test that one actor failing to stop does not keep another one running."""
    actors: list[Actor] = []
    service, _ = await _running_actor_dispatcher(
        _recording_factory(actors, first_fails_to_stop=True), (1, 2)
    )

    assert len(actors) == 2
    assert actors[0].is_running is True
    assert actors[1].is_running is True

    failing_channel = _channel_of(service, 1)

    # The failure is reported here, not raised while the service was stopping.
    with pytest.raises(BaseExceptionGroup) as stop_error:
        await asyncio.wait_for(service.stop(), timeout=_TIMEOUT)

    assert [type(error) for error in stop_error.value.exceptions] == [RuntimeError]
    assert actors[1].is_running is False
    assert failing_channel.is_closed is True
    # pylint: disable-next=protected-access
    assert service._actors == {}
    assert "Failed to stop actor" in caplog.text

    # The failing actor was never stopped, so stop it for real.
    await asyncio.wait_for(
        cast(_FailingStopActor, actors[0]).force_stop(), timeout=_TIMEOUT
    )


async def test_actor_dispatcher_stop_keeps_the_cancellation() -> None:
    """Test that an actor failing to stop does not swallow the cancellation."""
    actors: list[Actor] = []
    service, _ = await _running_actor_dispatcher(
        _recording_factory(actors, first_fails_to_stop=True), (1,)
    )

    assert len(actors) == 1
    task = next(iter(service.tasks))

    with pytest.raises(BaseExceptionGroup):
        await asyncio.wait_for(service.stop(), timeout=_TIMEOUT)

    # The actor failing to stop is reported, but the task is still cancelled:
    # the report must not take the place of the cancellation.
    assert task.cancelled() is True

    await asyncio.wait_for(
        cast(_FailingStopActor, actors[0]).force_stop(), timeout=_TIMEOUT
    )


async def test_cancel_while_stopping_an_actor_closes_its_channel() -> None:
    """Test that a cancel while an actor stops still closes its channel."""
    actors: list[Actor] = []
    service, sender = await _running_actor_dispatcher(_recording_factory(actors), (1,))
    channel = _channel_of(service, 1)

    # A stop event takes the actor out of the dispatcher's own bookkeeping, so
    # from here on nothing else could close its channel any more.
    await sender.send(
        Dispatch(_started_dispatch(DispatchGenerator(), "SHUTDOWN_TEST", active=False))
    )
    await asyncio.sleep(2)

    assert channel.is_closed is False
    assert actors[0].is_running is True

    # The actor is half way through stopping, and now the dispatcher itself is
    # asked to stop.
    await asyncio.wait_for(service.stop(), timeout=_TIMEOUT)

    assert channel.is_closed is True

    await asyncio.sleep(_SLOW_STOP)
    assert actors[0].is_running is False


async def test_stopping_actors_survives_a_pending_cancellation() -> None:
    """Test that a cancellation already pending cannot leave an actor behind."""
    dispatch = Dispatch(_started_dispatch(DispatchGenerator(), "SHUTDOWN_TEST"))
    channel = Broadcast[DispatchInfo](name="pending cancellation test channel")
    actor = _SleepingActor(
        DispatchInfo(target=dispatch.target, dry_run=False, options={}, _src=dispatch),
        channel.new_receiver(),
    )
    actor.start()
    await asyncio.sleep(1)

    assert actor.is_running is True

    async def stopping() -> None:
        current = asyncio.current_task()
        assert current is not None
        # Pending from here on: the very next await raises it, before the
        # actor has been asked to stop anything.
        current.cancel()
        await stop_actors([(actor, channel)], "The actor dispatcher was stopped")

    task = asyncio.create_task(stopping())
    with pytest.raises(asyncio.CancelledError):
        await task

    assert channel.is_closed is True

    await asyncio.sleep(_SLOW_STOP)
    assert actor.is_running is False


async def test_stopping_an_actor_whose_cleanup_fails_does_not_restart_it() -> None:
    """Test that stopping an actor whose cleanup fails really stops it."""
    dispatch = Dispatch(_started_dispatch(DispatchGenerator(), "SHUTDOWN_TEST"))
    channel = Broadcast[DispatchInfo](name="failing cleanup test channel")
    actor = _FailingCleanupActor(
        DispatchInfo(target=dispatch.target, dry_run=False, options={}, _src=dispatch),
        channel.new_receiver(),
    )
    actor.start()
    await asyncio.sleep(1)

    assert actor.is_running is True

    cancel_service(actor, "The actor dispatcher was stopped")

    # An actor that is not told that it was cancelled, but only has its task
    # cancelled, restarts itself when its cleanup fails.
    await asyncio.sleep(Actor.RESTART_DELAY.total_seconds() + 1)
    restarted = actor.is_running

    # Leave nothing running behind, whatever happened above.
    actor.cancel()
    with suppress(BaseException):
        await asyncio.wait_for(
            asyncio.gather(*actor.tasks, return_exceptions=True), timeout=_TIMEOUT
        )

    assert restarted is False
