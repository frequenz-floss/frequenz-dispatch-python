# License: MIT
# Copyright © 2025 Frequenz Energy-as-a-Service GmbH

"""Tests that stopping the dispatcher cleans everything it started up again."""

import asyncio
import gc
from collections.abc import Awaitable, Callable
from contextlib import suppress
from dataclasses import replace
from datetime import datetime, timedelta, timezone
from typing import Any, cast
from unittest.mock import patch

import async_solipsism
import pytest
from frequenz.channels import Broadcast, Receiver, Sender
from frequenz.client.common.microgrid import MicrogridId
from frequenz.client.dispatch.recurrence import RecurrenceRule
from frequenz.client.dispatch.test.client import FakeClient
from frequenz.client.dispatch.test.generator import DispatchGenerator
from frequenz.client.dispatch.types import Dispatch as BaseDispatch
from frequenz.client.dispatch.types import DispatchId
from frequenz.sdk.actor import Actor
from pytest import fixture
from typing_extensions import override

from frequenz.dispatch import ActorDispatcher, Dispatch, Dispatcher, DispatchInfo
from frequenz.dispatch._actor_dispatcher import DispatchActorId
from frequenz.dispatch._bg_service import DispatchScheduler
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


class _FakeDispatchClient(FakeClient):
    """A fake client that accepts the arguments the dispatcher passes."""

    # pylint: disable=too-many-arguments,unused-argument
    def __init__(
        self,
        *,
        server_url: str,
        auth_key: str | None = None,
        key: str | None = None,
        sign_secret: str | None = None,
        call_timeout: timedelta,
        stream_timeout: timedelta,
    ) -> None:
        """Initialize the fake client.

        Args:
            server_url: The server URL, only checked to be set.
            auth_key: The authentication key, only checked to be set.
            key: The deprecated key, ignored.
            sign_secret: The signing secret, ignored.
            call_timeout: The call timeout, only checked to be set.
            stream_timeout: The stream timeout, only checked to be set.
        """
        assert server_url
        assert auth_key or key
        assert call_timeout
        assert stream_timeout
        super().__init__()

    # pylint: enable=too-many-arguments,unused-argument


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


async def test_stop_without_stop_managing_does_not_hang() -> None:
    """Test that the dispatcher stops when a type is still being managed."""
    with patch("frequenz.dispatch._dispatcher.DispatchApiClient", _FakeDispatchClient):
        dispatcher = Dispatcher(
            microgrid_id=MicrogridId(1),
            server_url="grpc://test-url",
            auth_key="test-key",
        )
        client = cast(FakeClient, dispatcher.client)
        client.set_dispatches(
            MicrogridId(1), [_started_dispatch(DispatchGenerator(), "SHUTDOWN_TEST")]
        )

        actors: list[Actor] = []
        dispatcher.start()
        await dispatcher.wait_for_initialization()

        await dispatcher.start_managing(
            dispatch_type="SHUTDOWN_TEST",
            actor_factory=_recording_factory(actors),
        )
        await asyncio.sleep(1)

        assert len(actors) == 1
        assert actors[0].is_running is True

        # No stop_managing() call here on purpose: stopping the dispatcher has
        # to work on its own.
        await asyncio.wait_for(dispatcher.stop(), timeout=_TIMEOUT)

        assert dispatcher.is_managed("SHUTDOWN_TEST") is False
        assert actors[0].is_running is False

        # Waiting for a dispatcher that was stopped has to return right away.
        await asyncio.wait_for(dispatcher.wait(), timeout=_TIMEOUT)


async def test_dispatcher_stops_every_managed_type_even_if_one_fails(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Test that one managed type failing to stop does not keep another one."""
    with patch("frequenz.dispatch._dispatcher.DispatchApiClient", _FakeDispatchClient):
        dispatcher = Dispatcher(
            microgrid_id=MicrogridId(1),
            server_url="grpc://test-url",
            auth_key="test-key",
        )
        generator = DispatchGenerator()
        cast(FakeClient, dispatcher.client).set_dispatches(
            MicrogridId(1),
            [
                _started_dispatch(generator, "FAILING_TYPE", 1),
                _started_dispatch(generator, "HEALTHY_TYPE", 2),
            ],
        )

        actors: list[Actor] = []
        dispatcher.start()
        await dispatcher.wait_for_initialization()

        for dispatch_type in ("FAILING_TYPE", "HEALTHY_TYPE"):
            await dispatcher.start_managing(
                dispatch_type=dispatch_type,
                actor_factory=_recording_factory(actors),
            )
        await asyncio.sleep(1)

        assert len(actors) == 2

        # pylint: disable-next=protected-access
        failing = dispatcher._actor_dispatchers["FAILING_TYPE"]
        failing_task = next(iter(failing.tasks))

        async def failing_stop(msg: str | None = None) -> None:
            raise RuntimeError("Stopping this managed type fails on purpose")

        # Both, so that the test keeps failing the type however the dispatcher
        # stops it. The log check below catches it if neither is used.
        setattr(failing, "stop", failing_stop)
        setattr(failing, "wait", failing_stop)

        await asyncio.wait_for(dispatcher.stop(), timeout=_TIMEOUT)

        assert actors[1].is_running is False
        assert dispatcher.is_managed("FAILING_TYPE") is False
        assert dispatcher.is_managed("HEALTHY_TYPE") is False
        assert "Failed to stop the managed dispatch type 'FAILING_TYPE'" in caplog.text

        # The failing type was left behind, so wait for its cancelled task.
        await asyncio.wait_for(
            asyncio.gather(failing_task, return_exceptions=True), timeout=_TIMEOUT
        )


async def test_stop_managing_waits_for_a_stop_already_running() -> None:
    """Test that stop_managing does not interrupt a stop already running."""
    with patch("frequenz.dispatch._dispatcher.DispatchApiClient", _FakeDispatchClient):
        dispatcher = Dispatcher(
            microgrid_id=MicrogridId(1),
            server_url="grpc://test-url",
            auth_key="test-key",
        )
        generator = DispatchGenerator()
        cast(FakeClient, dispatcher.client).set_dispatches(
            MicrogridId(1),
            [
                _started_dispatch(generator, "SHUTDOWN_TEST", 1),
                _started_dispatch(generator, "SHUTDOWN_TEST", 2),
            ],
        )

        actors: list[Actor] = []
        dispatcher.start()
        await dispatcher.wait_for_initialization()

        await dispatcher.start_managing(
            dispatch_type="SHUTDOWN_TEST",
            actor_factory=_recording_factory(actors),
        )
        await asyncio.sleep(1)

        assert len(actors) == 2
        assert [actor.is_running for actor in actors] == [True, True]

        # Asking to stop starts stopping the first actor, which takes a while.
        dispatcher.cancel()
        await asyncio.sleep(2)
        assert [actor.is_running for actor in actors] == [True, True]

        await asyncio.wait_for(
            dispatcher.stop_managing("SHUTDOWN_TEST"), timeout=_TIMEOUT
        )

        assert [actor.is_running for actor in actors] == [False, False]

        # The type is gone from the dispatcher now, so a later stop can no
        # longer reach its actors. They have to be stopped already.
        await asyncio.wait_for(dispatcher.stop(), timeout=_TIMEOUT)

        assert [actor.is_running for actor in actors] == [False, False]


async def test_stop_after_cancel_still_stops_the_actors() -> None:
    """Test that stopping after a cancel does not interrupt the cancel."""
    with patch("frequenz.dispatch._dispatcher.DispatchApiClient", _FakeDispatchClient):
        dispatcher = Dispatcher(
            microgrid_id=MicrogridId(1),
            server_url="grpc://test-url",
            auth_key="test-key",
        )
        generator = DispatchGenerator()
        cast(FakeClient, dispatcher.client).set_dispatches(
            MicrogridId(1),
            [
                _started_dispatch(generator, "SHUTDOWN_TEST", 1),
                _started_dispatch(generator, "SHUTDOWN_TEST", 2),
            ],
        )

        actors: list[Actor] = []
        dispatcher.start()
        await dispatcher.wait_for_initialization()

        await dispatcher.start_managing(
            dispatch_type="SHUTDOWN_TEST",
            actor_factory=_recording_factory(actors),
        )
        await asyncio.sleep(1)

        assert [actor.is_running for actor in actors] == [True, True]

        # Asking to stop starts stopping the first actor, which takes a while.
        dispatcher.cancel()
        await asyncio.sleep(2)

        # `stop()` asks again, and that must not interrupt the first ask.
        await asyncio.wait_for(dispatcher.stop(), timeout=_TIMEOUT)

        assert [actor.is_running for actor in actors] == [False, False]


async def test_wait_cancelled_during_cleanup_keeps_the_original_error() -> None:
    """Test that a cancelled wait still carries the error it was stopping for."""
    with patch("frequenz.dispatch._dispatcher.DispatchApiClient", _FakeDispatchClient):
        dispatcher = Dispatcher(
            microgrid_id=MicrogridId(1),
            server_url="grpc://test-url",
            auth_key="test-key",
        )
        cast(FakeClient, dispatcher.client).set_dispatches(
            MicrogridId(1), [_started_dispatch(DispatchGenerator(), "SHUTDOWN_TEST")]
        )

        actors: list[Actor] = []
        dispatcher.start()
        await dispatcher.wait_for_initialization()

        await dispatcher.start_managing(
            dispatch_type="SHUTDOWN_TEST",
            actor_factory=_recording_factory(actors),
        )
        await asyncio.sleep(1)

        original = RuntimeError("The local dispatch service failed")

        async def failing_wait() -> None:
            raise original

        # pylint: disable-next=protected-access
        instance = dispatcher._actor_dispatchers["SHUTDOWN_TEST"]
        instance_task = next(iter(instance.tasks))
        # pylint: disable-next=protected-access
        setattr(dispatcher._bg_service, "wait", failing_wait)
        dispatcher.cancel()

        waiting = asyncio.create_task(dispatcher.wait())
        await asyncio.sleep(1)

        # The cleanup is stopping the actor now, which takes a while.
        assert waiting.done() is False
        assert actors[0].is_running is True

        waiting.cancel()
        with pytest.raises(asyncio.CancelledError) as cancelled:
            await waiting

        assert cancelled.value.__context__ is original

        # pylint: disable-next=protected-access
        delattr(dispatcher._bg_service, "wait")
        await asyncio.wait_for(dispatcher.stop(), timeout=_TIMEOUT)
        await asyncio.wait_for(
            asyncio.gather(instance_task, return_exceptions=True), timeout=_TIMEOUT
        )

        assert actors[0].is_running is False


async def test_stopping_scheduler_stops_the_dispatch_stream() -> None:
    """Test that stopping the scheduler also stops the stream it started."""
    reported: list[dict[str, Any]] = []
    asyncio.get_running_loop().set_exception_handler(
        lambda _loop, context: reported.append(context)
    )

    microgrid_id = MicrogridId(1)
    client = FakeClient()

    # Created before the scheduler starts, so that the receiver the scheduler
    # takes from it can be recorded. The scheduler gets this very same stream.
    # pylint: disable-next=protected-access
    streamer = client._get_stream(microgrid_id=microgrid_id)
    receivers: list[Receiver[Any]] = []
    new_receiver = streamer.new_receiver

    def recording_new_receiver(**kwargs: Any) -> Receiver[Any]:
        receiver = new_receiver(**kwargs)
        receivers.append(receiver)
        return receiver

    setattr(streamer, "new_receiver", recording_new_receiver)

    service = DispatchScheduler(microgrid_id=microgrid_id, client=client)
    service.start()
    await service.wait_for_initialization()
    await asyncio.sleep(1)

    assert streamer.is_running is True
    assert len(receivers) == 1

    await asyncio.wait_for(service.stop(), timeout=_TIMEOUT)

    assert streamer.is_running is False

    # The receiver has to be closed too, or it is left reading from a channel
    # that was closed under it, which leaves its own tasks behind.
    # pylint: disable-next=protected-access
    assert receivers[0]._pending == set()

    # Anything the shutdown left behind shows up as a task whose exception was
    # never retrieved, so make sure nothing was reported.
    del receivers[:]
    gc.collect()
    await asyncio.sleep(1)
    assert not reported, f"The shutdown left something behind: {reported}"
