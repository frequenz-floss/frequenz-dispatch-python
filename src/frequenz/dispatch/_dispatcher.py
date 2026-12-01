# License: MIT
# Copyright © 2024 Frequenz Energy-as-a-Service GmbH

"""A high-level interface for the dispatch API."""

from __future__ import annotations

import asyncio
import logging
import warnings
from asyncio import Event
from datetime import timedelta
from functools import partial
from typing import Awaitable, Callable, Self

from frequenz.channels import Receiver
from frequenz.client.common.microgrid import MicrogridId
from frequenz.client.dispatch import DispatchApiClient
from frequenz.sdk.actor import Actor, BackgroundService
from typing_extensions import override

from ._actor_dispatcher import ActorDispatcher, DispatchActorId, DispatchInfo
from ._bg_service import DispatchScheduler, MergeStrategy
from ._dispatch import Dispatch
from ._event import DispatchEvent
from ._stopping import cancel_service, stop_all, stop_service

_logger = logging.getLogger(__name__)


class Dispatcher(BackgroundService):
    """A high-level interface for the dispatch API.

    This class provides a high-level interface to the dispatch API.
    It provides receivers for various events and management of actors based on
    dispatches.

    The receivers shortly explained:

    * [Lifecycle events
      receiver][frequenz.dispatch.Dispatcher.new_lifecycle_events_receiver]:
        Receives an event whenever a dispatch is created, updated or deleted.
    * [Running status change
      receiver][frequenz.dispatch.Dispatcher.new_running_state_event_receiver]:
        Receives an event whenever the running status of a dispatch changes.
        The running status of a dispatch can change due to a variety of reasons,
        such as but not limited to the dispatch being started, stopped, modified
        or deleted or reaching its scheduled start or end time.

        Any change that could potentially require the consumer to start, stop or
        reconfigure itself will cause a message to be sent.

    Example: Managing an actor
        ```python
        import os
        from frequenz.channels import Receiver
        from frequenz.dispatch import Dispatcher, MergeByType, DispatchInfo
        from frequenz.sdk.actor import Actor
        from unittest.mock import MagicMock

        async def create_actor(dispatch: DispatchInfo, receiver: Receiver[DispatchInfo]) -> Actor:
            return MagicMock(dispatch=dispatch, receiver=receiver)

        async def run():
            url = os.getenv("DISPATCH_API_URL", "grpc://dispatch.url.goes.here.example.com")
            key = os.getenv("DISPATCH_API_KEY", "some-key")

            microgrid_id = 1

            async with Dispatcher(
                microgrid_id=microgrid_id,
                server_url=url,
                auth_key=key
            ) as dispatcher:
                await dispatcher.start_managing(
                    dispatch_type="DISPATCH_TYPE",
                    actor_factory=create_actor,
                    merge_strategy=MergeByType(),
                )

                await dispatcher
        ```

    Example: Processing running state change dispatches
        ```python
        import os
        from frequenz.dispatch import Dispatcher
        from unittest.mock import MagicMock

        async def run():
            url = os.getenv("DISPATCH_API_URL", "grpc://dispatch.url.goes.here.example.com")
            key = os.getenv("DISPATCH_API_KEY", "some-key")

            microgrid_id = 1

            async with Dispatcher(
                microgrid_id=microgrid_id,
                server_url=url,
                auth_key=key
            ) as dispatcher:
                actor = MagicMock() # replace with your actor

                rs_receiver = await dispatcher.new_running_state_event_receiver("DISPATCH_TYPE")

                async for dispatch in rs_receiver:
                    if dispatch.started:
                        print(f"Executing dispatch {dispatch.id}, due on {dispatch.start_time}")
                        if actor.is_running:
                            actor.reconfigure(
                                components=dispatch.target,
                                run_parameters=dispatch.payload, # custom actor parameters
                                dry_run=dispatch.dry_run,
                                until=dispatch.until,
                            )  # this will reconfigure the actor
                        else:
                            # this will start a new actor with the given components
                            # and run it for the duration of the dispatch
                            actor.start(
                                components=dispatch.target,
                                run_parameters=dispatch.payload, # custom actor parameters
                                dry_run=dispatch.dry_run,
                                until=dispatch.until,
                            )
                    else:
                        actor.stop()  # this will stop the actor
        ```

    Example: Getting notification about dispatch lifecycle events
        ```python
        import os
        from typing import assert_never

        from frequenz.dispatch import Created, Deleted, Dispatcher, Updated

        async def run():
            url = os.getenv("DISPATCH_API_URL", "grpc://dispatch.url.goes.here.example.com")
            key = os.getenv("DISPATCH_API_KEY", "some-key")

            microgrid_id = 1

            async with Dispatcher(
                microgrid_id=microgrid_id,
                server_url=url,
                auth_key=key,
            ) as dispatcher:
                events_receiver = dispatcher.new_lifecycle_events_receiver("DISPATCH_TYPE")

                async for event in events_receiver:
                    match event:
                        case Created(dispatch):
                            print(f"A dispatch was created: {dispatch}")
                        case Deleted(dispatch):
                            print(f"A dispatch was deleted: {dispatch}")
                        case Updated(dispatch):
                            print(f"A dispatch was updated: {dispatch}")
                        case _ as unhandled:
                            assert_never(unhandled)
        ```

    Example: Creating a new dispatch and then modifying it.
        Note that this uses the lower-level `DispatchApiClient` class to create
        and update the dispatch.

        ```python
        import os
        from datetime import datetime, timedelta, timezone

        from frequenz.client.common.microgrid.components import ComponentCategory

        from frequenz.dispatch import Dispatcher

        async def run():
            url = os.getenv("DISPATCH_API_URL", "grpc://dispatch.url.goes.here.example.com")
            key = os.getenv("DISPATCH_API_KEY", "some-key")

            microgrid_id = 1

            async with Dispatcher(
                microgrid_id=microgrid_id,
                server_url=url,
                auth_key=key,
            ) as dispatcher:
                # Create a new dispatch
                new_dispatch = await dispatcher.client.create(
                    microgrid_id=microgrid_id,
                    type="ECHO_FREQUENCY",  # replace with your own type
                    start_time=datetime.now(tz=timezone.utc) + timedelta(minutes=10),
                    duration=timedelta(minutes=5),
                    target=ComponentCategory.INVERTER,
                    payload={"font": "Times New Roman"},  # Arbitrary payload data
                )

                # Modify the dispatch
                await dispatcher.client.update(
                    microgrid_id=microgrid_id,
                    dispatch_id=new_dispatch.id,
                    new_fields={"duration": timedelta(minutes=10)}
                )

                # Validate the modification
                modified_dispatch = await dispatcher.client.get(
                    microgrid_id=microgrid_id, dispatch_id=new_dispatch.id
                )
                assert modified_dispatch.duration == timedelta(minutes=10)
        ```
    """

    # pylint: disable-next=too-many-arguments
    def __init__(
        self,
        *,
        microgrid_id: MicrogridId,
        server_url: str,
        key: str | None = None,
        auth_key: str | None = None,
        sign_secret: str | None = None,
        call_timeout: timedelta = timedelta(seconds=60),
        stream_timeout: timedelta = timedelta(minutes=5),
    ):
        """Initialize the dispatcher.

        Args:
            microgrid_id: The microgrid ID.
            server_url: The URL of the dispatch service.
            key: The key to access the service, deprecated, use `auth_key` instead.
            auth_key: The authentication key to access the service.
            sign_secret: The optional secret to sign the requests.
            call_timeout: The timeout for API calls.
            stream_timeout: The timeout for streaming API calls.

        Raises:
            ValueError: If both or neither `key` and `auth_key` are provided.
        """
        super().__init__()

        if key is not None and auth_key is not None:
            raise ValueError(
                "Both 'key' and 'auth_key' are provided, please use only 'auth_key'."
            )

        if key is None and auth_key is None:
            raise ValueError(
                "'auth_key' must be provided to access the dispatch service."
            )

        if key is not None:
            auth_key = key
            warnings.warn(
                "'key' is deprecated, use 'auth_key' instead.",
                DeprecationWarning,
                stacklevel=2,
            )

        self._client = DispatchApiClient(
            server_url=server_url,
            auth_key=auth_key,
            sign_secret=sign_secret,
            call_timeout=call_timeout,
            stream_timeout=stream_timeout,
        )
        self._bg_service = DispatchScheduler(
            microgrid_id,
            self._client,
        )
        self._actor_dispatchers: dict[str, ActorDispatcher] = {}
        self._empty_event = Event()
        self._disconnecting_future: asyncio.Future[None] | None = None

    @override
    def start(self) -> None:
        """Start the local dispatch service."""
        self._bg_service.start()
        self._empty_event.set()

    @property
    @override
    def is_running(self) -> bool:
        """Whether the local dispatch service is running."""
        return self._bg_service.is_running

    # The noqa is needed because pydoclint counts the bare `raise` below, which
    # only re-raises what we caught, as raising `BaseException`.
    @override
    async def wait(self) -> None:  # noqa: DOC503
        """Wait until all actor dispatches are stopped and client is disconnected.

        The managed dispatch types are stopped before this returns, and that
        takes as long as their actors take to stop. Cancelling this wait does
        not abandon that: the types still left are stopped, and the
        cancellation is raised afterwards. The caller then sees the
        cancellation and not whatever error was already on its way out, which
        is attached to it as its `__context__`. Waiting ends in a cancellation
        because the caller asked for it, so that is left as it is.

        Raises:
            BaseExceptionGroup: If the local dispatch service failed, or if
                stopping a managed dispatch type failed.
        """
        if self._disconnecting_future is not None:
            await self._disconnecting_future

        try:
            await asyncio.gather(self._bg_service.wait(), self._empty_event.wait())
        except BaseException:
            # The failures are logged. They must not replace the error that
            # is already on its way out, which is normally the cancellation
            # that asked us to stop.
            await self._stop_managed_types()
            raise

        if errors := await self._stop_managed_types():
            raise BaseExceptionGroup(
                "Error while stopping the managed dispatch types", errors
            )

    async def _stop_managed_types(self) -> list[Exception]:
        """Stop every managed dispatch type and forget all of them.

        `cancel()` only asks the managed dispatchers to stop, and
        `stop_managing()` was maybe never called for them at all. Stopping
        them here also makes sure the actors they started are stopped before
        `wait()` returns. Every type is stopped on its own, so one failing
        type cannot leave another one running.

        Returns:
            The errors raised while stopping, in order, already logged.
        """
        managed = list(self._actor_dispatchers.items())
        self._actor_dispatchers.clear()
        return await stop_all(
            (
                (
                    f"the managed dispatch type {dispatch_type!r}",
                    partial(stop_service, instance, "The dispatcher was stopped"),
                )
                for dispatch_type, instance in managed
            )
        )

    def cancel(self, msg: str | None = None) -> None:
        """Stop the local dispatch service and initiate client disconnection.

        Args:
            msg: An optional message to include in the cancellation.
        """
        cancel_service(self._bg_service, msg)

        for instance in list(self._actor_dispatchers.values()):
            cancel_service(instance)

        # `wait()` blocks on this event until every managed dispatch type was
        # stopped with `stop_managing()`. We just cancelled all of them, so
        # there is nothing left to wait for and `wait()` must not block on it
        # any more. Without this, waiting after a stop blocks forever.
        self._empty_event.set()

        # Initiate client disconnection asynchronously
        self._disconnecting_future = asyncio.ensure_future(self._client.disconnect())

    async def wait_for_initialization(self) -> None:
        """Wait until the background service is initialized."""
        await self._bg_service.wait_for_initialization()

    def is_managed(self, dispatch_type: str) -> bool:
        """Return whether the dispatcher is managing actors for the given dispatch type.

        Args:
            dispatch_type: The type of the dispatch to check.

        Returns:
            True if the dispatcher is managing actors for the given dispatch type.
        """
        return dispatch_type in self._actor_dispatchers

    async def start_managing(  # pylint: disable=too-many-arguments
        self,
        dispatch_type: str,
        *,
        actor_factory: Callable[
            [DispatchInfo, Receiver[DispatchInfo]], Awaitable[Actor]
        ],
        merge_strategy: MergeStrategy | None = None,
        continuation_predicate: Callable[[Dispatch, Dispatch], bool] | None = None,
        continuation_accept_timeout: timedelta = timedelta(seconds=5),
        retry_interval: timedelta = timedelta(seconds=60),
    ) -> None:
        """Manage actors for a given dispatch type.

        Creates and manages an [`ActorDispatcher`][frequenz.dispatch.ActorDispatcher]
        for the given type that will start, stop and reconfigure actors based on
        received dispatches.

        You can await the [`Dispatcher`][frequenz.dispatch.Dispatcher] instance to block
        until all types registered with
        [`start_managing`][frequenz.dispatch.Dispatcher.start_managing] are stopped
        using [`stop_managing`][frequenz.dispatch.Dispatcher.stop_managing].

        "Merging" means that when multiple dispatches are active at the same time,
        the intervals are merged into one.

        This also decides how instances are mapped from dispatches to actors:

        * [`MergeByType`][frequenz.dispatch.MergeByType] — All dispatches map to
        one single instance identified by the dispatch type and dry_run status.
        * [`MergeByTypeTarget`][frequenz.dispatch.MergeByTypeTarget] — A
        dispatch maps to an instance identified by the dispatch type, dry_run status
        and target. So different dispatches with equal type and target will map to
        the same instance.
        * `None` — No merging, each dispatch maps to a separate instance.

        `continuation_predicate` is a separate, opt-in mechanism, not a
        `merge_strategy`, and can be combined with any of the above (or with
        `None`). This is the only way to enable continuation handovers: it
        wires the `ActorDispatcher` this method builds with both the
        predicate and the live dispatches snapshot a handover needs. See
        `ActorDispatcher`'s "Continuation handovers" section for what a
        handover is and when it happens.

        Args:
            dispatch_type: The type of the dispatch to manage.
            actor_factory: The factory to create actors.
            merge_strategy: The strategy to merge running intervals.
            continuation_predicate: An opt-in predicate for continuation
                handovers (normally `is_exact_continuation`). See
                `ActorDispatcher`'s parameter of the same name.
            continuation_accept_timeout: How long to wait for a candidate
                actor to accept a continuation before giving up on it.
            retry_interval: The retry interval to use when actor creation fails.
        """
        dispatcher = self._actor_dispatchers.get(dispatch_type)

        if dispatcher is not None:
            _logger.debug(
                "Ignoring duplicate actor dispatcher request for %r", dispatch_type
            )
            return

        self._empty_event.clear()

        def id_identity(dispatch: Dispatch) -> DispatchActorId:
            return DispatchActorId(dispatch.id)

        dispatcher = ActorDispatcher(
            actor_factory=actor_factory,
            running_status_receiver=await self.new_running_state_event_receiver(
                dispatch_type,
                merge_strategy=None,
            ),
            dispatch_identity=(
                id_identity if merge_strategy is None else merge_strategy.identity
            ),
            retry_interval=retry_interval,
            continuation_predicate=continuation_predicate,
            dispatches_snapshot=(
                self._bg_service.dispatches_snapshot
                if continuation_predicate is not None
                else None
            ),
            continuation_accept_timeout=continuation_accept_timeout,
        )

        if merge_strategy is not None:
            # The filter needs the same complete context used by public receivers.
            # pylint: disable=protected-access
            dispatcher._set_merge_context(
                merge_strategy.filter,
                self._bg_service._dispatches,
            )
            # pylint: enable=protected-access

        self._actor_dispatchers[dispatch_type] = dispatcher
        dispatcher.start()

    # The noqa is needed because pydoclint cannot see what `stop_service`
    # raises through the call.
    async def stop_managing(self, dispatch_type: str) -> None:  # noqa: DOC502
        """Stop managing actors for a given dispatch type.

        Args:
            dispatch_type: The type of the dispatch to stop managing.

        Raises:
            BaseExceptionGroup: If the actor dispatcher for this type failed,
                or if one of its actors failed to stop.
        """
        dispatcher = self._actor_dispatchers.pop(dispatch_type, None)
        if dispatcher is not None:
            await stop_service(dispatcher, f"Stopped managing {dispatch_type!r}")

        if not self._actor_dispatchers:
            self._empty_event.set()

    @property
    def client(self) -> DispatchApiClient:
        """The underlying dispatch API client."""
        return self._client

    @override
    async def __aenter__(self) -> Self:
        """Enter an async context.

        Start this background service.

        Returns:
            This background service.
        """
        await super().__aenter__()
        await self._client.__aenter__()
        await self.wait_for_initialization()
        return self

    def new_lifecycle_events_receiver(
        self, dispatch_type: str
    ) -> Receiver[DispatchEvent]:
        """Return a receiver for dispatch lifecycle events.

        Args:
            dispatch_type: The type of the dispatch to listen for.

        Returns:
            A receiver for dispatch lifecycle events of the given type.
        """
        return self._bg_service.new_lifecycle_events_receiver(dispatch_type)

    async def new_running_state_event_receiver(
        self,
        dispatch_type: str,
        *,
        merge_strategy: MergeStrategy | None = None,
    ) -> Receiver[Dispatch]:
        """Return a running state event receiver.

        This receiver will receive a message whenever the current running
        status of a dispatch changes.

        Usually, one message per scheduled run is to be expected.
        However, things get complicated when a dispatch was modified:

        If it was currently running and the modification now says
        it should not be running or running with different parameters,
        then a message will be sent.

        In other words: Any change that is expected to make an actor start, stop
        or adjust itself according to new dispatch options causes a message to be
        sent.

        A non-exhaustive list of possible changes that will cause a message to be sent:
         - The normal scheduled start_time has been reached
         - The duration of the dispatch has been modified
         - The start_time has been modified to be in the future
         - The component selection changed
         - The active status changed
         - The dry_run status changed
         - The payload changed
         - The dispatch was deleted

        `merge_strategy` is an instance of a class derived from
        [`MergeStrategy`][frequenz.dispatch.MergeStrategy]. Available strategies
        are:

        * [`MergeByType`][frequenz.dispatch.MergeByType] — merges all dispatches
          of the same type.
        * [`MergeByTypeTarget`][frequenz.dispatch.MergeByTypeTarget] — merges all
          dispatches of the same type and target.
        * `None` — no merging, just send all events (default).

        Running intervals from multiple dispatches will be merged, according to
        the chosen strategy.

        While merging, stop events are ignored as long as at least one
        merge-criteria-matching dispatch remains active.

        Args:
            dispatch_type: The type of the dispatch to listen for.
            merge_strategy: The strategy to use for merging running intervals.

        Returns:
            A new receiver for dispatches whose running status changed.
        """
        return await self._bg_service.new_running_state_event_receiver(
            dispatch_type,
            merge_strategy=merge_strategy,
        )
