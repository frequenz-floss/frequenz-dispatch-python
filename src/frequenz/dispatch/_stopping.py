# License: MIT
# Copyright © 2025 Frequenz Energy-as-a-Service GmbH

"""Helpers to stop several things without one failure skipping the rest."""

import asyncio
import logging
from collections.abc import Awaitable, Callable, Iterable
from functools import partial
from typing import Any

from frequenz.channels import Broadcast
from frequenz.sdk.actor import Actor, BackgroundService

_logger = logging.getLogger(__name__)

_Stop = tuple[str, Callable[[], Awaitable[Any]]]
"""One thing to stop: what it is, for the logs, and how to stop it."""


# The noqa is needed because pydoclint cannot tell that `cancellation` below
# is a `BaseException` instance.
async def stop_all(stops: Iterable[_Stop]) -> list[Exception]:  # noqa: DOC503
    """Run every stop, in order, even if an earlier one failed.

    A cancellation does not skip the remaining stops either. They all run,
    and the cancellation is raised again once they are done. Giving up half
    way is exactly what a cleanup is there to prevent, and the stops this is
    used with are bounded: they wait for tasks that were already asked to
    stop.

    Args:
        stops: What to stop, and how.

    Returns:
        The errors the stops raised, in order. They are logged as they
            happen, so a caller that has no way to report them, like the
            cleanup of a cancelled task, can ignore them.

    Raises:
        BaseException: The cancellation, if one arrived while stopping, once
            every stop has run.
    """
    errors: list[Exception] = []
    cancellation: BaseException | None = None

    for description, stop in stops:
        try:
            await stop()
        except Exception as error:  # pylint: disable=broad-except
            _logger.error("Failed to stop %s", description, exc_info=error)
            errors.append(error)
        except BaseException as error:  # pylint: disable=broad-except
            _logger.warning(
                "Cancelled while stopping %s, finishing the rest first", description
            )
            cancellation = error

    if cancellation is not None:
        raise cancellation

    return errors


def cancel_service(service: BackgroundService, msg: str | None = None) -> None:
    """Cancel a service, unless it is already being cancelled.

    `BackgroundService.cancel()` always cancels the service's tasks. Cancelling
    a task that is already being cancelled interrupts the cleanup the first
    cancellation started, which would leave half of it undone. So a service
    that is already being cancelled is left alone here.

    Otherwise the service's own `cancel()` is used, so that everything else it
    does stays done. An `Actor`, for example, also remembers there that it was
    cancelled, and without that it gets restarted when its cleanup fails.

    Args:
        service: The service to cancel.
        msg: The message to pass to the tasks being cancelled.
    """
    if any(task.cancelling() for task in service.tasks):
        return

    service.cancel(msg)


# The noqa is needed because pydoclint cannot tell that `rest` below is
# a `BaseExceptionGroup` instance.
async def stop_service(service: BackgroundService, msg: str) -> None:  # noqa: DOC503
    """Stop a service, without interrupting a stop that is already running.

    Args:
        service: The service to stop.
        msg: The message to pass to the tasks being cancelled.

    Raises:
        BaseExceptionGroup: If a task of the service failed. Cancellations are
            not failures and are not reported.
    """
    cancel_service(service, msg)

    try:
        await service.wait()
    except BaseExceptionGroup as group:
        if (rest := group.split(asyncio.CancelledError)[1]) is not None:
            # Filtering out the cancellations we asked for ourselves, so this
            # really is a new error, not the one we just filtered.
            raise rest  # pylint: disable=raise-missing-from


async def stop_actors(
    actors: Iterable[tuple[Actor, Broadcast[Any]]], msg: str
) -> list[Exception]:
    """Stop every actor and close the channel it got its updates from.

    Closing a channel is a step of its own, so it still happens when stopping
    the actor failed, or when the caller was cancelled in the middle of it.
    An actor cancels itself as the first thing its `stop()` does, before
    anything is awaited there, so a cancellation of the caller cannot leave
    an actor running that nobody holds any more either.

    Args:
        actors: The actors to stop, each with the channel it reads from.
        msg: The message to pass to the actors being stopped.

    Returns:
        The errors raised while stopping, in order, already logged.
    """
    stops: list[_Stop] = []
    for actor, channel in actors:
        stops += [
            (f"actor {actor.name!r}", partial(actor.stop, msg)),
            (f"the update channel of actor {actor.name!r}", channel.aclose),
        ]

    return await stop_all(stops)
