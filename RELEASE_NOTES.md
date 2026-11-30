# Dispatch Highlevel Interface Release Notes

## Summary

<!-- Here goes a general summary of what this release is about -->

## Upgrading

<!-- Here goes notes on how to upgrade from previous versions, including deprecations and what they should be replaced with -->

## New Features

<!-- Here goes the main new features and examples or instructions on how to use them -->

## Bug Fixes

<!-- Here goes notable bug fixes that are worth a special mention or explanation -->

* Fixed stopping the dispatcher while it was still managing actors for a dispatch type. The managed types are now stopped too, one by one so that one failing to stop cannot keep the others running, and waiting for the dispatcher does not block forever any more. Asking a type to stop that is already stopping now waits for that stop instead of interrupting it half way, which used to leave actors running.
* Fixed the dispatch stream being left running after the dispatcher was stopped. Its task kept calling the dispatch API again and again in the background.
* Fixed actors being left running when the `ActorDispatcher` that started them is stopped. Nothing else could stop them, because the `ActorDispatcher` owns the channels they get their dispatch updates from. Each actor is stopped on its own, so one actor failing to stop cannot keep the others running, and such a failure is reported when the `ActorDispatcher` is stopped. Stopping an actor also finishes closing the channel it reads from when the `ActorDispatcher` is cancelled in the middle of it.
