/**
 * When a container that nothing calls should be awake: for `sleepAfter` at the
 * start of every `wakeEvery`, by the clock. With no state to keep, a missed
 * timer run or a deploy cannot leave it asleep or awake for good.
 */
const MINUTE = 60 * 1000;

export const SLEEP_AFTER_MS = 15 * MINUTE;
export const WAKE_EVERY_MS = 60 * MINUTE;

export const isAwake = (now: number): boolean => now % WAKE_EVERY_MS < SLEEP_AFTER_MS;
