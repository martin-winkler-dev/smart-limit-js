// Copyright 2026 Martin Winkler
// SPDX-License-Identifier: Apache-2.0

import { createLimiterError } from './errors.js';
import type {
    Bucket,
    BucketHooks,
    Cost,
    LimiterError,
    PriorUsage,
    Result,
    SlidingWindowOptions,
    SlidingWindowShortcutOptions,
} from './types.js';
import { callSafely, isFiniteNonNegative, isObject } from './util.js';

// -------------------------------------------------------------------
// --- 1. Types
// -------------------------------------------------------------------

/** Settled usage in sliding window. */
type Booking = { at: number; amount: number };

/** Unsettled attempt handle; counts toward window until settled. */
type Reservation = { amount: number; isOpen: boolean };

/** Bucket change subscribers. */
type Listeners = { subscribe: (onChange: () => void) => () => void; notify: () => void; rotate: () => void };

/** Normalized sliding window configuration. */
type SlidingWindowConfig = { unit: string; limit: number; windowMs: number; used: PriorUsage };

/** Computes delay until `WAIT_FOR_CHANGE` clears without notification. */
type RecheckHint = (cost: Cost, now: number) => number;

/**
 * **Wait across buckets.**
 *
 * - `waitMs`: longest timed wait
 * - `waitForChange`: any bucket awaits change notification
 * - `recheckMs`: next timed re-check delay; equals `waitMs`, or under `waitForChange`, max delay until
 *   `WAIT_FOR_CHANGE` buckets clear without notification (`Infinity` if any needs notification); excluded from
 *   `maxWaitMs`
 */
export type BucketWait = { waitMs: number; waitForChange: boolean; recheckMs: number };

/** Result of reserving capacity across all buckets. */
export type BucketReservationResult = { reserved: true; reservations: unknown[] } | ({ reserved: false } & BucketWait);

// -------------------------------------------------------------------
// --- 2. Constants
// -------------------------------------------------------------------

/** `getWaitMs` sentinel: wait until `subscribe` notifies of change. */
export const WAIT_FOR_CHANGE = -1;

const HOOK_NAMES = ['getWaitMs', 'reserve', 'settle', 'subscribe'] as const;

/**
 * **Re-check hints for built-in buckets**: read by `checkBuckets` on `WAIT_FOR_CHANGE`.
 *
 * - sliding window: settled bookings expire without notification while in-flight ones stay
 * - buckets without hint only change on notification
 */
const recheckHints = new WeakMap<Bucket, RecheckHint>();

const MS_PER_MINUTE = 60_000;
const MS_PER_DAY = 86_400_000;

// -------------------------------------------------------------------
// --- 3. Exported Functions
// -------------------------------------------------------------------

/** Creates bucket from hooks; omitted hooks allow immediately and no-op, invalid hooks set `configError`. */
export function createBucket<R = undefined>(hooks: BucketHooks<R> = {}): Bucket {
    // Reading hooks can throw (getter, revoked Proxy).
    const problem = callSafely(() => findHookProblem(hooks));
    if (!problem.ok || problem.data !== undefined) {
        const cause = problem.ok ? problem.data : problem.error;
        return { ...createBucket(), configError: createLimiterError('INVALID_CONFIG', cause) };
    }
    const bucket: Bucket = {
        getWaitMs(cost, now) {
            return hooks.getWaitMs ? hooks.getWaitMs(cost, now) : 0;
        },
        reserve(cost, now) {
            return hooks.reserve?.(cost, now);
        },
        // Returns hook result so caller catches async rejections.
        settle(reservation, actualCost, now) {
            return hooks.settle?.(reservation as R, actualCost, now);
        },
    };
    if (hooks.subscribe) {
        bucket.subscribe = hooks.subscribe;
    }
    return bucket;
}

/**
 * **Concurrency bucket**: caps in-flight attempts across limiters at `limit`.
 *
 * - notifies subscribers when slot frees; rotates starting subscriber after each reservation
 * - not strictly FIFO: under continuous contention later limiters may claim freed slots
 * - invalid `limit` returns bucket with `configError`
 */
export function createConcurrencyBucket(limit: number): Bucket {
    if (!(Number.isInteger(limit) && limit >= 1)) {
        return {
            ...createBucket(),
            configError: createLimiterError('INVALID_CONFIG', 'concurrency limit must be an integer >= 1'),
        };
    }
    let inFlight = 0;
    const listeners = createListeners();

    return createBucket<{ isOpen: boolean }>({
        getWaitMs() {
            return inFlight < limit ? 0 : WAIT_FOR_CHANGE;
        },
        reserve() {
            inFlight++;
            listeners.rotate();
            return { isOpen: true };
        },
        settle(reservation) {
            if (!reservation?.isOpen) {
                return;
            }
            reservation.isOpen = false;
            inFlight--;
            listeners.notify();
        },
        subscribe: listeners.subscribe,
    });
}

/**
 * **Sliding window bucket**: caps usage to `limit` units within rolling `perMs` window.
 *
 * - unsettled attempts count until settle even past window age; actual usage booked at settle time
 * - notifies subscribers on every settle (estimate may shrink or booking moves); rotates starting subscriber after each reserve
 * - wait treats in-flight bookings as freeable: returns `WAIT_FOR_CHANGE` if they cover shortfall, else expiry wait for
 *   remainder (lower bound; avoids false `maxWaitMs` stops)
 * - registers re-check hint for `WAIT_FOR_CHANGE`: delay until expiring settled bookings free room while in-flight stay
 * - invalid options return bucket with `configError`
 */
export function createSlidingWindow(options: SlidingWindowOptions): Bucket {
    // Reading options can throw (getter, revoked Proxy).
    const read = callSafely(() => validateSlidingWindowOptions(options));
    const config = read.ok ? read.data : read;
    if (!config.ok) {
        return { ...createBucket(), configError: createLimiterError('INVALID_CONFIG', config.error) };
    }
    const { unit, limit, windowMs, used } = config.data;
    // Ignores float drift from adding and subtracting fractional amounts.
    const tolerance = limit * 1e-9;
    // Settled usage in time order.
    const bookings: Booking[] =
        typeof used === 'number'
            ? []
            : used.map((entry) => ({ at: entry.at, amount: entry.amount ?? 1 })).sort((a, b) => a.at - b.at);
    let settledInWindow = bookings.reduce((sum, booking) => sum + booking.amount, 0);
    // Unsettled attempts; never age out, so their settle always wakes waiting limiters.
    let inFlight = 0;
    let inFlightCount = 0;
    const listeners = createListeners();
    // Numeric prior usage booked on first call timestamp.
    let unbookedPriorUsage = typeof used === 'number' ? used : 0;
    let isFirstCall = true;
    // Index of oldest valid booking; pruned in batches.
    let head = 0;

    /** Advances window time, prunes expired bookings, and books initial prior usage. */
    function moveWindowTo(now: number): number {
        if (isFirstCall) {
            isFirstCall = false;
            for (const booking of bookings) {
                booking.at = Math.min(booking.at, now);
            }
            if (unbookedPriorUsage > 0) {
                bookings.push({ at: now, amount: unbookedPriorUsage });
                settledInWindow += unbookedPriorUsage;
                unbookedPriorUsage = 0;
            }
        }
        const time = Math.max(now, bookings.at(-1)?.at ?? Number.NEGATIVE_INFINITY);
        while (head < bookings.length && bookings[head].at + windowMs <= time) {
            settledInWindow -= bookings[head].amount;
            head++;
        }
        if (head === bookings.length) {
            // Drops float drift from fractional amounts.
            settledInWindow = 0;
        }
        if (head >= 1024 && head * 2 >= bookings.length) {
            bookings.splice(0, head);
            head = 0;
        }
        return time;
    }

    /** Returns wait until expiring settled bookings free `excess`. */
    function getExpiryWaitMs(excess: number, time: number): number {
        let rest = excess;
        let waitMs = 0;
        for (let i = head; i < bookings.length && rest > tolerance; i++) {
            rest -= bookings[i].amount;
            waitMs = bookings[i].at + windowMs - time;
        }
        return Math.max(waitMs, 0);
    }

    const bucket = createBucket<Reservation>({
        getWaitMs(cost, now) {
            const amount = cost[unit] ?? 0;
            if (amount > limit) {
                return Number.POSITIVE_INFINITY;
            }
            const time = moveWindowTo(now);
            const excess = settledInWindow + inFlight + amount - limit;
            if (excess <= tolerance) {
                return 0;
            }
            // In-flight bookings may settle and free capacity at any time.
            if (excess - inFlight <= tolerance) {
                return WAIT_FOR_CHANGE;
            }
            return getExpiryWaitMs(excess - inFlight, time);
        },
        reserve(cost, now) {
            moveWindowTo(now);
            const reservation = { amount: cost[unit] ?? 0, isOpen: true };
            inFlight += reservation.amount;
            inFlightCount++;
            listeners.rotate();
            return reservation;
        },
        settle(reservation, actualCost, now) {
            if (!reservation?.isOpen) {
                return;
            }
            reservation.isOpen = false;
            inFlightCount--;
            // Reset on last settle drops float drift from fractional amounts.
            inFlight = inFlightCount === 0 ? 0 : inFlight - reservation.amount;
            // Books actual usage at settle timestamp; keeps list in time order.
            const time = moveWindowTo(now);
            const amount = actualCost[unit] ?? 0;
            if (amount > 0) {
                bookings.push({ at: time, amount });
                settledInWindow += amount;
            }
            listeners.notify();
        },
        subscribe: listeners.subscribe,
    });
    // Settled bookings expire silently; returns delay until they free room alongside in-flight ones.
    recheckHints.set(bucket, (cost, now) => {
        const amount = cost[unit] ?? 0;
        if (inFlight + amount - limit > tolerance) {
            return Number.POSITIVE_INFINITY;
        }
        const time = moveWindowTo(now);
        return getExpiryWaitMs(settledInWindow + inFlight + amount - limit, time);
    });
    return bucket;
}

/** Creates requests-per-minute (RPM) sliding window bucket. */
export function createRPM(limit: number, options: SlidingWindowShortcutOptions = {}): Bucket {
    return createSlidingWindow({ ...options, requests: limit, perMs: MS_PER_MINUTE });
}

/** Creates tokens-per-minute (TPM) sliding window bucket. */
export function createTPM(limit: number, options: SlidingWindowShortcutOptions = {}): Bucket {
    return createSlidingWindow({ ...options, tokens: limit, perMs: MS_PER_MINUTE });
}

/** Creates requests-per-day (RPD, rolling 24h) sliding window bucket. */
export function createRPD(limit: number, options: SlidingWindowShortcutOptions = {}): Bucket {
    return createSlidingWindow({ ...options, requests: limit, perMs: MS_PER_DAY });
}

/** Creates tokens-per-day (TPD, rolling 24h) sliding window bucket. */
export function createTPD(limit: number, options: SlidingWindowShortcutOptions = {}): Bucket {
    return createSlidingWindow({ ...options, tokens: limit, perMs: MS_PER_DAY });
}

/**
 * **Checks wait requirements across buckets**: aggregates timed wait, change-wait flag, and re-check delay.
 *
 * - returns `COST_EXCEEDS_LIMIT` when any bucket returns `Infinity`
 * - returns `BUCKET_FAILED` on throws, invalid return values, or `WAIT_FOR_CHANGE` without `subscribe`
 */
export function checkBuckets(buckets: readonly Bucket[], cost: Cost, now: number): Result<BucketWait, LimiterError> {
    let waitMs = 0;
    let waitForChange = false;
    let changeRecheckMs = 0;
    for (const bucket of buckets) {
        const answer = callSafely(() => bucket.getWaitMs(cost, now));
        if (
            !answer.ok ||
            typeof answer.data !== 'number' ||
            Number.isNaN(answer.data) ||
            (answer.data < 0 && answer.data !== WAIT_FOR_CHANGE)
        ) {
            return { ok: false, error: createLimiterError('BUCKET_FAILED', answer.ok ? answer.data : answer.error) };
        }
        if (answer.data === Number.POSITIVE_INFINITY) {
            return { ok: false, error: createLimiterError('COST_EXCEEDS_LIMIT', { cost }) };
        }
        if (answer.data === WAIT_FOR_CHANGE) {
            if (typeof bucket.subscribe !== 'function') {
                return { ok: false, error: createLimiterError('BUCKET_FAILED', 'WAIT_FOR_CHANGE without subscribe') };
            }
            waitForChange = true;
            const hint = recheckHints.get(bucket);
            changeRecheckMs = Math.max(changeRecheckMs, hint ? hint(cost, now) : Number.POSITIVE_INFINITY);
        } else {
            waitMs = Math.max(waitMs, answer.data);
        }
    }
    return { ok: true, data: { waitMs, waitForChange, recheckMs: Math.max(waitMs, changeRecheckMs) } };
}

/**
 * **Atomically reserves across all buckets**: reserves only when no bucket requires waiting.
 *
 * - returns `{ reserved: false, ...wait }` without reserving if any bucket must wait
 * - rolls back prior reservations via empty `settle` if a later `reserve` throws
 * - propagates `checkBuckets` errors and maps `reserve` throws to `BUCKET_FAILED`
 */
export function tryReserveBuckets(
    buckets: readonly Bucket[],
    cost: Cost,
    now: number,
): Result<BucketReservationResult, LimiterError> {
    const check = checkBuckets(buckets, cost, now);
    if (!check.ok) {
        return check;
    }
    if (check.data.waitMs > 0 || check.data.waitForChange) {
        return { ok: true, data: { reserved: false, ...check.data } };
    }
    const reservations: unknown[] = [];
    for (let i = 0; i < buckets.length; i++) {
        const reserved = callSafely(() => buckets[i].reserve(cost, now));
        if (!reserved.ok) {
            for (let j = 0; j < i; j++) {
                callSafely(() => buckets[j].settle(reservations[j], {}, now));
            }
            return { ok: false, error: createLimiterError('BUCKET_FAILED', reserved.error) };
        }
        reservations.push(reserved.data);
    }
    return { ok: true, data: { reserved: true, reservations } };
}

// -------------------------------------------------------------------
// --- 4. Private Functions
// -------------------------------------------------------------------

/**
 * **Creates round-robin subscriber list**: rotates starting subscriber after each reservation.
 *
 * - limiters dispatch in notification order; fixed order would let first subscriber starve others
 * - `rotate` (on reserve): advances starting index by one for next notification
 * - keeps order when no reservation occurred between notifications so first subscriber retains its turn
 * - iterates a snapshot so unsubscribes during notification are safe; swallows subscriber throws
 */
function createListeners(): Listeners {
    const listeners: (() => void)[] = [];
    let first = 0;
    let isRotationDue = false;
    return {
        subscribe(onChange) {
            listeners.push(onChange);
            return () => {
                const index = listeners.indexOf(onChange);
                if (index !== -1) {
                    listeners.splice(index, 1);
                }
            };
        },
        notify() {
            const current = [...listeners];
            if (isRotationDue) {
                isRotationDue = false;
                first++;
            }
            first = current.length > 0 ? first % current.length : 0;
            for (let i = 0; i < current.length; i++) {
                callSafely(current[(first + i) % current.length]);
            }
        },
        rotate() {
            isRotationDue = true;
        },
    };
}

/** Returns error message if `hooks` is not an object or has a non-function hook. */
function findHookProblem<R>(hooks: BucketHooks<R>): string | undefined {
    if (!isObject(hooks)) {
        return 'bucket hooks must be an object';
    }
    const invalid = HOOK_NAMES.find((name) => hooks[name] !== undefined && typeof hooks[name] !== 'function');
    return invalid && `${invalid} must be a function`;
}

/** Validates and normalizes sliding window options. */
function validateSlidingWindowOptions(options: SlidingWindowOptions): Result<SlidingWindowConfig, string> {
    if (!isObject(options)) {
        return { ok: false, error: 'sliding window options must be an object' };
    }
    const { perMs, used = 0, ...units } = options;
    if ('per' in options) {
        return { ok: false, error: 'per (seconds) is now perMs (milliseconds)' };
    }
    if (!(isFiniteNonNegative(perMs) && perMs > 0)) {
        return { ok: false, error: 'perMs must be a positive number of milliseconds' };
    }
    const unitNames = Object.keys(units).filter((name) => units[name] !== undefined);
    if (unitNames.length !== 1) {
        return { ok: false, error: `expected exactly one unit next to perMs, got ${unitNames.length}` };
    }
    const unit = unitNames[0];
    const limit = units[unit];
    if (!(isFiniteNonNegative(limit) && limit > 0)) {
        return { ok: false, error: `${unit} must be a positive number` };
    }
    // Job minimum request cost is 1; lower limit would permanently block.
    if (unit === 'requests' && limit < 1) {
        return { ok: false, error: 'requests must be at least 1' };
    }
    if (!isValidPriorUsage(used)) {
        return { ok: false, error: 'used must be a non-negative number or an array of { at, amount? }' };
    }
    return { ok: true, data: { unit, limit, windowMs: perMs, used } };
}

/** Checks whether value is valid numeric or timestamped-array prior usage. */
function isValidPriorUsage(value: unknown): value is PriorUsage {
    if (isFiniteNonNegative(value)) {
        return true;
    }
    return (
        Array.isArray(value) &&
        value.every(
            (entry) =>
                isObject(entry) &&
                Number.isFinite(entry.at) &&
                (entry.amount === undefined || isFiniteNonNegative(entry.amount)),
        )
    );
}
