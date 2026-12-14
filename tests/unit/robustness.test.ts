// Copyright 2026 Martin Winkler
// SPDX-License-Identifier: Apache-2.0

import { describe, expect, it } from 'bun:test';
import {
    type Clock,
    createBucket,
    createConcurrencyBucket,
    createLimiter,
    createQueue,
    createRPM,
    createSlidingWindow,
    type FetchedJob,
    type JobResult,
    type LimiterOptions,
    runAll,
} from '../../src/index.js';
import { createFakeClock, type FakeClock } from '../../src/testing.js';

const MAX_TIMER_MS = 2_147_483_647;

/** Yields numbered jobs sequentially, then null. */
function source(count: number) {
    let next = 1;
    let fetches = 0;
    return {
        get fetches() {
            return fetches;
        },
        fetchJob(): FetchedJob<number> | null {
            fetches++;
            return next <= count ? { job: next++ } : null;
        },
    };
}

/** Yields one job entry, then null. */
function once(entry: FetchedJob<number>) {
    let isFetched = false;
    return (): FetchedJob<number> | null => {
        if (isFetched) {
            return null;
        }
        isFetched = true;
        return entry;
    };
}

function sleep(clock: Clock, ms: number) {
    return new Promise<void>((resolve) => clock.setTimeout(resolve, ms));
}

/** Fake clock recording requested timeout delays. */
function recordingClock(): { clock: Clock; fake: FakeClock; delays: number[] } {
    const fake = createFakeClock();
    const delays: number[] = [];
    const clock: Clock = {
        now: () => fake.now(),
        setTimeout(callback, ms) {
            delays.push(ms);
            return fake.setTimeout(callback, ms);
        },
        clearTimeout: (timer) => fake.clearTimeout(timer),
    };
    return { clock, fake, delays };
}

describe('stop() calls', () => {
    it('stops run without deadlock when called unawaited inside callback', async () => {
        const clock = createFakeClock();
        const jobs = source(5);
        const statuses: [number, string][] = [];
        const limiter = createLimiter<number, number>({
            clock,
            concurrency: 1,
            fetchJob: jobs.fetchJob,
            processJob: async (job) => {
                await sleep(clock, 1_000);
                return { ok: true, data: job };
            },
            onJobDone: (job, result) => {
                statuses.push([job, result.status]);
                if (job === 1) {
                    void limiter.stop();
                }
            },
        });
        const result = await clock.settle(limiter.start());
        // Slot frees before onJobDone: job 2 is in-flight when stop() is invoked.
        expect(result).toEqual({ ok: true, data: { done: 2, failed: 0, released: 0, stoppedBy: 'stop' } });
        expect(statuses).toEqual([
            [1, 'done'],
            [2, 'done'],
        ]);
        expect(jobs.fetches).toBe(2);
        expect(limiter.isIdle()).toBe(true);
    });

    it('waits for full target run when awaited from another limiter callback', async () => {
        const clock = createFakeClock();
        const target = createLimiter<number, number>({
            clock,
            fetchJob: source(3).fetchJob,
            processJob: async (job) => {
                await sleep(clock, 5_000);
                return { ok: true, data: job };
            },
        });
        let stopResult: unknown;
        const other = createLimiter<number, number>({
            clock,
            fetchJob: source(1).fetchJob,
            processJob: (job) => ({ ok: true, data: job }),
            onJobDone: async () => {
                stopResult = await target.stop();
            },
        });
        const targetRun = target.start();
        await clock.advance(1_000);
        await clock.settle(other.start());
        const targetResult = await clock.settle(targetRun);
        expect(targetResult).toEqual({
            ok: true,
            data: { done: 3, failed: 0, released: 0, stoppedBy: 'stop' },
        });
        expect(stopResult).toEqual(targetResult);
    });

    it('resolves concurrent stop() calls identically and idle stop() immediately', async () => {
        const clock = createFakeClock();
        const limiter = createLimiter<number, number>({
            clock,
            fetchJob: source(3).fetchJob,
            processJob: async () => {
                await sleep(clock, 1_000);
                return { ok: true, data: 1 };
            },
        });
        expect(await limiter.stop()).toEqual({
            ok: true,
            data: { done: 0, failed: 0, released: 0, stoppedBy: 'stop' },
        });
        const run = limiter.start();
        const first = limiter.stop();
        const second = limiter.stop({ abort: true });
        const result = await clock.settle(run);
        expect(await first).toEqual(result);
        expect(await second).toEqual(result);
    });
});

describe('timers longer than setTimeout allows', () => {
    it('re-arms clamped timer for retry_backoff delays above 2^31 - 1 ms', async () => {
        const { clock, fake, delays } = recordingClock();
        const starts: number[] = [];
        const limiter = createLimiter<number, string>({
            clock,
            maxWaitMs: Number.POSITIVE_INFINITY,
            fetchJob: source(1).fetchJob,
            processJob: (): JobResult<string> => {
                starts.push(clock.now());
                return starts.length === 1
                    ? { ok: false, error: { type: 'retry_backoff', message: 'later', retryAfterMs: 3_000_000_000 } }
                    : { ok: true, data: 'ok' };
            },
        });
        const result = await fake.settle(limiter.start());
        expect(result.ok && result.data.done).toBe(1);
        expect(starts).toEqual([0, 3_000_000_000]);
        expect(Math.max(...delays)).toBeLessThanOrEqual(MAX_TIMER_MS);
    });

    it('re-arms clamped lock timer for backoff_global delays above 2^31 - 1 ms', async () => {
        const { clock, fake, delays } = recordingClock();
        const starts: number[] = [];
        const limiter = createLimiter<number, string>({
            clock,
            concurrency: 1,
            maxWaitMs: Number.POSITIVE_INFINITY,
            fetchJob: source(2).fetchJob,
            processJob: (job): JobResult<string> => {
                starts.push(clock.now());
                return starts.length === 1
                    ? { ok: false, error: { type: 'backoff_global', message: '503', retryAfterMs: 3_000_000_000 } }
                    : { ok: true, data: `r${job}` };
            },
        });
        const result = await fake.settle(limiter.start());
        expect(result.ok && result.data.done).toBe(2);
        expect(starts).toEqual([0, 3_000_000_000, 3_000_000_000]);
        expect(Math.max(...delays)).toBeLessThanOrEqual(MAX_TIMER_MS);
    });

    it('rejects timeoutMs exceeding 32-bit signed int limit', async () => {
        const result = await createLimiter({
            timeoutMs: 3_000_000_000,
            fetchJob: () => null,
            processJob: () => ({ ok: true, data: 1 }),
        }).start();
        expect(!result.ok && result.error).toEqual({
            code: 'INVALID_CONFIG',
            message: expect.any(String),
            cause: 'timeoutMs must be a positive number <= 2147483647, or 0, false or Infinity to disable it',
        });
    });
});

describe('limiters sharing buckets', () => {
    it('isolates global lock per limiter while sharing buckets', async () => {
        const clock = createFakeClock();
        const buckets = [createRPM(100), createConcurrencyBucket(2)];
        const startsA: [number, number][] = [];
        const startsB: [number, number][] = [];
        const a = createLimiter<number, number>({
            clock,
            buckets,
            concurrency: 1,
            fetchJob: source(2).fetchJob,
            processJob: (job): JobResult<number> => {
                startsA.push([job, clock.now()]);
                return startsA.length === 1
                    ? { ok: false, error: { type: 'backoff_global', message: '429', retryAfterMs: 10_000 } }
                    : { ok: true, data: job };
            },
        });
        const b = createLimiter<number, number>({
            clock,
            buckets,
            concurrency: 1,
            fetchJob: source(5).fetchJob,
            processJob: async (job) => {
                startsB.push([job, clock.now()]);
                await sleep(clock, 1_000);
                return { ok: true, data: job };
            },
        });
        const [resultA, resultB] = await clock.settle(Promise.all([a.start(), b.start()]));
        expect(resultA.ok && resultA.data.done).toBe(2);
        expect(resultB.ok && resultB.data.done).toBe(5);
        expect(startsA).toEqual([
            [1, 0],
            [1, 10_000],
            [2, 10_000],
        ]);
        expect(startsB.map(([, at]) => at)).toEqual([0, 1_000, 2_000, 3_000, 4_000]);
    });
});

describe('attempts outlasting a sliding window', () => {
    it.each([
        ['no wake()', undefined],
        ['wake() after the window passed', 1_500],
        ['wake() shortly before the attempts settle', 4_900],
    ])('starts the next job one window after the attempts settle: %s', async (_name, wakeAt) => {
        const clock = createFakeClock();
        const starts: [number, number][] = [];
        const limiter = createLimiter<number, number>({
            clock,
            concurrency: 3,
            buckets: [createSlidingWindow({ requests: 2, perMs: 1_000 })],
            fetchJob: source(3).fetchJob,
            processJob: async (job) => {
                starts.push([job, clock.now()]);
                await sleep(clock, 5_000);
                return { ok: true, data: job };
            },
        });
        const run = limiter.start();
        if (wakeAt !== undefined) {
            await clock.advance(wakeAt);
            limiter.wake();
        }
        const result = await clock.settle(run);
        expect(result).toEqual({ ok: true, data: { done: 3, failed: 0, released: 0, stoppedBy: 'empty' } });
        // Both booked at t=5000; starting before t=6000 would exceed 2 req/s.
        expect(starts).toEqual([
            [1, 0],
            [2, 0],
            [3, 6_000],
        ]);
    });

    it('unblocks peer limiter when long attempt settles below estimate', async () => {
        const clock = createFakeClock();
        const shared = createSlidingWindow({ tokens: 100, perMs: 1_000 });
        const starts: [string, number][] = [];
        const a = createLimiter<number, number>({
            clock,
            buckets: [shared],
            fetchJob: once({ job: 1, cost: { tokens: 100 } }),
            processJob: async (job) => {
                starts.push(['a', clock.now()]);
                await sleep(clock, 30_000);
                return { ok: true, data: job, usage: { tokens: 10 } };
            },
        });
        const b = createLimiter<number, number>({
            clock,
            buckets: [shared],
            fetchJob: once({ job: 2, cost: { tokens: 90 } }),
            processJob: (job) => {
                starts.push(['b', clock.now()]);
                return { ok: true, data: job };
            },
        });
        const runs = Promise.all([a.start(), b.start()]);
        await clock.advance(1_500);
        // Reservation from a is older than window; wake must not unblock b.
        b.wake();
        await clock.advance(28_499);
        expect(starts).toEqual([['a', 0]]);
        expect(b.getStatus()).toMatchObject({ state: 'running', buffered: 1 });
        await clock.settle(runs);
        // a settled 100 -> 10, freeing 90 for b immediately.
        expect(starts).toEqual([
            ['a', 0],
            ['b', 30_000],
        ]);
    });

    it('starts waiting job when settled booking expires during a long in-flight attempt', async () => {
        const clock = createFakeClock();
        const starts: [string, number][] = [];
        const entries = [
            { job: 'long', cost: { tokens: 60 } },
            { job: 'short', cost: { tokens: 40 } },
            { job: 'third', cost: { tokens: 40 } },
        ];
        const limiter = createLimiter<string, string>({
            clock,
            concurrency: 3,
            buckets: [createSlidingWindow({ tokens: 100, perMs: 1_000 })],
            fetchJob: () => entries.shift() ?? null,
            processJob: async (job) => {
                starts.push([job, clock.now()]);
                await sleep(clock, job === 'long' ? 10_000 : 100);
                return { ok: true, data: job };
            },
        });
        const result = await clock.settle(limiter.start());
        expect(result).toEqual({ ok: true, data: { done: 3, failed: 0, released: 0, stoppedBy: 'empty' } });
        // 'short' settles at t=100 and expires at t=1100 while 'long' runs until t=10000.
        expect(starts).toEqual([
            ['long', 0],
            ['short', 0],
            ['third', 1_100],
        ]);
    });

    it('reclaims expired capacity despite another limiter holding a hung attempt', async () => {
        const clock = createFakeClock();
        const shared = createSlidingWindow({ tokens: 100, perMs: 1_000 });
        const hung = createLimiter<number, number>({
            clock,
            buckets: [shared],
            fetchJob: once({ job: 0, cost: { tokens: 60 } }),
            processJob: () => new Promise<never>(() => {}),
        });
        const starts: [number, number][] = [];
        const jobs = source(2);
        const limiter = createLimiter<number, number>({
            clock,
            buckets: [shared],
            fetchJob: () => {
                const fetched = jobs.fetchJob();
                return fetched && { ...fetched, cost: { tokens: 40 } };
            },
            processJob: (job) => {
                starts.push([job, clock.now()]);
                return { ok: true, data: job };
            },
        });
        void hung.start();
        const result = await clock.settle(limiter.start());
        expect(result).toEqual({ ok: true, data: { done: 2, failed: 0, released: 0, stoppedBy: 'empty' } });
        // 60 stay held by hung attempt; job 1's 40 expire at t=1000.
        expect(starts).toEqual([
            [1, 0],
            [2, 1_000],
        ]);
    });

    it('excludes recheckMs from maxWaitMs when in-flight attempt may free capacity', async () => {
        const clock = createFakeClock();
        const starts: [string, number][] = [];
        const entries = [
            { job: 'settled', cost: { tokens: 40 } },
            { job: 'in flight', cost: { tokens: 60 } },
            { job: 'waiting', cost: { tokens: 40 } },
        ];
        const limiter = createLimiter<string, string>({
            clock,
            concurrency: 3,
            maxWaitMs: 1_000,
            // Settled bookings expire after a day, far beyond maxWaitMs.
            buckets: [createSlidingWindow({ tokens: 100, perMs: 86_400_000 })],
            fetchJob: () => entries.shift() ?? null,
            processJob: async (job) => {
                starts.push([job, clock.now()]);
                if (job !== 'in flight') {
                    return { ok: true, data: job };
                }
                await sleep(clock, 5_000);
                return { ok: true, data: job, usage: { tokens: 10 } };
            },
        });
        const result = await clock.settle(limiter.start());
        expect(result).toEqual({ ok: true, data: { done: 3, failed: 0, released: 0, stoppedBy: 'empty' } });
        expect(starts).toEqual([
            ['settled', 0],
            ['in flight', 0],
            ['waiting', 5_000],
        ]);
    });
});

describe('wake() around self-stopping runs', () => {
    it('ignores wake() while stopping or after max_wait_exceeded; start() resumes', async () => {
        const clock = createFakeClock();
        const jobs = source(3);
        const limiter = createLimiter<number, number>({
            clock,
            concurrency: 2,
            buckets: [createRPM(1)],
            maxWaitMs: 1_000,
            fetchJob: jobs.fetchJob,
            processJob: async (job) => {
                await sleep(clock, 5_000);
                return { ok: true, data: job };
            },
        });
        const run = limiter.start();
        // Job 2 wait (60s) exceeds maxWaitMs (1s), stopping run.
        await clock.advance(0);
        expect(jobs.fetches).toBe(1);
        limiter.wake();
        await clock.advance(0);
        expect(jobs.fetches).toBe(1);
        const result = await clock.settle(run);
        expect(result).toEqual({
            ok: true,
            data: { done: 1, failed: 0, released: 0, stoppedBy: 'max_wait_exceeded' },
        });
        expect(limiter.isIdle()).toBe(true);

        // wake() stays ignored after max_wait_exceeded.
        await clock.advance(60_000);
        expect(limiter.wake()).toEqual({
            state: 'idle',
            running: 0,
            buffered: 0,
            lockUntil: 0,
            lastStoppedBy: 'max_wait_exceeded',
        });
        expect(jobs.fetches).toBe(1);
        const resumed = limiter.start();
        expect(jobs.fetches).toBe(2);
        expect(limiter.wake().state).toBe('running');
        await clock.settle(limiter.stop());
        await clock.settle(resumed);
    });
});

describe('runAll when the run fails', () => {
    it('returns run error alongside completed and released item outcomes', async () => {
        const clock = createFakeClock();
        let checks = 0;
        const failing = createBucket({
            getWaitMs: () => {
                checks++;
                if (checks > 2) {
                    throw new Error('bucket broke');
                }
                return 0;
            },
        });
        const finished: number[] = [];
        const options: Omit<LimiterOptions<number, number>, 'fetchJob' | 'onJobDone'> = {
            clock,
            concurrency: 1,
            buckets: [failing],
            processJob: (job) => ({ ok: true, data: job }),
            onAttempt: (job) => {
                finished.push(job);
            },
        };
        const result = await clock.settle(runAll([{ job: 1 }, { job: 2 }, { job: 3 }], options));
        expect(finished).toEqual([1]);
        expect(result).toMatchObject({
            ok: false,
            error: { code: 'BUCKET_FAILED' },
            data: [
                { ok: true, status: 'done', data: 1 },
                { ok: false, status: 'released', error: { code: 'STOPPED' } },
                { ok: false, status: 'released', error: { code: 'STOPPED' } },
            ],
        });
    });
});

describe('stale stragglers with a real-world clock', () => {
    it('requeues stale backoff_global straggler after unlock without re-locking', async () => {
        // Non-zero base timestamp ensures straggler is not compared against lockedSince=0.
        const clock = createFakeClock(1_700_000_000_000);
        const t0 = clock.now();
        const starts: [number, number][] = [];
        const limiter = createLimiter<number, number>({
            clock,
            concurrency: 2,
            fetchJob: source(3).fetchJob,
            processJob: async (job): Promise<JobResult<number>> => {
                starts.push([job, clock.now() - t0]);
                const attempt = starts.filter(([id]) => id === job).length;
                if (job === 1 && attempt === 1) {
                    await sleep(clock, 100);
                    return { ok: false, error: { type: 'backoff_global', message: '503', retryAfterMs: 1_000 } };
                }
                if (job === 2 && attempt === 1) {
                    // Started before lock, fails after unlock (stale straggler).
                    await sleep(clock, 5_000);
                    return { ok: false, error: { type: 'backoff_global', message: '503', retryAfterMs: 60_000 } };
                }
                await sleep(clock, 100);
                return { ok: true, data: job };
            },
        });
        const result = await clock.settle(limiter.start());
        expect(result).toEqual({ ok: true, data: { done: 3, failed: 0, released: 0, stoppedBy: 'empty' } });
        expect(starts).toEqual([
            [1, 0],
            [2, 0],
            [1, 1_100],
            [3, 1_200],
            [2, 5_000],
        ]);
    });
});

describe('clock with no-op clearTimeout', () => {
    it('ignores timers that fire after the run has ended', async () => {
        const fake = createFakeClock();
        const clock: Clock = { now: () => fake.now(), setTimeout: fake.setTimeout, clearTimeout: () => {} };
        const fetches: number[] = [];
        const limiter = createLimiter<number, number>({
            clock,
            // Job 2 timer pending when run stops; no-op clearTimeout leaves timer intact.
            buckets: [createRPM(1)],
            fetchJob: () => {
                fetches.push(fake.now());
                return { job: fetches.length };
            },
            processJob: (job) => ({ ok: true, data: job }),
        });
        const run = limiter.start();
        await fake.advance(1_000);
        const result = await fake.settle(limiter.stop());
        expect(result.ok && result.data.done).toBe(1);
        await fake.advance(120_000);
        expect(fetches).toEqual([0]);
        expect(limiter.isIdle()).toBe(true);
        expect(await run).toEqual(result);
    });
});

describe('exact limits', () => {
    it.each([0, 1, 3])('maxRetries: %p allows exactly maxRetries + 1 attempts', async (maxRetries) => {
        const clock = createFakeClock();
        let attempts = 0;
        const codes: string[] = [];
        const limiter = createLimiter<number, number>({
            clock,
            maxRetries,
            fetchJob: source(1).fetchJob,
            processJob: (): JobResult<number> => {
                attempts++;
                return { ok: false, error: { type: attempts % 2 ? 'retry_immediate' : 'retry_backoff', message: 'x' } };
            },
            onJobDone: (_job, result) => {
                codes.push(result.ok ? 'done' : result.error.code);
            },
        });
        await clock.settle(limiter.start());
        expect(attempts).toBe(maxRetries + 1);
        expect(codes).toEqual(['RETRIES_EXHAUSTED']);
    });

    it('extends probe delay when concurrent backoff_global requests longer retryAfterMs', async () => {
        const clock = createFakeClock();
        const starts: [number, number][] = [];
        const limiter = createLimiter<number, number>({
            clock,
            concurrency: 2,
            fetchJob: source(2).fetchJob,
            processJob: async (job): Promise<JobResult<number>> => {
                starts.push([job, clock.now()]);
                if (starts.length <= 2) {
                    // Job 1 locks for 1s; concurrent job 2 fails later requesting 5s.
                    await sleep(clock, job * 100);
                    const retryAfterMs = job === 1 ? 1_000 : 5_000;
                    return { ok: false, error: { type: 'backoff_global', message: '429', retryAfterMs } };
                }
                return { ok: true, data: job };
            },
        });
        const result = await clock.settle(limiter.start());
        expect(result.ok && result.data.done).toBe(2);
        expect(starts).toEqual([
            [1, 0],
            [2, 0],
            [1, 5_200],
            [2, 5_200],
        ]);
    });

    it('grants each run a fresh maxWaitMs budget for a persisted lock', async () => {
        const clock = createFakeClock();
        let failUntil = 16_000;
        const starts: number[] = [];
        const limiter = createLimiter<number, number>({
            clock,
            concurrency: 1,
            maxWaitMs: 10_000,
            fetchJob: () => ({ job: 1 }),
            processJob: (): JobResult<number> => {
                starts.push(clock.now());
                if (clock.now() < failUntil) {
                    return { ok: false, error: { type: 'backoff_global', message: '503', retryAfterMs: 4_000 } };
                }
                failUntil = Number.POSITIVE_INFINITY;
                void limiter.stop();
                return { ok: true, data: 1 };
            },
        });
        // Probes at t=4s and t=8s fail; next 4s probe exceeds 10s budget.
        const first = await clock.settle(limiter.start());
        expect(first.ok && first.data.stoppedBy).toBe('max_wait_exceeded');
        expect(starts).toEqual([0, 4_000, 8_000]);
        // New run receives fresh budget from start; probe at t=16s succeeds.
        const second = await clock.settle(limiter.start());
        expect(second.ok && second.data.done).toBe(1);
        expect(starts).toEqual([0, 4_000, 8_000, 12_000, 16_000]);
    });
});

describe('no stall while locked', () => {
    it('wakes at earliest retryAt when probe candidate exceeds limit and buffer is full', async () => {
        const clock = createFakeClock();
        let isClosed = false;
        // Job 2 cost exceeds limit post-attempt, disqualifying it as probe candidate.
        const closing = createBucket({
            getWaitMs: (cost) => (isClosed && cost.special ? Number.POSITIVE_INFINITY : 0),
        });
        const starts: [number, number][] = [];
        const outcomes: [number, string][] = [];
        const limiter = createLimiter<number, number>({
            clock,
            concurrency: 2,
            buckets: [closing],
            fetchJob: (() => {
                let next = 1;
                return () => (next <= 3 ? { job: next, cost: next++ === 2 ? { special: 1 } : {} } : null);
            })(),
            processJob: async (job): Promise<JobResult<number>> => {
                starts.push([job, clock.now()]);
                if (starts.filter(([id]) => id === job).length > 1) {
                    return { ok: true, data: job };
                }
                await sleep(clock, job === 1 ? 100 : 200);
                if (job === 2) {
                    isClosed = true;
                    return { ok: false, error: { type: 'backoff_global', message: '503', retryAfterMs: 1_000 } };
                }
                return { ok: false, error: { type: 'retry_backoff', message: 'busy', retryAfterMs: 10_000 } };
            },
            onJobDone: (job, result) => {
                outcomes.push([job, result.ok ? 'done' : result.error.code]);
            },
        });
        // Jobs 1 and 3 sleep while job 2 locks until t=1200.
        // At t=1200 buffer is saturated with sleeping jobs; retry timer must wake scheduling loop.
        const result = await clock.settle(limiter.start());
        expect(result).toEqual({ ok: true, data: { done: 2, failed: 1, released: 0, stoppedBy: 'empty' } });
        expect(outcomes).toEqual([
            [2, 'COST_EXCEEDS_LIMIT'],
            [1, 'done'],
            [3, 'done'],
        ]);
        expect(starts).toEqual([
            [1, 0],
            [2, 0],
            [3, 100],
            [1, 10_100],
            [3, 10_300],
        ]);
    });
});

/** Runs fn and collects unhandled rejections across a macrotask turn. */
async function collectUnhandledRejections(fn: () => Promise<unknown>): Promise<unknown[]> {
    const seen: unknown[] = [];
    function onRejection(reason: unknown): void {
        seen.push(reason);
    }
    process.on('unhandledRejection', onRejection);
    try {
        await fn();
        await new Promise((resolve) => setTimeout(resolve, 10));
    } finally {
        process.off('unhandledRejection', onRejection);
    }
    return seen;
}

describe('rejecting async callbacks', () => {
    it('swallows async log rejection without unhandled rejection or run failure', async () => {
        let calls = 0;
        const clock = createFakeClock();
        const limiter = createLimiter<number, string>({
            clock,
            fetchJob: source(2).fetchJob,
            processJob: (job) => ({ ok: true, data: `result ${job}` }),
            log: async () => {
                calls++;
                throw new Error('log sink down');
            },
        });
        let result: unknown;
        const unhandled = await collectUnhandledRejections(async () => {
            result = await clock.settle(limiter.start());
        });
        expect(unhandled).toEqual([]);
        expect(calls).toBeGreaterThan(0);
        expect(result).toEqual({ ok: true, data: { done: 2, failed: 0, released: 0, stoppedBy: 'empty' } });
    });

    it('logs async settle/unsubscribe rejections as BUCKET_FAILED without unhandled rejection', async () => {
        const failures: [string, string][] = [];
        const settleRejects = createBucket({
            settle: async () => {
                throw new Error('settle: redis down');
            },
        });
        const unsubscribeRejects = createBucket({
            subscribe: () => async () => {
                throw new Error('unsubscribe: redis down');
            },
        });
        const clock = createFakeClock();
        const limiter = createLimiter<number, string>({
            clock,
            buckets: [settleRejects, unsubscribeRejects],
            fetchJob: source(2).fetchJob,
            processJob: (job) => ({ ok: true, data: `result ${job}` }),
            log: (entry) => {
                if (entry.code === 'BUCKET_FAILED') {
                    failures.push([(entry.data as Error).message, entry.message]);
                }
            },
        });
        let result: unknown;
        const unhandled = await collectUnhandledRejections(async () => {
            result = await clock.settle(limiter.start());
        });
        expect(unhandled).toEqual([]);
        expect(result).toEqual({ ok: true, data: { done: 2, failed: 0, released: 0, stoppedBy: 'empty' } });
        expect(failures).toEqual([
            ['settle: redis down', "A bucket's settle threw or rejected; the run continues."],
            ['settle: redis down', "A bucket's settle threw or rejected; the run continues."],
            ['unsubscribe: redis down', "A bucket's unsubscribe threw or rejected; the run continues."],
        ]);
    });

    it('fails run with BUCKET_FAILED on async subscribe rejection without unhandled rejection', async () => {
        const subscribeRejects = createBucket({
            subscribe: (async () => {
                throw new Error('subscribe: redis down');
            }) as never,
        });
        const clock = createFakeClock();
        const limiter = createLimiter<number, string>({
            clock,
            buckets: [subscribeRejects],
            fetchJob: source(2).fetchJob,
            processJob: (job) => ({ ok: true, data: `result ${job}` }),
        });
        let result: unknown;
        const unhandled = await collectUnhandledRejections(async () => {
            result = await clock.settle(limiter.start());
        });
        expect(unhandled).toEqual([]);
        expect(result).toMatchObject({ ok: false, error: { code: 'BUCKET_FAILED' } });
    });

    it('swallows rejecting concurrency bucket listener without unhandled rejection', async () => {
        const bucket = createConcurrencyBucket(1);
        bucket.subscribe?.(async () => {
            throw new Error('listener down');
        });
        const unhandled = await collectUnhandledRejections(async () => {
            bucket.settle(bucket.reserve({ requests: 1 }, 0), {}, 0);
        });
        expect(unhandled).toEqual([]);
    });
});

describe('hostile fetched entries', () => {
    function hostileEntries(): [string, unknown][] {
        const revoked = Proxy.revocable({ job: 1 }, {});
        revoked.revoke();
        const getters = {
            job: 1,
            get cost(): never {
                throw new Error('lazy getter failed');
            },
        };
        return [
            ['a cost getter that throws', getters],
            ['a revoked Proxy as entry', revoked.proxy],
        ];
    }

    for (const [name, entry] of hostileEntries()) {
        it(`fails with FETCH_FAILED for ${name} without hanging or unhandled rejection`, async () => {
            const clock = createFakeClock();
            let fetches = 0;
            const limiter = createLimiter<number, string>({
                clock,
                fetchJob: () => (fetches++ === 0 ? (entry as FetchedJob<number>) : null),
                processJob: (job) => ({ ok: true, data: `result ${job}` }),
            });
            let result: unknown;
            const unhandled = await collectUnhandledRejections(async () => {
                result = await clock.settle(limiter.start());
            });
            expect(unhandled).toEqual([]);
            expect(result).toMatchObject({ ok: false, error: { code: 'FETCH_FAILED' } });
            expect(limiter.isIdle()).toBe(true);
        });
    }
});

describe('failing clock', () => {
    /** Fake clock whose methods can be toggled to fail mid-run. */
    function breakableClock() {
        const fake = createFakeClock();
        const broken: { now?: () => number; setTimeout?: boolean; clearTimeout?: boolean } = {};
        const clock: Clock = {
            now: () => (broken.now ? broken.now() : fake.now()),
            setTimeout(callback, ms) {
                if (broken.setTimeout) {
                    throw new Error('setTimeout broke');
                }
                return fake.setTimeout(callback, ms);
            },
            clearTimeout(timer) {
                if (broken.clearTimeout) {
                    throw new Error('clearTimeout broke');
                }
                fake.clearTimeout(timer);
            },
        };
        return { fake, broken, clock };
    }

    function throwingNow(): number {
        throw new Error('now broke');
    }

    it.each([
        ['throws', throwingNow, new Error('now broke')],
        ['returns NaN', () => Number.NaN, Number.NaN],
        ['returns Infinity', () => Number.POSITIVE_INFINITY, Number.POSITIVE_INFINITY],
        ['returns a non-number', () => '5' as never, '5'],
    ])('fails start() with CLOCK_FAILED when now() %s without fetching', async (_name, now, cause) => {
        const { fake, broken, clock } = breakableClock();
        broken.now = now;
        const outcomes: [number, string][] = [];
        const limiter = createLimiter<number, number>({
            clock,
            fetchJob: source(3).fetchJob,
            processJob: (job) => ({ ok: true, data: job }),
            onJobDone: (job, outcome) => {
                outcomes.push([job, outcome.ok ? 'done' : outcome.error.code]);
            },
        });
        let result: unknown;
        const unhandled = await collectUnhandledRejections(async () => {
            result = await fake.settle(limiter.start());
        });
        expect(unhandled).toEqual([]);
        expect(result).toEqual({ ok: false, error: { code: 'CLOCK_FAILED', message: expect.any(String), cause } });
        expect(outcomes).toEqual([]);
        expect(limiter.getStatus()).toMatchObject({ state: 'idle', lastStoppedBy: 'error' });

        // Recovers once clock is restored.
        broken.now = undefined;
        expect(await fake.settle(limiter.start())).toEqual({
            ok: true,
            data: { done: 3, failed: 0, released: 0, stoppedBy: 'empty' },
        });
    });

    it('reports CLOCK_FAILED instead of max_wait_exceeded when now() fails while locked', async () => {
        const { fake, broken, clock } = breakableClock();
        let calls = 0;
        const limiter = createLimiter<number, number>({
            clock,
            maxWaitMs: 1_000,
            concurrency: 1,
            fetchJob: source(2).fetchJob,
            processJob: (job): JobResult<number> =>
                calls++ === 0
                    ? { ok: false, error: { type: 'backoff_global', message: 'down', retryAfterMs: 5_000 } }
                    : { ok: true, data: job },
        });
        // Lock lasts until t=5000, outlasting run.
        expect(await fake.settle(limiter.start())).toEqual({
            ok: true,
            data: { done: 0, failed: 0, released: 1, stoppedBy: 'max_wait_exceeded' },
        });
        await fake.advance(10_000);
        // Lock expired, but last valid clock reading is still inside it.
        broken.now = throwingNow;
        expect(await fake.settle(limiter.start())).toMatchObject({ ok: false, error: { code: 'CLOCK_FAILED' } });
        broken.now = undefined;
        expect(await fake.settle(limiter.start())).toEqual({
            ok: true,
            data: { done: 1, failed: 0, released: 0, stoppedBy: 'empty' },
        });
    });

    it('ends run with CLOCK_FAILED when now() throws mid-flight; attempts finish and free bucket slots', async () => {
        const { fake, broken, clock } = breakableClock();
        const shared = createConcurrencyBucket(2);
        const window = createSlidingWindow({ tokens: 100, perMs: 1_000 });
        const outcomes: [number, string][] = [];
        const logs: string[] = [];
        const limiter = createLimiter<number, number>({
            clock,
            concurrency: 2,
            buckets: [shared, window],
            fetchJob: () => {
                const fetched = jobs.fetchJob();
                return fetched && { ...fetched, cost: { tokens: 50 } };
            },
            processJob: async (job) => {
                await sleep(fake, 1_000);
                return { ok: true, data: job };
            },
            onJobDone: (job, outcome) => {
                outcomes.push([job, outcome.ok ? 'done' : outcome.error.code]);
            },
            log: (entry) => {
                if (entry.code === 'CLOCK_FAILED') {
                    logs.push(entry.code);
                }
            },
        });
        const jobs = source(4);
        let result: unknown;
        const unhandled = await collectUnhandledRejections(async () => {
            const run = limiter.start();
            await fake.advance(500);
            expect(limiter.getStatus()).toMatchObject({ running: 2 });
            broken.now = throwingNow;
            result = await fake.settle(run);
        });
        expect(unhandled).toEqual([]);
        expect(result).toMatchObject({ ok: false, error: { code: 'CLOCK_FAILED', cause: new Error('now broke') } });
        // Both running attempts finish; jobs 3 and 4 are never fetched.
        expect(outcomes).toEqual([
            [1, 'done'],
            [2, 'done'],
        ]);
        expect(jobs.fetches).toBe(2);
        // Logged once despite repeated clock read failures.
        expect(logs).toEqual(['CLOCK_FAILED']);
        expect(limiter.isIdle()).toBe(true);
        // Verify no leaked reservations in shared buckets.
        expect(shared.getWaitMs({ requests: 1 }, 0)).toBe(0);
        const second = shared.reserve({ requests: 1 }, 0);
        expect(shared.getWaitMs({ requests: 1 }, 0)).toBe(0);
        shared.settle(second, {}, 0);
        expect(window.getWaitMs({ tokens: 1 }, 10_000)).toBe(0);
    });

    it('fails with CLOCK_FAILED when setTimeout throws for wake-up timer', async () => {
        const { fake, broken, clock } = breakableClock();
        broken.setTimeout = true;
        const started: number[] = [];
        const limiter = createLimiter<number, number>({
            clock,
            // Job 2 needs a timer for the window wait.
            buckets: [createRPM(1)],
            fetchJob: source(2).fetchJob,
            processJob: (job) => {
                started.push(job);
                return { ok: true, data: job };
            },
        });
        const result = await fake.settle(limiter.start());
        expect(result).toMatchObject({
            ok: false,
            error: { code: 'CLOCK_FAILED', cause: new Error('setTimeout broke') },
        });
        expect(started).toEqual([1]);
        expect(limiter.isIdle()).toBe(true);
    });

    it('completes run when only clearTimeout throws', async () => {
        const { fake, broken, clock } = breakableClock();
        broken.clearTimeout = true;
        const limiter = createLimiter<number, number>({
            clock,
            buckets: [createSlidingWindow({ requests: 1, perMs: 1_000 })],
            timeoutMs: 5_000,
            fetchJob: source(3).fetchJob,
            processJob: async (job) => {
                await sleep(fake, 100);
                return { ok: true, data: job };
            },
        });
        expect(await fake.settle(limiter.start())).toEqual({
            ok: true,
            data: { done: 3, failed: 0, released: 0, stoppedBy: 'empty' },
        });
    });

    it('resolves queued pushes with CLOCK_FAILED instead of rejecting or hanging', async () => {
        const { fake, broken, clock } = breakableClock();
        broken.now = throwingNow;
        const queue = createQueue<number, number>({
            clock,
            concurrency: 1,
            processJob: (job) => ({ ok: true, data: job }),
        });
        const outcomes = await fake.settle(Promise.all([queue.push(1), queue.push(2)]));
        expect(outcomes.map((outcome) => [outcome.status, !outcome.ok && outcome.error.code])).toEqual([
            ['released', 'CLOCK_FAILED'],
            ['released', 'CLOCK_FAILED'],
        ]);
        broken.now = undefined;
        expect(await fake.settle(queue.push(3))).toEqual({ ok: true, status: 'done', data: 3 });
    });
});
