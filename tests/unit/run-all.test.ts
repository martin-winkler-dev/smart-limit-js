// Copyright 2026 Martin Winkler
// SPDX-License-Identifier: Apache-2.0

import { describe, expect, it } from 'bun:test';
import { createRPM, createTPM, type LogEntry, runAll } from '../../src/index.js';
import { createFakeClock } from '../../src/testing.js';

describe('runAll', () => {
    it('resolves with one JobOutcome per item in input order', async () => {
        const clock = createFakeClock();
        const attempts: string[] = [];
        const promise = runAll<string, string>(
            [{ job: 'slow' }, { job: 'bad' }, { job: 'fast', cost: { tokens: 1 } }],
            {
                clock,
                processJob: async (job) => {
                    await new Promise<void>((resolve) => clock.setTimeout(resolve, job === 'slow' ? 5_000 : 1));
                    return job === 'bad'
                        ? { ok: false, error: { type: 'fatal', message: 'no' } }
                        : { ok: true, data: job.toUpperCase() };
                },
                onAttempt: (job) => {
                    attempts.push(job);
                },
            },
        );
        const result = await clock.settle(promise);
        expect(result.ok && result.data.map((item) => [item.status, item.ok ? item.data : item.error.code])).toEqual([
            ['done', 'SLOW'],
            ['failed', 'FATAL'],
            ['done', 'FAST'],
        ]);
        expect(attempts.sort()).toEqual(['bad', 'fast', 'slow']);
    });

    it('runs sparse arrays including holes as undefined job and returns dense results', async () => {
        const clock = createFakeClock();
        const seen: (string | undefined)[] = [];
        const items: { job: string }[] = [];
        items[0] = { job: 'a' };
        items[2] = { job: 'c' };
        const result = await clock.settle(
            runAll<string | undefined, string>(items, {
                clock,
                processJob: (job) => {
                    seen.push(job);
                    return { ok: true, data: String(job) };
                },
            }),
        );
        expect(seen).toEqual(['a', undefined, 'c']);
        expect(result.ok && result.data).toEqual([
            { ok: true, status: 'done', data: 'a' },
            { ok: true, status: 'done', data: 'undefined' },
            { ok: true, status: 'done', data: 'c' },
        ]);
        expect(result.ok && 1 in result.data).toBe(true);
    });

    it('releases unfinished items with MAX_WAIT_EXCEEDED', async () => {
        const clock = createFakeClock();
        const promise = runAll<number, number>([{ job: 1 }, { job: 2 }], {
            clock,
            concurrency: 1,
            buckets: [createRPM(10)],
            processJob: () => ({
                ok: false,
                error: { type: 'backoff_global', message: '429', retryAfterMs: 3_600_000 },
            }),
        });
        const result = await clock.settle(promise);
        expect(result.ok && result.data.map((item) => [item.status, !item.ok && item.error.code])).toEqual([
            ['released', 'MAX_WAIT_EXCEEDED'],
            ['released', 'MAX_WAIT_EXCEEDED'],
        ]);
    });

    it('aborts running attempts on signal, keeps finished outcomes, and releases remaining items', async () => {
        const clock = createFakeClock();
        const controller = new AbortController();
        const aborted: number[] = [];
        const promise = runAll<number, number>([{ job: 1 }, { job: 2 }, { job: 3 }], {
            clock,
            concurrency: 1,
            signal: controller.signal,
            processJob: (job, { signal }) =>
                new Promise((resolve) => {
                    if (job === 1) {
                        resolve({ ok: true, data: 1 });
                        return;
                    }
                    signal.addEventListener('abort', () => {
                        aborted.push(job);
                        resolve({ ok: false, error: { type: 'retry_immediate', message: 'aborted' } });
                    });
                }),
        });
        await clock.advance(10);
        controller.abort();
        const result = await clock.settle(promise);
        expect(aborted).toEqual([2]);
        expect(result).toEqual({
            ok: true,
            data: [
                { ok: true, status: 'done', data: 1 },
                { ok: false, status: 'released', error: expect.objectContaining({ code: 'STOPPED' }) },
                { ok: false, status: 'released', error: expect.objectContaining({ code: 'STOPPED' }) },
            ],
        });
    });

    it('releases all items without running when signal is already aborted', async () => {
        const clock = createFakeClock();
        let calls = 0;
        const result = await clock.settle(
            runAll<number, number>([{ job: 1 }, { job: 2 }], {
                clock,
                signal: AbortSignal.abort(),
                processJob: (job) => {
                    calls++;
                    return { ok: true, data: job };
                },
            }),
        );
        expect(calls).toBe(0);
        expect(result.ok && result.data.map((item) => item.status)).toEqual(['released', 'released']);
    });

    it('rejects non-AbortSignal with INVALID_CONFIG', async () => {
        const result = await runAll([{ job: 1 }], {
            processJob: () => ({ ok: true, data: 1 }),
            signal: {} as AbortSignal,
        });
        expect(result).toMatchObject({
            ok: false,
            error: { code: 'INVALID_CONFIG', cause: 'signal must be an AbortSignal' },
        });
        expect('data' in result).toBe(false);
    });

    it('propagates INVALID_CONFIG for invalid options or non-array items', async () => {
        const missing = await runAll([{ job: 1 }], {} as never);
        expect(!missing.ok && missing.error.code).toBe('INVALID_CONFIG');
        const notArray = await runAll('jobs' as never, { processJob: () => ({ ok: true, data: 1 }) });
        expect(!notArray.ok && notArray.error.code).toBe('INVALID_CONFIG');
    });

    it.each([
        ['a raw value', ['a', 'b']],
        ['null', [{ job: 1 }, null]],
        ['defined undefined element', [{ job: 1 }, undefined]],
        ['an object without job', [{ job: 1 }, { cost: { tokens: 1 } }]],
    ])('rejects %s item with INVALID_CONFIG without running any job', async (_name, items) => {
        let calls = 0;
        const result = await runAll(items as never, {
            processJob: () => {
                calls++;
                return { ok: true, data: 1 };
            },
        });
        const index = items.findIndex((item) => typeof item !== 'object' || item === null || !('job' in item));
        expect(result).toMatchObject({
            ok: false,
            error: { code: 'INVALID_CONFIG', cause: `items[${index}] must be an object with a job property` },
        });
        expect('data' in result).toBe(false);
        expect(calls).toBe(0);
    });

    it('accepts items with undefined, null, or inherited job property', async () => {
        const seen: unknown[] = [];
        const result = await runAll<unknown, number>(
            [{ job: undefined }, { job: null }, Object.create({ job: 'inherited' })],
            {
                processJob: (job) => {
                    seen.push(job);
                    return { ok: true, data: seen.length };
                },
            },
        );
        expect(result.ok && result.data.map((item) => item.status)).toEqual(['done', 'done', 'done']);
        expect(seen).toEqual([undefined, null, 'inherited']);
    });

    it('resolves with INVALID_CONFIG when item or options throw on read', async () => {
        function processJob() {
            return { ok: true as const, data: 1 };
        }
        const getterItem = {
            get job(): never {
                throw new Error('item getter failed');
            },
        };
        const revokedItem = Proxy.revocable({ job: 1 }, {});
        revokedItem.revoke();
        const revokedItems = Proxy.revocable([{ job: 1 }], {});
        revokedItems.revoke();
        const getterOptions = {
            processJob,
            get concurrency(): never {
                throw new Error('options getter failed');
            },
        };
        const results = await Promise.all([
            runAll([getterItem as never], { processJob }),
            runAll([revokedItem.proxy], { processJob }),
            runAll(revokedItems.proxy, { processJob }),
            runAll([{ job: 1 }], getterOptions),
        ]);
        for (const result of results) {
            expect(result).toMatchObject({ ok: false, error: { code: 'INVALID_CONFIG', cause: expect.any(Error) } });
        }
    });

    it('reads limiter options inherited from prototype', async () => {
        const clock = createFakeClock();
        let running = 0;
        let maxRunning = 0;
        const options = Object.create({
            clock,
            concurrency: 1,
            processJob: async (job: number) => {
                running++;
                maxRunning = Math.max(maxRunning, running);
                await new Promise<void>((resolve) => clock.setTimeout(resolve, 10));
                running--;
                return { ok: true, data: job };
            },
        });
        const result = await clock.settle(runAll([{ job: 1 }, { job: 2 }, { job: 3 }], options));
        expect(result.ok && result.data.map((outcome) => outcome.status)).toEqual(['done', 'done', 'done']);
        expect(maxRunning).toBe(1);
    });

    it('resolves when last item finishes without waiting for bucket refill', async () => {
        const clock = createFakeClock();
        const promise = runAll<number, number>([{ job: 1, cost: { tokens: 3 } }], {
            concurrency: 1,
            clock,
            buckets: [createTPM(10)],
            processJob: () => ({ ok: true, data: 1, usage: { tokens: 15 } }),
        });
        const result = await clock.settle(promise);
        expect(result.ok && result.data.map((item) => item.status)).toEqual(['done']);
        expect(clock.now()).toBe(0);
    });

    it('resolves empty list immediately even with full buckets', async () => {
        const clock = createFakeClock();
        const promise = runAll<number, number>([], {
            clock,
            buckets: [createRPM(1, { used: 1 })],
            processJob: () => ({ ok: true, data: 1 }),
        });
        expect(await clock.settle(promise)).toEqual({ ok: true, data: [] });
        expect(clock.now()).toBe(0);
    });

    it('waits for retry of last item after all items are fetched', async () => {
        const clock = createFakeClock();
        let attempts = 0;
        const promise = runAll<number, number>([{ job: 1 }], {
            clock,
            processJob: () =>
                ++attempts === 1
                    ? { ok: false, error: { type: 'retry_backoff', message: 'busy', retryAfterMs: 1_000 } }
                    : { ok: true, data: attempts },
        });
        const result = await clock.settle(promise);
        expect(result.ok && result.data[0]).toEqual({ ok: true, status: 'done', data: 2 });
        expect(clock.now()).toBe(1_000);
    });

    it('logs caller job instead of internal wrapper in failure and HOOK_FAILED logs', async () => {
        const logs: LogEntry[] = [];
        await runAll<string, string>([{ job: 'a' }], {
            processJob: () => ({ ok: false, error: { type: 'fatal', message: 'no' } }),
            onJobDone: () => {
                throw new Error('hook');
            },
            log: (entry) => logs.push(entry),
        });
        const jobs = logs
            .filter((entry) => entry.level === 'error')
            .map((entry) => [entry.code, (entry.data as { job: unknown }).job]);
        expect(jobs).toEqual([
            ['FATAL', 'a'],
            ['HOOK_FAILED', 'a'],
        ]);
    });

    it('calls onJobDone for all unfinished items including unfetched ones', async () => {
        const clock = createFakeClock();
        const controller = new AbortController();
        const calls: string[] = [];
        const logs: LogEntry[] = [];
        const promise = runAll<string, string>(
            ['a', 'b', 'c', 'd'].map((job) => ({ job, cost: { tokens: 60 } })),
            {
                clock,
                concurrency: 2,
                maxBufferSize: 1,
                buckets: [createTPM(100)],
                signal: controller.signal,
                processJob: async (job) => {
                    await new Promise<void>((resolve) => clock.setTimeout(resolve, 500));
                    return { ok: true, data: job };
                },
                onJobDone: (job, outcome, info) => {
                    calls.push(`${job} ${outcome.status} ${info.attempt} ${info.cost.tokens}`);
                    if (job === 'd') {
                        throw new Error('hook');
                    }
                },
                log: (entry) => logs.push(entry),
            },
        );
        await clock.advance(1_000);
        controller.abort();
        const result = await clock.settle(promise);
        expect(result.ok && result.data.map((item) => item.status)).toEqual([
            'done',
            'released',
            'released',
            'released',
        ]);
        expect(calls).toEqual(['a done 1 60', 'b released 0 60', 'c released 0 60', 'd released 0 60']);
        const hookFailed = logs.filter((entry) => entry.code === 'HOOK_FAILED');
        expect(hookFailed.map((entry) => (entry.data as { job: unknown }).job)).toEqual(['d']);
    });

    it('holds slot until onJobDone settles when holdSlotUntilJobDone is true', async () => {
        const clock = createFakeClock();
        const starts: number[] = [];
        const promise = runAll<string, string>([{ job: 'a' }, { job: 'b' }, { job: 'c' }], {
            clock,
            concurrency: 1,
            holdSlotUntilJobDone: true,
            processJob: async (job) => {
                starts.push(clock.now());
                await new Promise<void>((resolve) => clock.setTimeout(resolve, 100));
                return { ok: true, data: job };
            },
            onJobDone: () => new Promise<void>((resolve) => clock.setTimeout(resolve, 50)),
        });
        const result = await clock.settle(promise);
        expect(starts).toEqual([0, 150, 300]);
        expect(result.ok && result.data.map((item) => item.status)).toEqual(['done', 'done', 'done']);
    });

    it('serializes onJobDone for invalid-cost items with holdSlotUntilJobDone', async () => {
        const clock = createFakeClock();
        const starts: number[] = [];
        const jobDone: [string, number][] = [];
        const promise = runAll<string, string>(
            [{ job: 'a', cost: { tokens: Number.NaN } }, { job: 'b', cost: { tokens: -1 } }, { job: 'c' }],
            {
                clock,
                concurrency: 1,
                holdSlotUntilJobDone: true,
                processJob: (job) => {
                    starts.push(clock.now());
                    return { ok: true, data: job };
                },
                onJobDone: (job) => {
                    jobDone.push([job, clock.now()]);
                    return new Promise<void>((resolve) => clock.setTimeout(resolve, 500));
                },
            },
        );
        const result = await clock.settle(promise);
        expect(jobDone).toEqual([
            ['a', 0],
            ['b', 500],
            ['c', 1_000],
        ]);
        expect(starts).toEqual([1_000]);
        expect(clock.now()).toBe(1_500);
        expect(result.ok && result.data.map((item) => (item.ok ? item.status : item.error.code))).toEqual([
            'INVALID_COST',
            'INVALID_COST',
            'done',
        ]);
    });

    it('passes willRetry to onAttempt', async () => {
        const seen: [string, number, boolean][] = [];
        const result = await runAll<string, string>([{ job: 'a' }], {
            processJob: (job, { attempt }) =>
                attempt === 1
                    ? { ok: false, error: { type: 'retry_immediate', message: 'x' } }
                    : { ok: true, data: job },
            onAttempt: (job, _result, info) => {
                seen.push([job, info.attempt, info.willRetry]);
            },
        });
        expect(result).toEqual({ ok: true, data: [{ ok: true, status: 'done', data: 'a' }] });
        expect(seen).toEqual([
            ['a', 1, true],
            ['a', 2, false],
        ]);
    });

    it('passes willRetry false to onJobDone including unfetched items', async () => {
        const clock = createFakeClock();
        const controller = new AbortController();
        const infos: [string, string, number, boolean][] = [];
        const promise = runAll<string, string>([{ job: 'a' }, { job: 'b' }, { job: 'c' }], {
            clock,
            concurrency: 1,
            signal: controller.signal,
            processJob: (_job, { signal }) =>
                new Promise((resolve) => {
                    signal.addEventListener('abort', () => {
                        resolve({ ok: false, error: { type: 'retry_immediate', message: 'aborted' } });
                    });
                }),
            onJobDone: (job, outcome, info) => {
                infos.push([job, outcome.status, info.attempt, info.willRetry]);
            },
        });
        await clock.advance(10);
        controller.abort();
        await clock.settle(promise);
        expect(infos).toEqual([
            ['a', 'released', 1, false],
            ['b', 'released', 0, false],
            ['c', 'released', 0, false],
        ]);
    });
});
