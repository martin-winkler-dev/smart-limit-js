// Copyright 2026 Martin Winkler
// SPDX-License-Identifier: Apache-2.0

import { describe, expect, it } from 'bun:test';
import {
    checkBuckets,
    createBucket,
    createConcurrencyBucket,
    createRPD,
    createRPM,
    createSlidingWindow,
    createTPD,
    createTPM,
    tryReserveBuckets,
    WAIT_FOR_CHANGE,
} from '../../src/bucket.js';
import { createLimiter } from '../../src/limiter.js';
import type { Bucket, Cost } from '../../src/types.js';

describe('createSlidingWindow', () => {
    it('allows up to max, then waits until the oldest entry leaves the window', () => {
        const rpm = createSlidingWindow({ requests: 2, perMs: 60_000 });
        expect(rpm.getWaitMs({ requests: 1 }, 0)).toBe(0);
        book(rpm, { requests: 1 }, 0);
        book(rpm, { requests: 1 }, 10_000);
        expect(rpm.getWaitMs({ requests: 1 }, 20_000)).toBe(40_000);
        expect(rpm.getWaitMs({ requests: 1 }, 60_000)).toBe(0);
    });

    it('waits until enough capacity expires', () => {
        const tpm = createSlidingWindow({ tokens: 100, perMs: 60_000 });
        book(tpm, { tokens: 30 }, 0);
        book(tpm, { tokens: 30 }, 10_000);
        book(tpm, { tokens: 30 }, 20_000);
        expect(tpm.getWaitMs({ tokens: 50 }, 30_000)).toBe(40_000);
    });

    it('ignores costs without its unit and zero amounts', () => {
        const tpm = createSlidingWindow({ tokens: 10, perMs: 60_000 });
        tpm.reserve({ tokens: 10 }, 0);
        expect(tpm.getWaitMs({ requests: 1 }, 0)).toBe(0);
        expect(tpm.getWaitMs({ tokens: 0 }, 0)).toBe(0);
    });

    it('ignores float residue of expired fractional amounts', () => {
        const usd = createSlidingWindow({ usd: 1, perMs: 1_000 });
        for (const amount of [0.2, 0.2, 0.7]) {
            usd.settle(usd.reserve({ usd: amount }, 0), { usd: amount }, 0);
        }
        // Zero USD cost booked after fractional amounts expire.
        usd.reserve({ requests: 1 }, 5_000);
        expect(usd.getWaitMs({ usd: 1 }, 5_000)).toBe(0);
        for (const at of [6_000, 6_100]) {
            usd.settle(usd.reserve({ usd: 0.5 }, at), { usd: 0.5 }, at);
        }
        // Window at capacity: zero cost fits; additional cost waits for oldest 0.5 entry to expire.
        expect(usd.getWaitMs({ requests: 1 }, 6_100)).toBe(0);
        expect(usd.getWaitMs({ usd: 0.1 }, 6_100)).toBe(900);
    });

    it('returns Infinity when cost can never fit', () => {
        expect(createTPM(100).getWaitMs({ tokens: 101 }, 0)).toBe(Number.POSITIVE_INFINITY);
    });

    it('records settled token usage at settle time (less, equal, or more than reserved)', () => {
        for (const used of [20, 100, 150]) {
            const tpm = createSlidingWindow({ tokens: 200, perMs: 60_000 });
            const reservation = tpm.reserve({ tokens: 100 }, 0);
            tpm.settle(reservation, { tokens: used }, 30_000);
            // Settle time determines retention window beyond original booking expiry.
            expect(tpm.getWaitMs({ tokens: 200 - used }, 60_000)).toBe(0);
            expect(tpm.getWaitMs({ tokens: 201 - used }, 60_000)).toBe(30_000);
            expect(tpm.getWaitMs({ tokens: 200 }, 90_000)).toBe(0);
        }
    });

    it('keeps entries sorted when a middle reservation settles later', () => {
        const tpm = createSlidingWindow({ tokens: 100, perMs: 60_000 });
        book(tpm, { tokens: 10 }, 0);
        const middle = tpm.reserve({ tokens: 10 }, 10_000);
        book(tpm, { tokens: 10 }, 20_000);
        tpm.settle(middle, { tokens: 10 }, 30_000);
        // At t=60s, t=20s entry expires before moved t=30s entry.
        expect(tpm.getWaitMs({ tokens: 80 }, 60_000)).toBe(0);
        expect(tpm.getWaitMs({ tokens: 81 }, 60_000)).toBe(20_000);
        expect(tpm.getWaitMs({ tokens: 91 }, 60_000)).toBe(30_000);
        expect(tpm.getWaitMs({ tokens: 100 }, 90_000)).toBe(0);
    });

    it('releases tokens immediately when settled with 0', () => {
        const tpm = createSlidingWindow({ tokens: 100, perMs: 60_000 });
        const reservation = tpm.reserve({ tokens: 100 }, 0);
        tpm.settle(reservation, {}, 1_000);
        expect(tpm.getWaitMs({ tokens: 100 }, 1_000)).toBe(0);
    });

    it('tracks request settle time independently of other units', () => {
        const rpm = createSlidingWindow({ requests: 2, perMs: 60_000 });
        const first = rpm.reserve({ requests: 1, tokens: 500 }, 0);
        const second = rpm.reserve({ requests: 1, tokens: 500 }, 0);
        rpm.settle(first, { requests: 1, tokens: 900 }, 50_000);
        rpm.settle(second, { requests: 0, tokens: 900 }, 50_000);
        // Tokens ignored: single request counted from t=50s; other released.
        expect(rpm.getWaitMs({ requests: 1 }, 60_000)).toBe(0);
        expect(rpm.getWaitMs({ requests: 2 }, 60_000)).toBe(50_000);
        expect(rpm.getWaitMs({ requests: 2 }, 110_000)).toBe(0);
    });

    it('books full usage at settle time when attempt outlasts the window', () => {
        for (const used of [10, 40, 90]) {
            const tpm = createSlidingWindow({ tokens: 100, perMs: 60_000 });
            const reservation = tpm.reserve({ tokens: 40 }, 0);
            tpm.settle(reservation, { tokens: used }, 70_000);
            expect(tpm.getWaitMs({ tokens: 100 - used }, 70_000)).toBe(0);
            expect(tpm.getWaitMs({ tokens: 101 - used }, 70_000)).toBe(60_000);
        }
    });

    it('books late usage even without intermediate window activity', () => {
        const tpm = createSlidingWindow({ tokens: 100, perMs: 60_000 });
        const reservation = tpm.reserve({ tokens: 10 }, 0);
        tpm.settle(reservation, { tokens: 90 }, 70_000);
        expect(tpm.getWaitMs({ tokens: 11 }, 70_000)).toBe(60_000);
        expect(tpm.getWaitMs({ tokens: 10 }, 70_000)).toBe(0);
    });

    it('clamps out-of-order settle time to newest booking', () => {
        const tpm = createSlidingWindow({ tokens: 100, perMs: 60_000 });
        const late = tpm.reserve({ tokens: 10 }, 0);
        book(tpm, { tokens: 50 }, 80_000);
        tpm.settle(late, { tokens: 30 }, 70_000);
        expect(tpm.getWaitMs({ tokens: 21 }, 80_000)).toBe(60_000);
        expect(tpm.getWaitMs({ tokens: 20 }, 80_000)).toBe(0);
        expect(tpm.getWaitMs({ tokens: 100 }, 140_000)).toBe(0);
    });

    it('ignores duplicate settle calls for the same reservation', () => {
        const tpm = createSlidingWindow({ tokens: 100, perMs: 60_000 });
        const reservation = tpm.reserve({ tokens: 40 }, 0);
        const other = tpm.reserve({ tokens: 40 }, 0);
        tpm.settle(reservation, { tokens: 40 }, 0);
        tpm.settle(reservation, { tokens: 40 }, 0);
        // 40 settled + 40 in flight: duplicate book or release would shift either check.
        expect(tpm.getWaitMs({ tokens: 20 }, 0)).toBe(0);
        expect(tpm.getWaitMs({ tokens: 21 }, 0)).toBe(WAIT_FOR_CHANGE);
        tpm.settle(other, { tokens: 40 }, 0);
        expect(tpm.getWaitMs({ tokens: 21 }, 0)).toBe(60_000);
    });

    it('paces with a small window', () => {
        const pace = createSlidingWindow({ requests: 1, perMs: 3000 });
        book(pace, { requests: 1 }, 0);
        expect(pace.getWaitMs({ requests: 1 }, 1_000)).toBe(2_000);
        expect(pace.getWaitMs({ requests: 1 }, 3_000)).toBe(0);
    });

    it('counts used entries until they age out', () => {
        const rpm = createRPM(2, { used: [{ at: 30_000 }, { at: 0, amount: 1 }] });
        expect(rpm.getWaitMs({ requests: 1 }, 40_000)).toBe(20_000);
        expect(rpm.getWaitMs({ requests: 1 }, 60_000)).toBe(0);
    });

    it('anchors numeric used option to first call timestamp', () => {
        const tpd = createTPD(1_000, { used: 1_000 });
        expect(tpd.getWaitMs({ tokens: 1 }, 5_000)).toBe(86_400_000);
    });

    it('creates RPD and TPM shortcuts with matching unit and window', () => {
        const rpd = createRPD(1);
        book(rpd, { requests: 1 }, 0);
        expect(rpd.getWaitMs({ requests: 1 }, 0)).toBe(86_400_000);
        const tpm = createTPM(1);
        book(tpm, { tokens: 1 }, 0);
        expect(tpm.getWaitMs({ tokens: 1 }, 0)).toBe(60_000);
    });

    it.each([
        [{ perMs: 60_000 }],
        [{ perMs: 60_000, requests: 1, tokens: 1 }],
        [{ perMs: 0, requests: 1 }],
        [{ perMs: 60_000, requests: -1 }],
        [{ perMs: 60_000, requests: 1, used: -5 }],
        [{ perMs: 60_000, requests: 1, used: [{ at: 'x' }] }],
        [{ per: 60, requests: 1 }],
        [null],
    ])('returns configError instead of throwing for invalid options: %p', (options) => {
        const bucket = createSlidingWindow(options as never);
        expect(bucket.configError?.code).toBe('INVALID_CONFIG');
    });
});

describe('createSlidingWindow subscriber notifications', () => {
    it('calls every subscriber once per settle and stops after unsubscribe', () => {
        const tpm = createSlidingWindow({ tokens: 100, perMs: 60_000 });
        const calls: string[] = [];
        tpm.subscribe?.(() => calls.push('a'));
        const unsubscribe = tpm.subscribe?.(() => calls.push('b'));
        tpm.settle(tpm.reserve({ tokens: 100 }, 0), { tokens: 10 }, 1_000);
        expect(calls.toSorted()).toEqual(['a', 'b']);
        unsubscribe?.();
        calls.length = 0;
        tpm.settle(tpm.reserve({ tokens: 10 }, 1_000), { tokens: 10 }, 2_000);
        expect(calls).toEqual(['a']);
    });

    it('notifies remaining subscribers when one throws', () => {
        const tpm = createSlidingWindow({ tokens: 100, perMs: 60_000 });
        const calls: string[] = [];
        tpm.subscribe?.(() => {
            throw new Error('boom');
        });
        tpm.subscribe?.(() => calls.push('b'));
        expect(() => tpm.settle(tpm.reserve({ tokens: 1 }, 0), {}, 0)).not.toThrow();
        expect(calls).toEqual(['b']);
    });
});

describe('createSlidingWindow in-flight reservations', () => {
    it('returns WAIT_FOR_CHANGE while in-flight reservations cover shortfall', () => {
        const tpd = createTPD(1_000);
        const reservation = tpd.reserve({ tokens: 900 }, 0);
        expect(tpd.getWaitMs({ tokens: 500 }, 1_000)).toBe(WAIT_FOR_CHANGE);
        tpd.settle(reservation, { tokens: 100 }, 1_000);
        expect(tpd.getWaitMs({ tokens: 500 }, 1_000)).toBe(0);
    });

    it('returns timed wait once in-flight reservation settles in full', () => {
        const tpd = createTPD(1_000);
        tpd.settle(tpd.reserve({ tokens: 900 }, 0), { tokens: 900 }, 1_000);
        expect(tpd.getWaitMs({ tokens: 500 }, 1_000)).toBe(86_400_000);
    });

    it('waits only for settled entries needed beyond in-flight capacity', () => {
        const tpm = createTPM(100);
        book(tpm, { tokens: 30 }, 0);
        book(tpm, { tokens: 30 }, 10_000);
        tpm.reserve({ tokens: 30 }, 20_000);
        // Shortfall of 60 covered by 30 in-flight and 30 settled at t=0.
        expect(tpm.getWaitMs({ tokens: 70 }, 30_000)).toBe(30_000);
    });

    it('retains in-flight reservation past window duration until settled', () => {
        const tpm = createTPM(100);
        const reservation = tpm.reserve({ tokens: 60 }, 0);
        // Unsettled reservation never expires by time alone.
        for (const now of [59_999, 60_000, 600_000]) {
            expect(tpm.getWaitMs({ tokens: 40 }, now)).toBe(0);
            expect(tpm.getWaitMs({ tokens: 41 }, now)).toBe(WAIT_FOR_CHANGE);
        }
        tpm.settle(reservation, { tokens: 60 }, 600_000);
        expect(tpm.getWaitMs({ tokens: 41 }, 600_000)).toBe(60_000);
    });

    it('expires settled entries while an older reservation remains in flight', () => {
        const tpm = createTPM(100);
        tpm.reserve({ tokens: 30 }, 0);
        book(tpm, { tokens: 70 }, 10_000);
        expect(tpm.getWaitMs({ tokens: 70 }, 20_000)).toBe(50_000);
        expect(tpm.getWaitMs({ tokens: 70 }, 70_000)).toBe(0);
    });
});

describe('shared bucket notification order', () => {
    const factories: [string, () => Bucket][] = [
        ['createSlidingWindow', () => createSlidingWindow({ tokens: 100, perMs: 60_000 })],
        ['createConcurrencyBucket', () => createConcurrencyBucket(10)],
    ];

    /** Settles reservation and returns notified subscriber order. */
    function settleAndRecord(bucket: Bucket, calls: string[], reservation: unknown): string[] {
        calls.length = 0;
        bucket.settle(reservation, {}, 0);
        return [...calls];
    }

    it.each(factories)('%s: rotates first subscriber after each reservation', (_name, create) => {
        const bucket = create();
        const calls: string[] = [];
        for (const name of ['a', 'b', 'c']) {
            bucket.subscribe?.(() => calls.push(name));
        }
        const orders = [1, 2, 3, 4].map(() => settleAndRecord(bucket, calls, bucket.reserve({ tokens: 10 }, 0)));
        expect(orders).toEqual([
            ['b', 'c', 'a'],
            ['c', 'a', 'b'],
            ['a', 'b', 'c'],
            ['b', 'c', 'a'],
        ]);
    });

    it.each(factories)('%s: keeps subscriber turn until a new reservation occurs', (_name, create) => {
        const bucket = create();
        const calls: string[] = [];
        for (const name of ['a', 'b']) {
            bucket.subscribe?.(() => calls.push(name));
        }
        const reservations = [1, 2, 3].map(() => bucket.reserve({ tokens: 10 }, 0));
        // Settles without a new reservation must not rotate turns.
        const orders = reservations.map((reservation) => settleAndRecord(bucket, calls, reservation));
        expect(orders).toEqual([
            ['b', 'a'],
            ['b', 'a'],
            ['b', 'a'],
        ]);
        expect(settleAndRecord(bucket, calls, bucket.reserve({ tokens: 10 }, 0))).toEqual(['a', 'b']);
    });

    it.each(factories)('%s: unsubscribing mid-notification does not skip remaining subscribers', (_name, create) => {
        const bucket = create();
        const calls: string[] = [];
        const unsubscribeA = bucket.subscribe?.(() => {
            calls.push('a');
            unsubscribeA?.();
        });
        bucket.subscribe?.(() => calls.push('b'));
        bucket.subscribe?.(() => calls.push('c'));
        expect(settleAndRecord(bucket, calls, bucket.reserve({ tokens: 10 }, 0)).toSorted()).toEqual(['a', 'b', 'c']);
        expect(settleAndRecord(bucket, calls, bucket.reserve({ tokens: 10 }, 0)).toSorted()).toEqual(['b', 'c']);
    });
});

describe('createBucket', () => {
    it('uses no-op defaults for omitted hooks', () => {
        const bucket = createBucket();
        expect(bucket.getWaitMs({ requests: 1 }, 0)).toBe(0);
        expect(bucket.reserve({ requests: 1 }, 0)).toBeUndefined();
        expect(() => bucket.settle(undefined, {}, 0)).not.toThrow();
    });

    it.each([
        ['null', null, 'bucket hooks must be an object'],
        ['a number', 5, 'bucket hooks must be an object'],
        ['a function', () => 0, 'bucket hooks must be an object'],
        ['non-function getWaitMs', { getWaitMs: 1_000 }, 'getWaitMs must be a function'],
        ['non-function subscribe', { getWaitMs: () => 0, subscribe: true }, 'subscribe must be a function'],
    ])('returns configError instead of throwing for %s', (_name, hooks, cause) => {
        const bucket = createBucket(hooks as never);
        expect(bucket.configError).toMatchObject({ code: 'INVALID_CONFIG', cause });
        // Remains a callable bucket despite configError.
        expect(bucket.getWaitMs({ requests: 1 }, 0)).toBe(0);
        expect(() => bucket.settle(bucket.reserve({ requests: 1 }, 0), {}, 0)).not.toThrow();
    });

    it.each([
        ['createBucket', createBucket as (options: never) => Bucket],
        ['createSlidingWindow', createSlidingWindow as (options: never) => Bucket],
    ])('%s returns configError instead of throwing when options throw on read', (_name, create) => {
        const withGetter = {
            get getWaitMs(): never {
                throw new Error('getter broke');
            },
            get perMs(): never {
                throw new Error('getter broke');
            },
        };
        const revoked = Proxy.revocable({}, {});
        revoked.revoke();
        for (const argument of [withGetter, revoked.proxy]) {
            let bucket: Bucket | undefined;
            expect(() => {
                bucket = create(argument as never);
            }).not.toThrow();
            expect(bucket?.configError).toMatchObject({ code: 'INVALID_CONFIG', cause: expect.any(Error) });
        }
    });

    it('propagates INVALID_CONFIG through limiter.start() for invalid bucket', async () => {
        const limiter = createLimiter<number, number>({
            buckets: [createBucket(null as never)],
            fetchJob: () => null,
            processJob: (job) => ({ ok: true, data: job }),
        });
        expect(await limiter.start()).toMatchObject({
            ok: false,
            error: { code: 'INVALID_CONFIG' },
        });
    });

    it('passes reservation token from reserve to settle', () => {
        const settled: unknown[] = [];
        const bucket = createBucket({
            reserve: (cost) => ({ booked: cost.requests }),
            settle: (reservation, actual) => settled.push([reservation, actual]),
        });
        bucket.settle(bucket.reserve({ requests: 1 }, 0), { requests: 0 }, 0);
        expect(settled).toEqual([[{ booked: 1 }, { requests: 0 }]]);
    });
});

describe('createConcurrencyBucket', () => {
    it('allows up to limit in flight, then returns WAIT_FOR_CHANGE', () => {
        const bucket = createConcurrencyBucket(2);
        const first = bucket.reserve({ requests: 1 }, 0);
        bucket.reserve({ requests: 1 }, 0);
        expect(bucket.getWaitMs({ requests: 1 }, 0)).toBe(WAIT_FOR_CHANGE);
        bucket.settle(first, {}, 10);
        expect(bucket.getWaitMs({ requests: 1 }, 10)).toBe(0);
    });

    it('frees a slot only once per reservation', () => {
        const bucket = createConcurrencyBucket(1);
        const reservation = bucket.reserve({}, 0);
        bucket.settle(reservation, {}, 0);
        bucket.settle(reservation, {}, 0);
        bucket.reserve({}, 0);
        expect(bucket.getWaitMs({}, 0)).toBe(WAIT_FOR_CHANGE);
    });

    it('notifies subscribers on settle with rotating start order', () => {
        const bucket = createConcurrencyBucket(1);
        const calls: string[] = [];
        bucket.subscribe?.(() => calls.push('a'));
        const unsubscribe = bucket.subscribe?.(() => calls.push('b'));
        bucket.settle(bucket.reserve({}, 0), {}, 0);
        bucket.settle(bucket.reserve({}, 0), {}, 0);
        expect(calls).toEqual(['b', 'a', 'a', 'b']);
        unsubscribe?.();
        calls.length = 0;
        bucket.settle(bucket.reserve({}, 0), {}, 0);
        expect(calls).toEqual(['a']);
    });

    it('returns configError for invalid limit', () => {
        for (const limit of [0, 1.5, -1, Number.NaN]) {
            expect(createConcurrencyBucket(limit).configError?.code).toBe('INVALID_CONFIG');
        }
    });

    it('forwards subscribe hook through createBucket', () => {
        const listeners: (() => void)[] = [];
        const bucket = createBucket({
            subscribe: (onChange) => {
                listeners.push(onChange);
                return () => {};
            },
        });
        bucket.subscribe?.(() => {});
        expect(listeners).toHaveLength(1);
        expect(createBucket().subscribe).toBeUndefined();
    });
});

describe('checkBuckets', () => {
    it('reports WAIT_FOR_CHANGE alongside longest timed wait without masking either', () => {
        const full = createConcurrencyBucket(1);
        full.reserve({}, 0);
        expect(checkBuckets([createBucketWaitingFor(500), full], { requests: 1 }, 0)).toEqual({
            ok: true,
            data: { waitMs: 500, waitForChange: true, recheckMs: Number.POSITIVE_INFINITY },
        });
        expect(checkBuckets([full], { requests: 1 }, 0)).toEqual({
            ok: true,
            data: { waitMs: 0, waitForChange: true, recheckMs: Number.POSITIVE_INFINITY },
        });
    });

    describe('recheckMs while sliding window waits for change', () => {
        /** 100 tokens/s window: 60 in flight at t=0, 20 settled at t=100 and t=300. */
        function createBusyWindow(): Bucket {
            const window = createSlidingWindow({ tokens: 100, perMs: 1_000 });
            window.reserve({ tokens: 60 }, 0);
            book(window, { tokens: 20 }, 100);
            book(window, { tokens: 20 }, 300);
            return window;
        }

        it.each([
            ['first settled booking makes room', 20, 400, 700],
            ['both settled bookings must leave', 40, 400, 900],
            ['settled entries cannot cover cost alongside in-flight reservation', 41, 400, Number.POSITIVE_INFINITY],
        ])('%s', (_name, tokens, now, recheckMs) => {
            const window = createBusyWindow();
            expect(checkBuckets([window], { tokens }, now)).toEqual({
                ok: true,
                data: { waitMs: 0, waitForChange: true, recheckMs },
            });
            if (Number.isFinite(recheckMs)) {
                // Exact boundary: 1 ms earlier still waits; at recheckMs cost fits.
                expect(window.getWaitMs({ tokens }, now + recheckMs - 1)).toBe(WAIT_FOR_CHANGE);
                expect(window.getWaitMs({ tokens }, now + recheckMs)).toBe(0);
            }
        });

        it('combines recheckMs across buckets (max timed wait, Infinity if another waits for change)', () => {
            const full = createConcurrencyBucket(1);
            full.reserve({}, 0);
            function check(buckets: Bucket[]) {
                return checkBuckets(buckets, { tokens: 20 }, 400);
            }
            expect(check([createBusyWindow(), createBucketWaitingFor(5_000)])).toEqual({
                ok: true,
                data: { waitMs: 5_000, waitForChange: true, recheckMs: 5_000 },
            });
            expect(check([createBucketWaitingFor(50), createBusyWindow()])).toEqual({
                ok: true,
                data: { waitMs: 50, waitForChange: true, recheckMs: 700 },
            });
            expect(check([createBusyWindow(), full])).toEqual({
                ok: true,
                data: { waitMs: 0, waitForChange: true, recheckMs: Number.POSITIVE_INFINITY },
            });
        });
    });

    it('reports COST_EXCEEDS_LIMIT even after WAIT_FOR_CHANGE', () => {
        const full = createConcurrencyBucket(1);
        full.reserve({}, 0);
        const result = checkBuckets([full, createTPM(10)], { tokens: 11 }, 0);
        expect(result.ok ? undefined : result.error.code).toBe('COST_EXCEEDS_LIMIT');
    });

    it('reports BUCKET_FAILED for WAIT_FOR_CHANGE from a bucket without subscribe', () => {
        const result = checkBuckets([createBucketWaitingFor(WAIT_FOR_CHANGE)], { requests: 1 }, 0);
        expect(result.ok ? undefined : result.error.code).toBe('BUCKET_FAILED');
    });

    it('returns longest wait across all buckets', () => {
        expect(
            checkBuckets(
                [createBucketWaitingFor(5), createBucketWaitingFor(20), createBucketWaitingFor(0)],
                { requests: 1 },
                0,
            ),
        ).toEqual({
            ok: true,
            data: { waitMs: 20, waitForChange: false, recheckMs: 20 },
        });
    });

    it('returns 0 without buckets', () => {
        expect(checkBuckets([], { requests: 1 }, 0)).toEqual({
            ok: true,
            data: { waitMs: 0, waitForChange: false, recheckMs: 0 },
        });
    });

    it('reports COST_EXCEEDS_LIMIT when cost exceeds bucket limit', () => {
        const result = checkBuckets([createBucketWaitingFor(5), createTPM(10)], { tokens: 11 }, 0);
        expect(result.ok ? undefined : result.error.code).toBe('COST_EXCEEDS_LIMIT');
    });

    it.each([
        [
            'throws',
            createBucket({
                getWaitMs: () => {
                    throw new Error('boom');
                },
            }),
        ],
        ['returns NaN', createBucketWaitingFor(Number.NaN)],
        ['returns a non-number', createBucketWaitingFor('soon')],
        ['returns negative number other than WAIT_FOR_CHANGE (-2)', createBucketWaitingFor(-2)],
        ['returns -0.5', createBucketWaitingFor(-0.5)],
        ['returns -Infinity', createBucketWaitingFor(Number.NEGATIVE_INFINITY)],
    ])('reports BUCKET_FAILED when a bucket %s', (_, bucket) => {
        const result = checkBuckets([bucket], { requests: 1 }, 0);
        expect(result.ok ? undefined : result.error.code).toBe('BUCKET_FAILED');
    });
});

describe('tryReserveBuckets', () => {
    it('reserves across all buckets when all report 0 wait', () => {
        const concurrency = createConcurrencyBucket(1);
        const rpm = createRPM(1);
        const result = tryReserveBuckets([concurrency, rpm], { requests: 1 }, 0);
        expect(result.ok).toBe(true);
        if (result.ok) {
            expect(result.data.reserved).toBe(true);
            if (result.data.reserved) {
                expect(result.data.reservations).toHaveLength(2);
            }
        }
        expect(concurrency.getWaitMs({ requests: 1 }, 0)).toBe(WAIT_FOR_CHANGE);
        // Held in-flight until settled.
        expect(rpm.getWaitMs({ requests: 1 }, 0)).toBe(WAIT_FOR_CHANGE);
    });

    it('skips reservation when any bucket reports wait > 0 or WAIT_FOR_CHANGE', () => {
        const concurrency = createConcurrencyBucket(1);
        const rpm = createRPM(1);
        book(rpm, { requests: 1 }, 0);

        const result = tryReserveBuckets([concurrency, rpm], { requests: 1 }, 10_000);
        expect(result).toEqual({
            ok: true,
            data: { reserved: false, waitMs: 50_000, waitForChange: false, recheckMs: 50_000 },
        });
        expect(concurrency.getWaitMs({ requests: 1 }, 10_000)).toBe(0);
        concurrency.reserve({}, 10_000);
        expect(tryReserveBuckets([concurrency], { requests: 1 }, 10_000)).toEqual({
            ok: true,
            data: { reserved: false, waitMs: 0, waitForChange: true, recheckMs: Number.POSITIVE_INFINITY },
        });
    });

    it('rolls back prior reservations when a later bucket throws in reserve', () => {
        const concurrency = createConcurrencyBucket(1);
        const tpm = createTPM(100);
        const throwingReserve = createBucket({
            reserve: () => {
                throw new Error('reserve exploded');
            },
        });

        const result = tryReserveBuckets([concurrency, tpm, throwingReserve], { requests: 1, tokens: 80 }, 500);
        expect(result.ok).toBe(false);
        if (!result.ok) {
            expect(result.error.code).toBe('BUCKET_FAILED');
        }
        expect(concurrency.getWaitMs({ requests: 1 }, 500)).toBe(0);
        expect(tpm.getWaitMs({ tokens: 100 }, 500)).toBe(0);
    });

    it('propagates checkBuckets errors without reserving', () => {
        const concurrency = createConcurrencyBucket(1);
        const tpm = createTPM(50);
        const result = tryReserveBuckets([concurrency, tpm], { requests: 1, tokens: 100 }, 0);
        expect(result.ok ? undefined : result.error.code).toBe('COST_EXCEEDS_LIMIT');
        expect(concurrency.getWaitMs({ requests: 1 }, 0)).toBe(0);
    });
});

/** Reserves and settles cost immediately at timestamp. */
function book(bucket: Bucket, cost: Cost, at: number): void {
    bucket.settle(bucket.reserve(cost, at), cost, at);
}

/** Creates bucket returning fixed wait value. */
function createBucketWaitingFor(answer: unknown): Bucket {
    return createBucket({ getWaitMs: () => answer as number });
}

describe('createSlidingWindow timestamp ordering and pruning', () => {
    it('clamps future used timestamp to first call time', () => {
        const bucket = createSlidingWindow({ requests: 2, perMs: 60_000, used: [{ at: 1_000_000 }] });
        expect(bucket.getWaitMs({ requests: 2 }, 0)).toBe(60_000);
        expect(bucket.getWaitMs({ requests: 2 }, 60_000)).toBe(0);
    });

    it('clamps regressed clock timestamps to newest booking', () => {
        const bucket = createSlidingWindow({ requests: 2, perMs: 60_000 });
        book(bucket, { requests: 1 }, 20_000);
        // Regressed clock: t=5s clamped to t=20s.
        book(bucket, { requests: 1 }, 5_000);
        expect(bucket.getWaitMs({ requests: 2 }, 30_000)).toBe(50_000);
        expect(bucket.getWaitMs({ requests: 2 }, 80_000)).toBe(0);
    });

    it('keeps exact totals across thousands of bookings', () => {
        const bucket = createSlidingWindow({ requests: 2_000, perMs: 1000 });
        for (let at = 0; at < 3_000; at++) {
            book(bucket, { requests: 1 }, at);
        }
        // t=2000..2999 remain in 1s window.
        expect(bucket.getWaitMs({ requests: 1_000 }, 2_999)).toBe(0);
        expect(bucket.getWaitMs({ requests: 1_001 }, 2_999)).toBe(1);
        // Last booking (t=2999) expires at t=3999.
        expect(bucket.getWaitMs({ requests: 2_000 }, 3_998)).toBe(1);
        expect(bucket.getWaitMs({ requests: 2_000 }, 3_999)).toBe(0);
    });
});
