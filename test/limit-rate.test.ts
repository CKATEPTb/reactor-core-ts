import {describe, expect, it, vi} from "vitest";
import {Flux, type Subscriber, type Subscription} from "@/index.js";

describe("limitRate", () => {
    // Recorded with Reactor 3.8.6: Flux.range(1,20).hide().doOnRequest(...).limitRate(...).collectList().
    it.each([
        [undefined, [8, 6, 6, 6]],
        [0, [8, 8, 8]],
        [4, [8, 4, 4, 4, 4, 4]],
        [8, [8, 6, 6, 6]],
        [9, [8, 6, 6, 6]]
    ] as const)("matches Java request batches for high tide 8 and low tide %s", async (low, expected) => {
        const requests: number[] = [];
        const source = Flux.range(1, 20).hide().doOnRequest(n => requests.push(n));
        expect(await source.limitRate(8, low).toArray()).toEqual(Array.from({length: 20}, (_, i) => i + 1));
        expect(requests).toEqual(expected);
    });

    it("prefetches before demand and refills after delivery only", () => {
        const requests: number[] = [];
        const values: number[] = [];
        const cancel = vi.fn();
        let downstream!: Subscription;
        Flux.range(1, 20).hide().doOnRequest(n => requests.push(n)).doOnCancel(cancel).limitRate(4).subscribe({
            onSubscribe: subscription => { downstream = subscription; },
            onNext: value => values.push(value),
            onComplete: () => undefined,
            onError: error => { throw error; }
        });
        expect([requests, values]).toEqual([[4], []]);
        downstream.request(1);
        expect([requests, values]).toEqual([[4], [1]]);
        downstream.request(2);
        expect([requests, values]).toEqual([[4, 3], [1, 2, 3]]);
        downstream.cancel();
        downstream.request(50);
        expect(cancel).toHaveBeenCalledTimes(1);
        expect(values).toEqual([1, 2, 3]);
    });

    it("serializes requests without recursive synchronous refills", async () => {
        const requests: number[] = [];
        const source = Flux.range(1, 10000).doOnRequest(n => requests.push(n)).limitRate(1);
        expect(await source.count().block()).toBe(10000);
        expect(new Set(requests)).toEqual(new Set([1]));
    });

    it("bounds iterator pulls and stops refilling after cancellation", async () => {
        const requests: number[] = [];
        const cancel = vi.fn();
        const iterator = Flux.range(1, 100).doOnRequest(n => requests.push(n)).doOnCancel(cancel)
            .limitRate(3, 0)[Symbol.asyncIterator]();
        expect(requests).toEqual([3]);
        for (let i = 1; i <= 3; i++) expect((await iterator.next()).value).toBe(i);
        expect(requests).toEqual([3, 3]);
        await iterator.return?.();
        expect(cancel).toHaveBeenCalledTimes(1);
    });

    it("cancels invalid demand in onSubscribe before prefetch starts", () => {
        const request = vi.fn(), cancel = vi.fn(), error = vi.fn();
        Flux.from<number>({subscribe: subscriber => subscriber.onSubscribe({request, cancel})}).limitRate(4).subscribe({
            onSubscribe: subscription => subscription.request(0),
            onNext: () => undefined, onComplete: () => undefined, onError: error
        });
        expect(request).not.toHaveBeenCalled();
        expect(cancel).toHaveBeenCalledTimes(1);
        expect(error).toHaveBeenCalledTimes(1);
    });

    it("retains accepted values before an upstream error", () => {
        const seen: unknown[] = [];
        let subscription!: Subscription;
        let upstream!: Subscriber<number>;
        Flux.from<number>({subscribe(subscriber) {
            upstream = subscriber;
            subscriber.onSubscribe({request: () => undefined, cancel: () => undefined});
        }}).limitRate(2).subscribe({
            onSubscribe: sub => { subscription = sub; },
            onNext: value => seen.push(value),
            onComplete: () => seen.push("complete"),
            onError: error => seen.push(error)
        });
        upstream.onNext(1);
        upstream.onError("failure");
        expect(seen).toEqual([]);
        subscription.request(1);
        expect(seen).toEqual([1, "failure"]);
    });

    it("rejects a producer that exceeds its credits and cancels it once", () => {
        const cancel = vi.fn();
        const error = vi.fn();
        Flux.from<number>({subscribe(subscriber) {
            subscriber.onSubscribe({cancel, request: () => {
                for (let i = 0; i < 10; i++) subscriber.onNext(i);
            }});
        }}).limitRate(3).subscribe({
            onSubscribe: () => undefined, onNext: () => undefined, onComplete: () => undefined, onError: error
        });
        expect(error).toHaveBeenCalledTimes(1);
        expect(cancel).toHaveBeenCalledTimes(1);
    });

    it("rejects invalid limits before subscribing", () => {
        expect(() => Flux.empty().limitRate(0)).toThrow(RangeError);
        expect(() => Flux.empty().limitRate(1.5)).toThrow(RangeError);
        expect(() => Flux.empty().limitRate(4, NaN)).toThrow(RangeError);
    });
});
