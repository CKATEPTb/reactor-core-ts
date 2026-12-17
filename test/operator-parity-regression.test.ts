import {afterEach, describe, expect, it, vi} from "vitest";
import {Flux, Mono, Schedulers, type Subscription} from "@/index.js";
import {NoSuchElementError} from "@/errors/classes.js";

afterEach(() => {
    vi.useRealTimers();
});

describe("Mono cached and shared subscriptions", () => {
    it("loads lazily, joins concurrent readers, and replays values including the originating context", async () => {
        let loads = 0;
        const cached = Mono.deferContextual(context => {
            loads++;
            return Mono.just(context.get<string>("key"));
        }).cache();
        expect(loads).toBe(0);
        const first = cached.contextWrite(context => context.put("key", "first"));
        const second = cached.contextWrite(context => context.put("key", "second"));
        expect(await Promise.all([first.block(), second.block()])).toEqual(["first", "first"]);
        expect(await second.block()).toBe("first");
        expect(loads).toBe(1);
    });

    it("replays empty completion and errors, and expires all three kinds of signal", async () => {
        vi.useFakeTimers();
        const error = new Error("load failed");
        let loads = 0;
        const cached = Mono.defer<number>(() => {
            switch (++loads) {
                case 1: return Mono.empty();
                case 2: return Mono.error(error);
                default: return Mono.just(loads);
            }
        }).cache({seconds: 1}, Schedulers.macro());
        expect(await cached.block()).toBeUndefined();
        await vi.advanceTimersByTimeAsync(999);
        expect(await cached.block()).toBeUndefined();
        await vi.advanceTimersByTimeAsync(1);
        await expect(cached.block()).rejects.toBe(error);
        await expect(cached.block()).rejects.toBe(error);
        await vi.advanceTimersByTimeAsync(1000);
        expect(await cached.block()).toBe(3);
        expect(await cached.block()).toBe(3);
        await vi.advanceTimersByTimeAsync(1000);
        expect(await cached.block()).toBe(4);
    });

    it("keeps a cache load alive after its first reader cancels, including with a zero TTL", async () => {
        const cancel = vi.fn();
        let complete!: (value: number) => void;
        let loads = 0;
        const cached = Mono.create<number>(sink => {
            loads++;
            complete = value => sink.success(value);
            sink.onCancel(cancel);
        }).cache(0);
        const first = cached.subscribe();
        first.dispose();
        const readers = [cached.block(), cached.block()];
        expect(cancel).not.toHaveBeenCalled();
        expect(loads).toBe(1);
        complete(8);
        expect(await Promise.all(readers)).toEqual([8, 8]);
        const next = cached.block();
        expect(loads).toBe(2);
        complete(9);
        expect(await next).toBe(9);
    });

    it("handles long browser delays and expires stale values even while timers are suspended", async () => {
        vi.useFakeTimers();
        let loads = 0;
        const ttl = 2_147_483_647 + 100;
        const cached = Mono.fromSupplier(() => ++loads).cache(ttl);
        expect(await cached.block()).toBe(1);
        await vi.advanceTimersByTimeAsync(ttl - 1);
        expect(await cached.block()).toBe(1);
        vi.setSystemTime(Date.now() + 2);
        expect(await cached.block()).toBe(2);
        expect(vi.getTimerCount()).toBe(1);
    });

    it.each(["share", "cacheInvalidateIf", "cacheInvalidateWhen"])(
        "%s only cancels an unfinished source on the last cancellation and reconnects cleanly",
        async operator => {
            let loads = 0;
            const cancel = vi.fn();
            const source = Mono.create<number>(sink => {
                sink.onCancel(cancel);
                if (++loads === 2) sink.success(2);
            });
            const shared = operator === "share" ? source.share() : operator === "cacheInvalidateIf"
                ? source.cacheInvalidateIf(() => false) : source.cacheInvalidateWhen(() => Mono.never());
            const first = shared.subscribe();
            const second = shared.subscribe();
            first.dispose();
            expect(loads).toBe(1);
            expect(cancel).not.toHaveBeenCalled();
            second.dispose();
            expect(cancel).toHaveBeenCalledTimes(1);
            expect(await shared.block()).toBe(2);
            expect(await shared.block()).toBe(2);
            expect(loads).toBe(2);
        }
    );

    it("checks a cached value only on late subscriptions and reloads after invalidation", async () => {
        let loads = 0;
        const predicate = vi.fn((value: number) => value === 1);
        const cached = Mono.fromSupplier(() => ++loads).cacheInvalidateIf(predicate);
        expect(await cached.block()).toBe(1);
        expect(predicate).not.toHaveBeenCalled();
        expect(await cached.block()).toBe(2);
        expect(await cached.block()).toBe(2);
        expect(predicate.mock.calls).toEqual([[1], [2]]);
        predicate.mockImplementationOnce(() => { throw new Error("invalid"); });
        await expect(cached.block()).rejects.toThrow("invalid");
        expect(await cached.block()).toBe(3);
    });

    it("creates one trigger per value and releases the previous value once when triggered", async () => {
        let loads = 0;
        let invalidate!: () => void;
        const trigger = vi.fn(() => Mono.create<void>(sink => { invalidate = () => sink.complete(); }));
        const cleanup = vi.fn();
        const cached = Mono.fromSupplier(() => ++loads).cacheInvalidateWhen(trigger, cleanup);
        expect(await cached.block()).toBe(1);
        expect(await cached.block()).toBe(1);
        expect(trigger).toHaveBeenCalledTimes(1);
        invalidate();
        await new Promise(resolve => setTimeout(resolve, 0));
        expect(cleanup.mock.calls).toEqual([[1]]);
        expect(await cached.block()).toBe(2);
        expect(trigger).toHaveBeenCalledTimes(2);
    });

    it("invalidating caches never store an empty source or error", async () => {
        let loads = 0;
        const cached = Mono.defer<number>(() => {
            if (++loads === 1) return Mono.empty();
            if (loads === 2) return Mono.error(new Error("load failed"));
            return Mono.just(3);
        }).cacheInvalidateIf(() => false);
        await expect(cached.block()).rejects.toBeInstanceOf(NoSuchElementError);
        await expect(cached.block()).rejects.toThrow("load failed");
        expect(await cached.block()).toBe(3);
    });
});

describe("Mono terminal callbacks", () => {
    it("signals success and termination before the downstream value, once each", async () => {
        const order: string[] = [];
        await Mono.just(5)
            .doOnSuccess(value => order.push("success " + value))
            .doOnTerminate(() => order.push("terminate"))
            .doOnNext(value => order.push("next " + value))
            .block();
        expect(order).toEqual(["success 5", "terminate", "next 5"]);
    });

    it("distinguishes empty completion, errors and cancellation", async () => {
        const success = vi.fn();
        const terminate = vi.fn();
        const observe = (source: Mono<number>) => source.doOnSuccess(success).doOnTerminate(terminate);
        expect(await observe(Mono.empty()).block()).toBeUndefined();
        await expect(observe(Mono.error(new Error("failed"))).block()).rejects.toThrow("failed");
        observe(Mono.never()).subscribe().dispose();
        await new Promise(resolve => setTimeout(resolve, 0));
        expect(success.mock.calls).toEqual([[undefined]]);
        expect(terminate).toHaveBeenCalledTimes(2);
    });

    it("propagates callback failures before releasing a value", async () => {
        const failure = vi.fn(() => { throw new Error("callback"); });
        await expect(Mono.just(1).doOnTerminate(failure).block()).rejects.toThrow("callback");
        expect(failure).toHaveBeenCalledTimes(1);
    });

    it("single requires a value even for a Mono source", async () => {
        await expect(Mono.empty().single().block()).rejects.toBeInstanceOf(NoSuchElementError);
        expect(await Mono.just(1).single().block()).toBe(1);
    });
});

describe("Flux trailing windows", () => {
    it("consumes the source and forwards errors for takeLast(0)", async () => {
        const received = vi.fn();
        expect(await Flux.just(1, 2).doOnNext(received).takeLast(0).toArray()).toEqual([]);
        expect(received.mock.calls).toEqual([[1], [2]]);
        await expect(Flux.error(new Error("failed")).takeLast(0).toArray()).rejects.toThrow("failed");
    });

    it("preserves order on every wrap and allocates only for values actually received", async () => {
        const values = Array.from({length: 2055}, (_, i) => i);
        expect(await Flux.fromIterable(values).skipLast(3).toArray()).toEqual(values.slice(0, -3));
        expect(await Flux.just(1).skipLast(Number.MAX_SAFE_INTEGER).toArray()).toEqual([]);
    });
});

describe("scheduled subscriptions", () => {
    it("attaches to a Publisher inside the scheduled task before any demand", async () => {
        const request = vi.fn();
        const cancel = vi.fn();
        let downstream!: Subscription;
        const subscribe = vi.fn((subscriber: {onSubscribe(subscription: Subscription): void}) => {
            subscriber.onSubscribe({request, cancel});
        });
        Flux.from<number>({subscribe}).subscribeOn(Schedulers.micro()).subscribe({
            onSubscribe: sub => { downstream = sub; },
            onNext: () => undefined,
            onComplete: () => undefined,
            onError: error => { throw error; }
        });
        expect(subscribe).not.toHaveBeenCalled();
        await Promise.resolve();
        expect(subscribe).toHaveBeenCalledTimes(1);
        expect(request).not.toHaveBeenCalled();
        downstream.cancel();
        expect(cancel).toHaveBeenCalledTimes(1);
    });

    it("assembles on the scheduler without draining a pull source past outstanding demand", async () => {
        let pulls = 0;
        let subscription!: Subscription;
        const received: number[] = [];
        const assemble = vi.fn(() => Flux.fromIterable((function* () {
            while (pulls < 10_000) yield ++pulls;
        })()));
        Flux.defer(assemble).subscribeOn(Schedulers.micro()).subscribe({
            onSubscribe: sub => { subscription = sub; },
            onNext: value => received.push(value),
            onComplete: () => undefined,
            onError: error => { throw error; }
        });
        expect(assemble).not.toHaveBeenCalled();
        await new Promise(resolve => setTimeout(resolve, 0));
        expect(assemble).toHaveBeenCalledTimes(1);
        expect(pulls).toBe(0);
        subscription.request(1);
        await new Promise(resolve => setTimeout(resolve, 0));
        expect(received).toEqual([1]);
        expect(pulls).toBeLessThanOrEqual(2); // one lookahead for completion
        subscription.cancel();
    });

    it("prevents scheduled assembly on cancellation and propagates assembly failures", async () => {
        const assemble = vi.fn(() => Flux.just(1));
        Flux.defer(assemble).subscribeOn(Schedulers.micro()).subscribe().dispose();
        await Promise.resolve();
        expect(assemble).not.toHaveBeenCalled();
        const failure = Flux.defer(() => { throw new Error("assembly"); });
        await expect(failure.subscribeOn(Schedulers.micro()).toArray()).rejects.toThrow("assembly");
    });
});
