import {afterEach, describe, expect, it, vi} from "vitest";
import {Context, Flux, Schedulers, type Subscriber, type Subscription} from "@/index.js";

function inspect<T>(source: Flux<T>, initial = 0) {
    const values: T[] = [];
    const error = vi.fn();
    const complete = vi.fn();
    let demand!: Subscription;
    source.subscribe({
        onSubscribe(subscription) {
            demand = subscription;
            if (initial) subscription.request(initial);
        },
        onNext: value => values.push(value),
        onError: error,
        onComplete: complete
    });
    return {demand, values, error, complete};
}

function manual<T>() {
    let sink!: Subscriber<T>;
    const request = vi.fn();
    const cancel = vi.fn();
    const source = Flux.from<T>({
        subscribe(subscriber) {
            sink = subscriber;
            sink.onSubscribe({request, cancel});
        }
    });
    return {source, request, cancel, get sink() {return sink;}};
}

describe("Backpressure boundaries", () => {
    afterEach(() => vi.useRealTimers());

    it("requests unboundedly once and drops only when downstream credit is exhausted", () => {
        const input = manual<number>();
        const discarded: number[] = [];
        const {values, demand, complete} = inspect(input.source.onBackpressureDrop(value => discarded.push(value)));
        input.sink.onNext(1);
        demand.request(1);
        input.sink.onNext(2);
        input.sink.onNext(3);
        demand.request(2);
        input.sink.onNext(4);
        input.sink.onComplete();
        expect(input.request).toHaveBeenCalledExactlyOnceWith(Infinity);
        expect(values).toEqual([2, 4]);
        expect(discarded).toEqual([1, 3]);
        expect(complete).toHaveBeenCalledOnce();
        expect(input.cancel).not.toHaveBeenCalled();
    });

    it("cancels immediately on overflow and ignores every later signal", () => {
        const input = manual<number>();
        const {values, demand, error, complete} = inspect(input.source.onBackpressureError(), 1);
        input.sink.onNext(1);
        input.sink.onNext(2);
        expect(error).toHaveBeenCalledExactlyOnceWith(expect.objectContaining({message: expect.stringMatching(/overflow/i)}));
        demand.request(5);
        input.sink.onNext(3);
        input.sink.onComplete();
        demand.cancel();
        expect(input.cancel).toHaveBeenCalledOnce();
        expect(values).toEqual([1]);
        expect(complete).not.toHaveBeenCalled();
    });

    it("releases a bounded buffer in order before signalling overflow", () => {
        const input = manual<number>();
        const overflow = vi.fn();
        const {values, demand, complete, error} = inspect(input.source.onBackpressureBuffer(2, overflow), 1);
        for (let i = 1; i < 10; i++) input.sink.onNext(i);
        expect(overflow).toHaveBeenCalledExactlyOnceWith(4);
        expect(input.cancel).toHaveBeenCalledOnce();
        expect(error).not.toHaveBeenCalled();
        demand.request(1);
        expect(error).not.toHaveBeenCalled();
        demand.request(1);
        expect(values).toEqual([1, 2, 3]);
        expect(error).toHaveBeenCalledExactlyOnceWith(expect.any(RangeError));
        expect(complete).not.toHaveBeenCalled();
    });

    it.each([
        ["DROP_OLDEST", [1, 4, 5], [2, 3]],
        ["DROP_LATEST", [1, 2, 3], [4, 5]]
    ] as const)("applies %s to the excess and reports the discarded elements", (policy, expected, rejected) => {
        const discarded: number[] = [];
        const source = Flux.range(1, 5).onBackpressureBuffer(2, value => discarded.push(value), policy);
        const {values, demand, complete} = inspect(source, 1);
        expect(discarded).toEqual(rejected);
        expect(complete).not.toHaveBeenCalled();
        demand.request(2);
        expect(values).toEqual(expected);
        expect(complete).toHaveBeenCalledOnce();
    });

    it("delivers only the latest buffered value before completion, but fails immediately on error", () => {
        const {values, complete, demand} = inspect(Flux.range(1, 10000).onBackpressureLatest(), 1);
        expect(values).toEqual([1]);
        expect(complete).not.toHaveBeenCalled();
        demand.request(1);
        expect(values).toEqual([1, 10000]);
        expect(complete).toHaveBeenCalledOnce();
        const input = manual<number>();
        const output = inspect(input.source.onBackpressureLatest());
        input.sink.onNext(1);
        const failure = new Error("failed");
        input.sink.onError(failure);
        expect(output.error).toHaveBeenCalledExactlyOnceWith(failure);
        output.demand.request(1);
        expect(output.values).toEqual([]);
    });

    it("supports reentrant one-at-a-time demand over a completed backlog", () => {
        let subscription!: Subscription;
        let count = 0;
        const complete = vi.fn();
        const error = vi.fn();
        Flux.range(1, 25_000).onBackpressureBuffer().subscribe({
            onSubscribe: s => { subscription = s; },
            onNext() {
                count++;
                subscription.request(1);
            },
            onError: error,
            onComplete: complete
        });
        expect(count).toBe(0);
        subscription.request(1);
        expect(count).toBe(25_000);
        expect(complete).toHaveBeenCalledOnce();
        expect(error).not.toHaveBeenCalled();
    });

    it("delays ordinary buffer errors and supports cancellation during a backlog", () => {
        const input = manual<number>();
        const output = inspect(input.source.onBackpressureBuffer());
        const failure = new Error();
        input.sink.onNext(1);
        input.sink.onError(failure);
        expect(output.error).not.toHaveBeenCalled();
        output.demand.request(1);
        expect(output.values).toEqual([1]);
        expect(output.error).toHaveBeenCalledExactlyOnceWith(failure);
        const cancelled = inspect(Flux.range(1, 20).onBackpressureBuffer());
        cancelled.demand.request(2);
        cancelled.demand.cancel();
        cancelled.demand.request(20);
        expect(cancelled.values).toEqual([1, 2]);
        expect(cancelled.complete).not.toHaveBeenCalled();
    });

    it("signals callback errors, invalid requests and invalid capacity", () => {
        const input = manual<number>();
        const failure = new Error("drop failed");
        const output = inspect(input.source.onBackpressureDrop(() => { throw failure; }));
        input.sink.onNext(1);
        expect(output.error).toHaveBeenCalledExactlyOnceWith(failure);
        expect(input.cancel).toHaveBeenCalledOnce();
        const invalid = inspect(Flux.range(1, 10).onBackpressureLatest());
        invalid.demand.request(0);
        invalid.demand.request(1);
        expect(invalid.values).toEqual([]);
        expect(invalid.error).toHaveBeenCalledExactlyOnceWith(expect.any(RangeError));
        expect(() => Flux.just(1).onBackpressureBuffer(0)).toThrow(RangeError);
        expect(() => Flux.just(1).onBackpressureBuffer(1.5)).toThrow(RangeError);
    });

    it("propagates context through direct subscriptions and async iteration", async () => {
        const context = Context.of("key", "context");
        const source = Flux.deferContextual(view => Flux.just(view.get<string>("key"))).onBackpressureDrop();
        await expect(source.contextWrite(context).toArray()).resolves.toEqual(["context"]);
        const values = [];
        for await (const value of source.iterate(new AbortController().signal, context)) values.push(value);
        expect(values).toEqual(["context"]);
    });

    it("uses the first explicit iterator pull as initial demand and cancels pending pulls", async () => {
        const values = [];
        for await (const value of Flux.range(1, 5).onBackpressureLatest()) values.push(value);
        expect(values).toEqual([1, 5]);
        const input = manual<number>();
        const iterator = input.source.onBackpressureDrop()[Symbol.asyncIterator]();
        const pending = iterator.next();
        await iterator.return!();
        await expect(pending).resolves.toMatchObject({done: true});
        expect(input.cancel).toHaveBeenCalledOnce();
    });

    it("handles all four policies without discarding when toArray requests unbounded demand", async () => {
        const source = Flux.range(1, 5);
        for (const flux of [source.onBackpressureBuffer(1), source.onBackpressureDrop(), source.onBackpressureLatest(), source.onBackpressureError()]) {
            await expect(flux.toArray()).resolves.toEqual([1, 2, 3, 4, 5]);
        }
    });

    it("preserves finite batched demand through defaultIfEmpty and map", async () => {
        const source = Flux.just(1, 2, 3, 4, 5).onBackpressureError().map(value => value).defaultIfEmpty(0);
        await expect(source.take(4).toArray()).resolves.toEqual([1, 2, 3, 4]);
        const input = manual<number>();
        const output = inspect(input.source.defaultIfEmpty(9), 4);
        expect(input.request).toHaveBeenCalledExactlyOnceWith(4);
        input.sink.onNext(1);
        input.sink.onComplete();
        expect(output.values).toEqual([1]);
        expect(output.complete).toHaveBeenCalledOnce();
    });

    it("waits for demand before emitting a fallback and respects late cancellation", () => {
        const source = Flux.empty<number>().defaultIfEmpty(42);
        const output = inspect(source);
        expect(output.values).toEqual([]);
        expect(output.complete).not.toHaveBeenCalled();
        output.demand.request(1);
        output.demand.request(1);
        expect(output.values).toEqual([42]);
        expect(output.complete).toHaveBeenCalledOnce();
        const cancelled = inspect(source);
        cancelled.demand.cancel();
        cancelled.demand.request(1);
        expect(cancelled.values).toEqual([]);
        expect(cancelled.complete).not.toHaveBeenCalled();
        const invalid = inspect(source);
        invalid.demand.request(0);
        expect(invalid.error).toHaveBeenCalledExactlyOnceWith(expect.any(RangeError));
        expect(invalid.values).toEqual([]);
    });

    it("uses a single timer to expire buffered items and evicts leftovers on cancellation", () => {
        vi.useFakeTimers();
        const input = manual<number>();
        const evicted: number[] = [];
        const output = inspect(input.source.onBackpressureBuffer({milliseconds: 100}, 2, value => evicted.push(value), Schedulers.newSingle()));
        input.sink.onNext(1);
        vi.advanceTimersByTime(10);
        input.sink.onNext(2);
        vi.advanceTimersByTime(10);
        input.sink.onNext(3);
        expect(evicted).toEqual([1]);
        expect(vi.getTimerCount()).toBe(1);
        vi.advanceTimersByTime(90);
        expect(evicted).toEqual([1, 2]);
        output.demand.cancel();
        expect(evicted).toEqual([1, 2, 3]);
        expect(input.cancel).toHaveBeenCalledOnce();
        expect(vi.getTimerCount()).toBe(0);
    });

    it("finishes a time-bound buffer when its final item expires", () => {
        vi.useFakeTimers();
        const evicted = vi.fn();
        const {demand, values, complete} = inspect(Flux.range(1, 3).onBackpressureBuffer(100, 4, evicted));
        expect(complete).not.toHaveBeenCalled();
        demand.request(2);
        expect(values).toEqual([1, 2]);
        vi.advanceTimersByTime(100);
        expect(evicted).toHaveBeenCalledExactlyOnceWith(3);
        expect(complete).toHaveBeenCalledOnce();
        expect(vi.getTimerCount()).toBe(0);
    });

    it("releases the buffer when its scheduler rejects the expiry timer", () => {
        const scheduler = Schedulers.newSingle();
        scheduler.dispose();
        const evicted = vi.fn();
        const input = manual<number>();
        const output = inspect(input.source.onBackpressureBuffer(10, 2, evicted, scheduler));
        input.sink.onNext(1);
        expect(input.cancel).toHaveBeenCalledOnce();
        expect(evicted).toHaveBeenCalledExactlyOnceWith(1);
        expect(output.error).toHaveBeenCalledOnce();
        expect(output.complete).not.toHaveBeenCalled();
    });
});
