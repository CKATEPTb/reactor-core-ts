import {describe, expect, it, vi} from "vitest";
import {Context, Flux, Mono, type Subscription} from "@/index.js";
import type {CoreSubscriber} from "@/subscription/core-subscriber.js";
import {SCALAR_VALUE} from "@/subscription/scalar-subscription.js";

function observe<T>(source: Flux<T>) {
    const values: T[] = [];
    let demand!: Subscription;
    const complete = vi.fn();
    const error = vi.fn();
    const subscriber: CoreSubscriber<T> = {
        onSubscribe(subscription) { demand = subscription; },
        onNext: value => values.push(value),
        onComplete: complete, onError: error
    };
    source.subscribe(subscriber);
    return {demand, values, complete, error, subscriber};
}

describe("Direct scalar and array sources", () => {
    it("uses the trusted scalar shortcut only for known results", () => {
        expect(SCALAR_VALUE in Flux.just(1)).toBe(true);
        expect(SCALAR_VALUE in Mono.just(1)).toBe(true);
        expect(SCALAR_VALUE in Flux.empty()).toBe(true);
        expect(SCALAR_VALUE in Mono.empty()).toBe(true);
        expect(SCALAR_VALUE in Flux.fromArray([1])).toBe(false);
        expect(SCALAR_VALUE in Flux.just(1, 2)).toBe(false);
        expect(SCALAR_VALUE in Mono.defer(() => Mono.just(1))).toBe(false);
        expect(SCALAR_VALUE in Mono.just(1).map(value => value)).toBe(false);
    });

    it("waits for demand, supports independent subscriptions and detaches on completion", () => {
        for (const source of [Flux.just(42), Mono.just(42), Flux.fromArray([42]), Flux.fromIterable([42])]) {
            const first = observe(source);
            const second = observe(source);
            expect(first.values).toEqual([]);
            expect(first.complete).not.toHaveBeenCalled();
            first.demand.request(1);
            first.demand.request(0);
            expect(first.values).toEqual([42]);
            expect(first.complete).toHaveBeenCalledOnce();
            expect(first.error).not.toHaveBeenCalled();
            expect(Object.values(first.demand)).not.toContain(first.subscriber);
            expect(second.values).toEqual([]);
            second.demand.request(Infinity);
            expect(second.values).toEqual([42]);
            expect(second.complete).toHaveBeenCalledOnce();
        }
    });

    it("delivers the empty signal without a request, respecting cancellation and invalid demand", () => {
        for (const source of [Flux.empty(), Mono.empty(), Flux.just(), Flux.fromArray([])]) {
            for (const action of ["cancel", "invalid", "none"]) {
                const complete = vi.fn();
                const error = vi.fn();
                source.subscribe({
                    onSubscribe(subscription) {
                        if (action === "cancel") subscription.cancel();
                        if (action === "invalid") subscription.request(-1);
                    },
                    onNext: () => { throw new Error("unexpected value"); },
                    onComplete: complete, onError: error
                });
                expect(complete).toHaveBeenCalledTimes(action === "none" ? 1 : 0);
                expect(error).toHaveBeenCalledTimes(action === "invalid" ? 1 : 0);
            }
        }
        expect(Flux.just()).toBe(Flux.empty());
        expect(Mono.justOrEmpty(null)).toBe(Mono.empty());
    });

    it("does not deliver onComplete when the last value cancels the subscription", () => {
        for (const source of [Flux.just(42), Mono.just(42), Flux.fromArray([42]), Flux.just(1, 42)]) {
            let demand!: Subscription;
            const terminal = vi.fn();
            const values: number[] = [];
            source.subscribe({
                onSubscribe(s) { demand = s; s.request(1); },
                onNext(value) {
                    values.push(value);
                    demand.request(1);
                    if (value === 42) demand.cancel();
                },
                onComplete: terminal, onError: terminal
            });
            expect(values[values.length - 1]).toBe(42);
            expect(terminal).not.toHaveBeenCalled();
        }
    });

    it("serializes invalid demand from onNext and suppresses further emissions", async () => {
        for (const source of [Flux.just(1), Mono.just(1), Flux.fromArray([1, 2])]) {
            const events: string[] = [];
            let demand!: Subscription;
            source.subscribe({
                onSubscribe(s) { demand = s; s.request(2); },
                onNext() {
                    events.push("enter");
                    demand.request(0);
                    demand.request(1);
                    events.push("exit");
                },
                onError: e => events.push(e instanceof RangeError ? "invalid" : "other"),
                onComplete: () => events.push("complete")
            });
            await Promise.resolve();
            expect(events).toEqual(["enter", "exit", "invalid"]);
        }
    });

    it("preserves callback failures and nullish validation at assembly", () => {
        expect(() => Flux.just(null)).toThrow(TypeError);
        expect(() => Flux.just(1, undefined)).toThrow(TypeError);
        expect(() => Mono.just(undefined)).toThrow(TypeError);
        const thrown = new Error("boom");
        for (const source of [Mono.just(1), Flux.just(1), Flux.fromArray([1, 2])]) {
            const error = vi.fn();
            const complete = vi.fn();
            const handle = source.subscribe(() => { throw thrown; }, error, complete);
            expect(error).toHaveBeenCalledExactlyOnceWith(thrown);
            expect(complete).not.toHaveBeenCalled();
            expect(handle.isDisposed()).toBe(true);
        }
    });

    it("uses independent iterator state and passes subscriber context through operators", async () => {
        for (const source of [Flux.just(7), Mono.just(7), Flux.fromArray([7])]) {
            const first = source[Symbol.asyncIterator]();
            const second = source[Symbol.asyncIterator]();
            expect(await first.next()).toEqual({done: false, value: 7});
            expect((await first.next()).done).toBe(true);
            expect(await second.next()).toEqual({done: false, value: 7});
            await second.return!();
            const context = Context.of("suffix", "z");
            const bound = Flux.deferContextual(view => source.map(value => String(value) + view.get<string>("suffix")));
            expect(await bound.contextWrite(context).toArray()).toEqual(["7z"]);
        }
    });

    it("does not allocate AbortControllers in direct synchronous subscriptions", () => {
        const original = globalThis.AbortController;
        let allocations = 0;
        vi.stubGlobal("AbortController", class extends original {
            constructor() {super(); allocations++;}
        });
        try {
            for (const source of [Flux.just(1), Mono.just(1), Flux.just(1, 2), Flux.fromArray([1, 2]), Flux.empty(), Mono.empty()]) {
                source.subscribe(() => {});
            }
            expect(allocations).toBe(0);
        } finally {
            vi.unstubAllGlobals();
        }
    });
});

describe("Live arrays", () => {
    it("retains one lookahead value per reader and releases every reference on cancel", () => {
        const values = [{id: 1}, {id: 2}, {id: 3}];
        const source = Flux.fromArray(values);
        const first = observe(source);
        values[0] = {id: 4};
        first.demand.request(1);
        const prefetched = values[1]!;
        values[1] = {id: 5};
        first.demand.request(1);
        expect(first.values).toEqual([{id: 4}, prefetched]);
        first.demand.cancel();
        expect(Object.values(first.demand)).not.toContain(first.subscriber);
        expect(Object.values(first.demand)).not.toContain(values);
        expect(Object.values(first.demand)).not.toContain(values[2]);
        const second = observe(source);
        second.demand.request(3);
        expect(second.values).toEqual(values);
        expect(second.complete).toHaveBeenCalledOnce();
    });

    it("keeps sparse entries distinct from an absent prefetched value", () => {
        const values: (number | null | undefined)[] = [1, , null, 4];
        const result = observe(Flux.fromArray(values));
        result.demand.request(1);
        result.demand.request(3);
        expect(result.values).toEqual([1, undefined, null, 4]);
        expect(result.complete).toHaveBeenCalledOnce();
    });

    it("reads accessors lazily, allowing reentrant pulls and synchronous failures", () => {
        const values = [1, 2, 3];
        let reads = 0;
        const failure = new Error("getter failed");
        Object.defineProperty(values, 1, {get() {
            reads++;
            result.demand.request(1);
            return 2;
        }});
        Object.defineProperty(values, 2, {get() { throw failure; }});
        const result = observe(Flux.fromArray(values));
        expect(reads).toBe(0);
        result.demand.request(1);
        expect(result.values).toEqual([1, 2]);
        expect(result.error).toHaveBeenCalledExactlyOnceWith(failure);
        expect(result.complete).not.toHaveBeenCalled();
        expect(reads).toBe(1);
    });

    it("drains reentrant one-at-a-time requests without growing the call stack", () => {
        const values = Array.from({length: 50_000}, (_, i) => i);
        const complete = vi.fn();
        const error = vi.fn();
        let demand!: Subscription;
        let count = 0;
        Flux.fromArray(values).subscribe({
            onSubscribe(s) { demand = s; s.request(1); },
            onNext() { count++; demand.request(1); },
            onComplete: complete, onError: error
        });
        expect(count).toBe(values.length);
        expect(complete).toHaveBeenCalledOnce();
        expect(error).not.toHaveBeenCalled();
    });

    it("delegates to custom sync and async iterators installed after assembly", async () => {
        const values = [1, 2];
        const source = Flux.fromArray(values);
        const cleanup = vi.fn();
        Object.defineProperty(values, Symbol.iterator, {value: function* () {
            try {
                yield 9;
                yield 10;
            } finally {
                cleanup();
            }
        }});
        const sync = observe(source);
        sync.demand.request(1);
        sync.demand.cancel();
        expect(sync.values).toEqual([9]);
        expect(cleanup).toHaveBeenCalledOnce();
        Object.defineProperty(values, Symbol.asyncIterator, {value: async function* () { yield 11; }});
        expect(await source.toArray()).toEqual([11]);
    });
});
