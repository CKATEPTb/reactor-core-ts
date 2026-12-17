import {afterEach, describe, expect, it, vi} from "vitest";
import {Flux, Schedulers} from "@/index.js";
import type {FluxSink} from "@/publisher/types.js";

afterEach(() => {
    vi.useRealTimers();
});

describe("Flux.cache", () => {
    it("bounds replay for late readers while preserving all values for an attached reader", async () => {
        const source = Flux.range(1, 1000).replay(2);
        const first = source[Symbol.asyncIterator]();
        expect(await first.next()).toEqual({done: false, value: 1});
        expect(await source.toArray()).toEqual([999, 1000]);
        expect(await first.next()).toEqual({done: false, value: 2});
        await first.return?.();
        const terminalOnly = Flux.range(1, 3).replay(0);
        expect(await terminalOnly.toArray()).toEqual([1, 2, 3]);
        expect(await terminalOnly.toArray()).toEqual([]);
        expect(() => Flux.just(1).replay(-1)).toThrow(RangeError);
    });

    it("combines a replay limit with age-based expiration", async () => {
        vi.useFakeTimers();
        const build = vi.fn(() => Flux.just(1, 2, 3));
        const source = Flux.defer(build).replay(1, {milliseconds: 50});
        expect(await source.toArray()).toEqual([1, 2, 3]);
        expect(await source.toArray()).toEqual([3]);
        await vi.advanceTimersByTimeAsync(51);
        expect(await source.toArray()).toEqual([1, 2, 3]);
        expect(build).toHaveBeenCalledTimes(2);
    });
    it("streams a live source before completion, replays its history and isolates cancellation", async () => {
        let producer!: FluxSink<number>;
        const cancel = vi.fn();
        const connect = vi.fn((sink: FluxSink<number>) => {
            producer = sink;
            sink.onCancel(cancel);
        });
        const cached = Flux.create<number>(connect).cache();
        expect(connect).not.toHaveBeenCalled();
        const first = cached[Symbol.asyncIterator]();
        producer.next(1);
        expect(await first.next()).toEqual({done: false, value: 1});
        const late = cached[Symbol.asyncIterator]();
        expect(await late.next()).toEqual({done: false, value: 1});
        const pending = first.next();
        await first.return?.();
        expect((await pending).done).toBe(true);
        expect(cancel).not.toHaveBeenCalled();
        producer.next(2);
        expect(await late.next()).toEqual({done: false, value: 2});
        producer.complete();
        expect((await late.next()).done).toBe(true);
        expect(await cached.toArray()).toEqual([1, 2]);
        expect(connect).toHaveBeenCalledTimes(1);
    });

    it("replays values followed by the same error to late readers", async () => {
        const error = new Error("failed");
        const factory = vi.fn(() => Flux.just(1, 2).concatWith(Flux.error<number>(error)));
        const cached = Flux.defer(factory).cache();
        for (let index = 0; index < 2; index++) {
            const values: number[] = [];
            await expect(cached.doOnNext(value => values.push(value)).toArray()).rejects.toBe(error);
            expect(values).toEqual([1, 2]);
        }
        expect(factory).toHaveBeenCalledTimes(1);
    });

    it("expires individual values, keeps live reader cursors, and reconnects only after terminal TTL", async () => {
        vi.useFakeTimers();
        let producer!: FluxSink<number>;
        const start = vi.fn((sink: FluxSink<number>) => { producer = sink; });
        const cached = Flux.create<number>(start).cache({milliseconds: 100}, Schedulers.macro());
        const first = cached[Symbol.asyncIterator]();
        producer.next(1);
        expect((await first.next()).value).toBe(1);
        const slow = cached[Symbol.asyncIterator]();
        await vi.advanceTimersByTimeAsync(60);
        producer.next(2);
        expect((await first.next()).value).toBe(2);
        await vi.advanceTimersByTimeAsync(41);
        const late = cached[Symbol.asyncIterator]();
        expect((await late.next()).value).toBe(2);
        expect((await slow.next()).value).toBe(1);
        expect((await slow.next()).value).toBe(2);
        producer.complete();
        expect((await late.next()).done).toBe(true);
        expect(await cached.toArray()).toEqual([2]);
        await vi.advanceTimersByTimeAsync(60);
        expect(await cached.toArray()).toEqual([]);
        expect(start).toHaveBeenCalledTimes(1);
        await vi.advanceTimersByTimeAsync(40);
        const next = cached.toArray();
        expect(start).toHaveBeenCalledTimes(2);
        producer.next(3);
        producer.complete();
        expect(await next).toEqual([3]);
        expect((await first.next()).done).toBe(true);
        expect((await slow.next()).done).toBe(true);
    });

    it("uses at most one scheduled timer for a synchronous batch, releasing it after expiry", async () => {
        vi.useFakeTimers();
        const cached = Flux.range(0, 5000).cache(25);
        expect(await cached.count().block()).toBe(5000);
        expect(vi.getTimerCount()).toBe(1);
        await vi.advanceTimersByTimeAsync(26);
        expect(vi.getTimerCount()).toBe(0);
    });

    it("starts over after a cached error expires even if the browser has suspended timers", async () => {
        vi.useFakeTimers();
        let loads = 0;
        const cached = Flux.defer(() => ++loads === 1 ? Flux.error<number>(new Error("failed")) : Flux.just(2)).cache(50);
        await expect(cached.toArray()).rejects.toThrow("failed");
        await expect(cached.toArray()).rejects.toThrow("failed");
        vi.setSystemTime(Date.now() + 51);
        expect(await cached.toArray()).toEqual([2]);
        expect(loads).toBe(2);
    });

    it("forwards the current subscription but never replays to a new one at zero TTL", async () => {
        let loads = 0;
        const cached = Flux.defer(() => Flux.just(++loads)).cache(0);
        expect(await cached.toArray()).toEqual([1]);
        expect(await cached.toArray()).toEqual([2]);
    });
});
