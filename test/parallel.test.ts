import {describe, expect, it, vi} from "vitest";
import {Context, Flux, Mono, Schedulers, type Subscription} from "@/index.js";
import type {CoreSubscriber} from "@/subscription/core-subscriber.js";

describe("parallel rails on a single event loop", () => {
    it("detaches context even when a cancelled publisher holds onto its subscriber", () => {
        let held!: CoreSubscriber<number>;
        const handle = Flux.from<number>({
            subscribe(s) {
                held = s as CoreSubscriber<number>;
                s.onSubscribe({request() {}, cancel() {}});
            }
        }).parallel(2).contextWrite(Context.of("key", "context")).subscribe();
        expect(held.currentContext?.().get("key")).toBe("context");
        handle.dispose();
        expect(held.currentContext?.()).toBe(Context.empty());
    });

    it("assembles long programs iteratively and keeps branches isolated after use", async () => {
        let input = Flux.just(0).parallel(2);
        for (let i = 0; i < 30_000; i++) input = input.map(n => n + 1);
        expect(await input.sequential().toArray()).toEqual([30_000]);
        expect(await input.map(String).toArray()).toEqual(["30000"]);
        expect(await input.toArray()).toEqual([30_000]);
    });

    it("subscribes upstream once and assigns the merge prefetch independently", async () => {
        const subscriptions = vi.fn();
        const credit: number[] = [];
        const windows: number[] = [];
        const split = Flux.range(0, 100).doOnSubscribe(subscriptions).doOnRequest(n => windows.push(n))
            .parallel(3, 5).doOnRequest(n => credit.push(n));
        expect(split.parallelism()).toBe(3);
        expect(subscriptions).not.toHaveBeenCalled();
        const result = await split.sequential(2).toArray();
        expect(result.sort((a, b) => a - b)).toEqual(Array.from({length: 100}, (_, i) => i));
        expect(subscriptions).toHaveBeenCalledOnce();
        expect(windows.length).toBeGreaterThanOrEqual(20);
        expect(windows.every(n => n > 0 && n <= 5)).toBe(true);
        expect(credit.slice(0, 3)).toEqual([2, 2, 2]);
    });

    it("uses free rails while a slower operation is pending", async () => {
        const active: number[] = [];
        const ready: number[] = [];
        let release!: () => void;
        const delayed = new Promise<number>(resolve => { release = () => resolve(1); });
        const promise = Flux.range(1, 5).parallel(2)
            .flatMap(n => {
                active.push(n);
                return n === 1 ? delayed : Mono.just(n);
            }).doOnNext(n => ready.push(n)).sequential().toArray();
        expect(active).toEqual([1, 2, 3, 4, 5]);
        expect(ready).toEqual([2, 3, 4, 5]);
        release();
        expect(await promise).toEqual([2, 3, 4, 5, 1]);
    });

    it("preserves the context and merges asynchronous rails once per subscription", async () => {
        const calls: number[] = [];
        const source = Flux.deferContextual(ctx => Flux.range(ctx.get<number>("from"), 6))
            .parallel(2).runOn(Schedulers.micro(), 2).filter(n => n % 2 === 0)
            .map(n => n * 2).mapNotNull(n => n === 8 ? null : n)
            .doOnNext(n => calls.push(n)).sequential().contextWrite(Context.of("from", 2));
        for (let i = 0; i < 2; i++) {
            const values: number[] = [];
            for await (const item of source) values.push(item);
            expect(values.sort((a, b) => a - b)).toEqual([4, 12]);
        }
        expect(calls).toHaveLength(4);
    });

    it("caps idle work, releases both rails on cancel and suppresses queued delivery", () => {
        let subscription!: Subscription;
        const cancelled = vi.fn();
        const trace: number[] = [];
        const values: number[] = [];
        const terminal = vi.fn();
        Flux.range(1, 50_000).doOnRequest(n => trace.push(n)).doOnCancel(cancelled)
            .parallel(2).map(n => n + 1).sequential(3).subscribe({
                onSubscribe(s) { subscription = s; },
                onNext: v => values.push(v), onComplete: terminal, onError: terminal
            });
        expect(trace).toEqual([6]);
        expect(values).toEqual([]);
        subscription.request(1);
        expect(values).toEqual([2]);
        subscription.cancel();
        subscription.request(100);
        expect(cancelled).toHaveBeenCalledOnce();
        expect(values).toEqual([2]);
        expect(terminal).not.toHaveBeenCalled();
    });

    it("propagates failure to sibling rails and cancels the shared source", async () => {
        const cancel = vi.fn();
        const inner = vi.fn();
        const error = Error("failed lane");
        const values = Flux.range(1, 100).doOnCancel(cancel).parallel(2)
            .concatMap(n => n === 1 ? Flux.never<number>().doOnCancel(inner) : Flux.error<number>(error));
        await expect(values.toArray()).rejects.toBe(error);
        expect(cancel).toHaveBeenCalledOnce();
        expect(inner).toHaveBeenCalledOnce();
    });

    it("validates the single-threaded rail configuration", () => {
        expect(() => Flux.just(1).parallel(0)).toThrow(RangeError);
        expect(() => Flux.just(1).parallel(1, 0)).toThrow(RangeError);
        expect(() => Flux.just(1).parallel(1).runOn(Schedulers.immediate(), 0)).toThrow(RangeError);
        expect(() => Flux.just(1).parallel().sequential(-1)).toThrow(RangeError);
    });
});
