import {afterEach, describe, expect, it, vi} from "vitest";
import {Context} from "@/context/context.js";
import {Disposables} from "@/core/disposables.js";
import {CancelledError, CompositeError} from "@/errors/classes.js";
import {firstValueFrom, raceWithAbort} from "@/internal/abort.js";
import {Flux} from "@/publisher/flux-entrypoint.js";
import {Mono} from "@/publisher/mono.js";
import {Schedulers} from "@/schedulers/schedulers.js";
import type {Subscriber, Subscription} from "@/index.js";
import {AnimationFrameScheduler} from "@/schedulers/animation-frame-scheduler.js";

describe("Range subscriptions", () => {
    it("keeps independent cursors and completes immediately on exact demand", async () => {
        const range = Flux.range(-2, 4);
        const values: number[] = [];
        let demand!: Subscription;
        const complete = vi.fn();
        range.subscribe({
            onSubscribe(s) { demand = s; },
            onNext: n => values.push(n),
            onError: e => { throw e; },
            onComplete: complete
        });
        expect(values).toEqual([]);
        demand.request(2);
        expect(values).toEqual([-2, -1]);
        expect(complete).not.toHaveBeenCalled();
        expect(await range.toArray()).toEqual([-2, -1, 0, 1]);
        demand.request(2);
        demand.request(0);
        demand.request(1);
        expect(values).toEqual([-2, -1, 0, 1]);
        expect(complete).toHaveBeenCalledOnce();
        const pulled = [];
        for await (const n of range) pulled.push(n);
        expect(pulled).toEqual(values);
    });

    it("supports reentrant credit and cancellation from the last value", () => {
        let demand!: Subscription;
        let seen = 0;
        const terminal = vi.fn();
        Flux.range(1, 50_000).subscribe({
            onSubscribe(s) { demand = s; s.request(1); },
            onNext(n) {
                seen++;
                if (n === 50_000) demand.cancel();
                else demand.request(1);
            },
            onError: terminal,
            onComplete: terminal
        });
        expect(seen).toBe(50_000);
        expect(terminal).not.toHaveBeenCalled();
    });
});

describe("Iterable subscriptions", () => {
    it("signals known empty sources without demand, after onSubscribe and unless cancelled", () => {
        for (const empty of [Flux.empty(), Mono.empty()]) {
            for (const cancel of [false, true]) {
                const events: string[] = [];
                empty.subscribe({
                    onSubscribe(subscription) {
                        events.push("subscribe");
                        if (cancel) subscription.cancel();
                    },
                    onNext: () => events.push("next"),
                    onError: () => events.push("error"),
                    onComplete: () => events.push("complete")
                });
                expect(events).toEqual(cancel ? ["subscribe"] : ["subscribe", "complete"]);
            }
        }
    });

    it("serializes requests made by a synchronous source during lookahead", () => {
        let demand!: Subscription;
        const values: number[] = [];
        const complete = vi.fn();
        const failed = vi.fn();
        new Flux(function* () {
            yield 1;
            demand.request(1);
            yield 2;
            yield 3;
        }).subscribe({
            onSubscribe(subscription) { demand = subscription; },
            onNext: value => values.push(value),
            onComplete: complete,
            onError: failed
        });
        demand.request(1);
        expect(failed).not.toHaveBeenCalled();
        expect(values).toEqual([1, 2]);
        expect(complete).not.toHaveBeenCalled();
        demand.request(1);
        expect(values).toEqual([1, 2, 3]);
        expect(complete).toHaveBeenCalledOnce();
    });

    it("closes a generator cancelled from inside next once the generator yields control", () => {
        let demand!: Subscription;
        const cleanup = vi.fn();
        const signal = vi.fn();
        new Flux(function* () {
            try {
                demand.cancel();
                yield 1;
            } finally {
                cleanup();
            }
        }).subscribe({
            onSubscribe(subscription) { demand = subscription; },
            onNext: signal, onComplete: signal, onError: signal
        });
        demand.request(1);
        demand.cancel();
        demand.request(0);
        expect(signal).not.toHaveBeenCalled();
        expect(cleanup).toHaveBeenCalledOnce();
    });

    it.each(["just", "range", "fused"])("signals invalid demand once after onNext returns for %s", async kind => {
        const source = kind === "just" ? Flux.just(1, 2)
            : kind === "range" ? Flux.range(1, 2)
            : Flux.range(1, 2).map(x => x).filter(() => true);
        let demand!: Subscription;
        const events: string[] = [];
        source.subscribe({
            onSubscribe(subscription) { demand = subscription; },
            onNext() {
                events.push("enter");
                demand.request(0);
                demand.request(-1);
                events.push("exit");
            },
            onError: error => events.push(error instanceof RangeError ? "invalid" : "other"),
            onComplete: () => events.push("complete")
        });
        demand.request(2);
        await Promise.resolve();
        expect(events).toEqual(["enter", "exit", "invalid"]);
    });

    it("does not keep callbacks, context, source or prefetched values in a closed handle", () => {
        for (const mode of ["cancel", "complete", "error", "assembly"] as const) {
            let demand!: Subscription;
            const context = Context.of("item", {large: true});
            const failure = new Error("failed");
            const source = new Flux<number>(() => {
                if (mode === "assembly") throw failure;
                return (function* () {
                    yield 1;
                    if (mode === "error") throw failure;
                    yield 2;
                })();
            });
            const subscriber = {
                currentContext: () => context,
                onSubscribe(subscription: Subscription) { demand = subscription; },
                onNext: vi.fn(), onComplete: vi.fn(), onError: vi.fn()
            };
            source.subscribe(subscriber);
            demand.request(mode === "cancel" ? 1 : 2);
            demand.cancel();
            demand.request(10);
            expect(subscriber.onNext).toHaveBeenCalledTimes(mode === "cancel" || mode === "error" ? 1 : mode === "assembly" ? 0 : 2);
            expect(subscriber.onComplete).toHaveBeenCalledTimes(mode === "complete" ? 1 : 0);
            expect(subscriber.onError).toHaveBeenCalledTimes(mode === "error" || mode === "assembly" ? 1 : 0);
            // Check strong references without relying on GC scheduling or WeakRef.
            expect(Object.values(demand).filter(value => value && typeof value === "object")).toEqual([]);
        }
    });

    it("reports synchronous throws from async next during lookahead and closes the iterator", async () => {
        const failed = vi.fn();
        const complete = vi.fn();
        const received = vi.fn();
        const error = new Error("broken async iterator");
        const close = vi.fn(async () => ({done: true as const, value: undefined}));
        const source = Flux.from<number>({
            [Symbol.asyncIterator]() {
                let first = true;
                return {
                    next() {
                        if (!first) throw error;
                        first = false;
                        return Promise.resolve({done: false as const, value: 1});
                    },
                    return: close
                };
            }
        });
        source.subscribe({
            onSubscribe: subscription => subscription.request(1),
            onNext: received, onError: failed, onComplete: complete
        });
        await Promise.resolve();
        await Promise.resolve();
        expect(received).toHaveBeenCalledExactlyOnceWith(1);
        expect(failed).toHaveBeenCalledExactlyOnceWith(error);
        expect(complete).not.toHaveBeenCalled();
        expect(close).toHaveBeenCalledOnce();
    });

    it("drops a pending async read on cancel and absorbs cleanup rejection", async () => {
        const signal = vi.fn();
        let demand!: Subscription;
        let resolve!: (result: IteratorResult<number>) => void;
        const pending = new Promise<IteratorResult<number>>(done => { resolve = done; });
        const close = vi.fn(async (): Promise<IteratorResult<number>> => { throw new Error("cleanup"); });
        const subscriber: Subscriber<number> = {
            onSubscribe(subscription) { demand = subscription; },
            onNext: signal, onComplete: signal, onError: signal
        };
        Flux.from<number>({
            [Symbol.asyncIterator]: () => ({next: () => pending, return: close})
        }).subscribe(subscriber);
        demand.request(1);
        demand.cancel();
        expect(Object.values(demand)).not.toContain(subscriber);
        resolve({done: false, value: 1});
        await Promise.resolve();
        expect(close).toHaveBeenCalledOnce();
        expect(signal).not.toHaveBeenCalled();
    });

    it("cancels a pending first value even if the source cannot finish closing", async () => {
        const controller = new AbortController();
        const blocked = new Promise<IteratorResult<number>>(() => {});
        const close = vi.fn(() => blocked);
        const iterator = vi.fn(() => ({next: () => blocked, return: close}));
        const source = {[Symbol.asyncIterator]: iterator};
        const result = firstValueFrom(source, controller.signal);
        controller.abort();
        await expect(result).rejects.toBeInstanceOf(CancelledError);
        expect(close).toHaveBeenCalledOnce();
        await expect(firstValueFrom(source, controller.signal)).rejects.toBeInstanceOf(CancelledError);
        expect(iterator).toHaveBeenCalledOnce();
    });

    it("handles input rejection when cancellation already won the race", async () => {
        const controller = new AbortController();
        controller.abort();
        const input = Promise.reject(new Error("late failure"));
        await expect(raceWithAbort(input, controller.signal)).rejects.toBeInstanceOf(CancelledError);
    });
});

describe("Browser task ownership", () => {
    afterEach(() => {
        vi.useRealTimers();
        vi.unstubAllGlobals();
    });

    it("releases both pending timers and running intervals when the scheduler closes", () => {
        vi.useFakeTimers();
        const scheduler = Schedulers.newBoundedElastic();
        const callback = vi.fn();
        const delayed = scheduler.schedule(callback, 60_000);
        const repeating = scheduler.schedulePeriodically(callback, 2, 5);
        const pending = scheduler.createWorker().schedulePeriodically(callback, 60_000, 5);
        vi.advanceTimersByTime(7);
        expect(callback).toHaveBeenCalledTimes(2);
        scheduler.dispose();
        expect(vi.getTimerCount()).toBe(0);
        expect([delayed, repeating, pending].every(handle => handle.isDisposed())).toBe(true);
    });

    it("does not arm a repeating browser timer if disposal happens inside the first tick", () => {
        vi.useFakeTimers();
        const scheduler = Schedulers.newBoundedElastic();
        scheduler.schedulePeriodically(() => scheduler.dispose(), 1, 5);
        vi.advanceTimersByTime(1);
        expect(vi.getTimerCount()).toBe(0);
    });

    it("supports cancellation between the delay and a queued executor task", () => {
        vi.useFakeTimers();
        const jobs: Array<() => void> = [];
        const scheduler = Schedulers.fromExecutor(job => jobs.push(job));
        const callback = vi.fn();
        const delayed = scheduler.schedule(callback, 10);
        vi.advanceTimersByTime(10);
        expect(jobs).toHaveLength(1);
        delayed.dispose();
        jobs[0]!();
        expect(callback).not.toHaveBeenCalled();
    });

    it("cancels animation frames on scheduler disposal", () => {
        vi.stubGlobal("requestAnimationFrame", vi.fn(() => 42));
        const cancel = vi.fn();
        vi.stubGlobal("cancelAnimationFrame", cancel);
        const scheduler = new AnimationFrameScheduler();
        const handle = scheduler.schedule(vi.fn());
        scheduler.dispose();
        expect(cancel).toHaveBeenCalledExactlyOnceWith(42);
        expect(handle.isDisposed()).toBe(true);
    });

    it("detaches cancelled tasks immediately from long-lived workers", () => {
        vi.useFakeTimers();
        const scheduler = Schedulers.newBoundedElastic();
        const worker = scheduler.createWorker();
        const callback = vi.fn();
        const periodic = worker.schedulePeriodically(callback, 5, 10);
        const delayed = worker.schedule(callback, 60_000);
        const cancelPeriodic = vi.spyOn(periodic, "dispose");
        const cancelDelayed = vi.spyOn(delayed, "dispose");
        vi.advanceTimersByTime(5);
        periodic.dispose();
        delayed.dispose();
        worker.dispose();
        expect(cancelPeriodic).toHaveBeenCalledOnce();
        expect(cancelDelayed).toHaveBeenCalledOnce();
        expect(vi.getTimerCount()).toBe(0);
        expect(callback).toHaveBeenCalledOnce();
        expect(scheduler.isDisposed()).toBe(false);
    });

    it("releases one-shot jobs after execution and drops queued microtasks on worker disposal", async () => {
        const scheduler = Schedulers.newSingle();
        const worker = scheduler.createWorker();
        const callback = vi.fn();
        const completed = worker.schedule(callback);
        await Promise.resolve();
        expect(completed.isDisposed()).toBe(true);
        const cancelled = worker.schedule(callback);
        worker.dispose();
        await Promise.resolve();
        expect(cancelled.isDisposed()).toBe(true);
        expect(callback).toHaveBeenCalledOnce();
    });

    it("disposes all children even if another child fails during cleanup", () => {
        const errors = [new Error("first"), new Error("second")];
        const cleanup = vi.fn();
        const resources = Disposables.composite(
            ...errors.map(error => Disposables.single(() => { throw error; })),
            Disposables.single(cleanup)
        );
        expect(() => resources.dispose()).toThrow(CompositeError);
        resources.dispose();
        expect(cleanup).toHaveBeenCalledOnce();
    });
});
