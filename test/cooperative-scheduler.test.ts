import {afterEach, describe, expect, it, vi} from "vitest";
import {Flux, Schedulers, type Subscription} from "@/index.js";

afterEach(() => {
    vi.useRealTimers();
    vi.restoreAllMocks();
    vi.unstubAllGlobals();
});

function browser() {
    let time = 0;
    const now = vi.fn(() => time);
    const queue: Array<{run: () => void; signal: AbortSignal}> = [];
    const postTask = vi.fn((run: () => void, {signal}: {signal: AbortSignal}) => {
        queue.push({run, signal});
        return Promise.resolve();
    });
    vi.stubGlobal("performance", {now});
    vi.stubGlobal("scheduler", {postTask});
    return {
        queue, now, postTask,
        work: (cost: number) => { time += cost; },
        run() {
            const task = queue.shift()!;
            if (!task.signal.aborted) task.run();
        }
    };
}

describe("cooperative publishOn", () => {
    it("adapts to CPU cost, yields to independent tasks and preserves order", async () => {
        const host = browser();
        let cost = 1;
        const seen: number[] = [];
        const done = vi.fn();
        Flux.range(0, 20).publishOn(Schedulers.cooperative()).subscribe(value => {
            seen.push(value);
            host.work(cost);
        }, undefined, done);
        await Promise.resolve();
        expect(seen).toEqual([]);
        host.run();
        expect(seen).toHaveLength(5);
        expect(host.queue).toHaveLength(1);
        cost = 0.5;
        host.run();
        expect(seen).toHaveLength(15);
        cost = 20;
        host.run();
        expect(seen).toHaveLength(16);
        expect(done).not.toHaveBeenCalled();
        cost = 0;
        host.run();
        expect(seen).toEqual(Array.from({length: 20}, (_, i) => i));
        expect(done).toHaveBeenCalledTimes(1);
        expect(host.queue).toHaveLength(0);
    });

    it("samples cheap callbacks in groups and respects the hard prefetch cap", () => {
        const host = browser();
        let count = 0;
        Flux.range(1, 2048).publishOn(Schedulers.cooperative(3), 1024).subscribe(() => count++);
        const before = host.now.mock.calls.length;
        host.run();
        const reads = host.now.mock.calls.length - before;
        expect(count).toBe(1024);
        expect(reads).toBeGreaterThan(1);
        expect(reads).toBeLessThan(32);
        host.run();
        expect(count).toBe(2048);
        expect(host.postTask).toHaveBeenCalledTimes(2);
    });

    it("refills on delivery across multiple tasks and parks without demand", () => {
        const host = browser();
        const requests: number[] = [], values: number[] = [];
        let sub!: Subscription;
        Flux.range(1, 100).doOnRequest(n => requests.push(n)).publishOn(Schedulers.cooperative(2), 8).subscribe({
            onSubscribe: subscription => { sub = subscription; },
            onNext: value => { values.push(value); host.work(1); },
            onComplete: () => undefined,
            onError: error => { throw error; }
        });
        expect(requests).toEqual([8]);
        expect(host.queue).toHaveLength(0);
        sub.request(5);
        host.run();
        host.run();
        host.run();
        expect(values).toEqual([1, 2, 3, 4, 5]);
        expect(host.queue).toHaveLength(0);
        expect(requests).toEqual([8]);
        sub.request(1);
        host.run();
        expect(requests).toEqual([8, 6]);
        sub.cancel();
    });

    it("cancels the next task and upstream together, including late host callbacks", () => {
        const host = browser();
        const cancelled = vi.fn(), values: number[] = [];
        const handle = Flux.range(1, 1000).doOnCancel(cancelled).publishOn(Schedulers.cooperative(2))
            .subscribe(value => { values.push(value); host.work(1); });
        host.run();
        const pending = host.queue[0]!;
        handle.dispose();
        expect(pending.signal.aborted).toBe(true);
        expect(cancelled).toHaveBeenCalledTimes(1);
        pending.run();
        expect(values).toEqual([1, 2]);
    });

    it("releases a revoked task and fails the affected subscriber when the scheduler is disposed", () => {
        const host = browser();
        const scheduler = Schedulers.cooperative();
        const failure = vi.fn();
        Flux.just(1).publishOn(scheduler).subscribe(undefined, failure);
        scheduler.dispose();
        expect(host.queue[0]!.signal.aborted).toBe(true);
        expect(failure).toHaveBeenCalledTimes(1);
        expect(scheduler.schedule(vi.fn()).isDisposed()).toBe(true);
    });

    it("falls back to cancellable event-loop tasks without postTask or performance", async () => {
        vi.useFakeTimers();
        vi.stubGlobal("scheduler", undefined);
        vi.stubGlobal("performance", undefined);
        const seen: number[] = [];
        const handle = Flux.range(1, 15).publishOn(Schedulers.cooperative(), 4).subscribe(value => seen.push(value));
        await Promise.resolve();
        expect(seen).toEqual([]);
        vi.advanceTimersToNextTimer();
        expect(seen).toEqual([1, 2, 3, 4]);
        expect(vi.getTimerCount()).toBe(1);
        handle.dispose();
        expect(vi.getTimerCount()).toBe(0);
    });

    it("falls back when the browser refuses a post and removes fallback timers on cancellation", async () => {
        vi.useFakeTimers();
        vi.stubGlobal("scheduler", {postTask: () => Promise.reject(new Error("refused"))});
        const scheduler = Schedulers.cooperative();
        const task = vi.fn();
        const first = scheduler.schedule(task);
        scheduler.schedule(task);
        await Promise.resolve();
        expect(vi.getTimerCount()).toBe(2);
        first.dispose();
        expect(vi.getTimerCount()).toBe(1);
        vi.runAllTimers();
        expect(task).toHaveBeenCalledTimes(1);
    });

    it("rejects invalid budgets and honors positive delays", () => {
        for (const budget of [0, -1, Infinity, NaN]) {
            expect(() => Schedulers.cooperative(budget)).toThrow(RangeError);
        }
        vi.useFakeTimers();
        const task = vi.fn();
        Schedulers.cooperative().schedule(task, 10);
        vi.advanceTimersByTime(9);
        expect(task).not.toHaveBeenCalled();
        vi.advanceTimersByTime(1);
        expect(task).toHaveBeenCalledTimes(1);
    });
});
