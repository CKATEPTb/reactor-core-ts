import {describe, expect, it, vi} from "vitest";
import {Flux, Schedulers, type Subscriber, type Subscription} from "@/index.js";

function frameScheduler() {
    const tasks: Array<() => void> = [];
    const submit = vi.fn((task: () => void) => { tasks.push(task); });
    const scheduler = Schedulers.fromExecutor(submit);
    const frame = () => {
        expect(tasks).toHaveLength(1);
        tasks.shift()!();
    };
    return {scheduler, submit, tasks, frame};
}

describe("publishOn", () => {
    it("delivers a synchronous burst in bounded browser tasks, including completion in the final task", () => {
        const {scheduler, submit, frame, tasks} = frameScheduler();
        const received: number[] = [];
        const done = vi.fn();
        Flux.range(0, 1000).publishOn(scheduler).subscribe(value => received.push(value), undefined, done);
        expect(received).toHaveLength(0);
        for (const count of [256, 512, 768, 1000]) {
            expect(done).not.toHaveBeenCalled();
            frame();
            expect(received).toHaveLength(count);
        }
        expect(received).toEqual(Array.from({length: 1000}, (_, index) => index));
        expect(submit).toHaveBeenCalledTimes(4);
        expect(done).toHaveBeenCalledTimes(1);
        expect(tasks).toHaveLength(0);
    });

    it("prefetches before demand, waits for demand and replenishes on delivery", () => {
        const {scheduler, frame, tasks} = frameScheduler();
        const requests: number[] = [], values: number[] = [];
        let downstream!: Subscription;
        const cancel = vi.fn();
        Flux.range(1, 50).doOnRequest(n => requests.push(n)).doOnCancel(cancel).publishOn(scheduler, 4).subscribe({
            onSubscribe: sub => { downstream = sub; },
            onNext: value => values.push(value),
            onComplete: () => undefined,
            onError: error => { throw error; }
        });
        expect(requests).toEqual([4]);
        expect(tasks).toHaveLength(0);
        downstream.request(1);
        downstream.request(2);
        expect(requests).toEqual([4]);
        expect(values).toEqual([]);
        frame();
        expect(values).toEqual([1, 2, 3]);
        expect(requests).toEqual([4, 3]);
        expect(tasks).toHaveLength(0);
        downstream.request(10);
        frame();
        expect(values).toEqual([1, 2, 3, 4, 5, 6, 7]);
        downstream.cancel();
        frame();
        expect(cancel).toHaveBeenCalledTimes(1);
        expect(values).toHaveLength(7);
        expect(tasks).toHaveLength(0);
    });

    it("schedules partial batches immediately and queues failure after accepted values", () => {
        const {scheduler, frame, tasks} = frameScheduler();
        let sender!: Subscriber<number>;
        const events: unknown[] = [];
        const failure = new Error("failed");
        Flux.from<number>({subscribe(subscriber) {
            sender = subscriber;
            subscriber.onSubscribe({request: () => undefined, cancel: () => undefined});
        }}).publishOn(scheduler).subscribe(value => events.push(value), error => events.push(error));
        expect(tasks).toHaveLength(0);
        sender.onNext(1);
        frame();
        expect(events).toEqual([1]);
        sender.onNext(2);
        sender.onError(failure);
        expect(events).toEqual([1]);
        frame();
        expect(events).toEqual([1, 2, failure]);
        expect(tasks).toHaveLength(0);
    });

    it("schedules completion even without value demand", () => {
        const {scheduler, frame} = frameScheduler();
        const complete = vi.fn();
        Flux.from<number>({subscribe(subscriber) {
            subscriber.onSubscribe({request: () => subscriber.onComplete(), cancel: () => undefined});
        }}).publishOn(scheduler, 4).subscribe({
            onSubscribe: () => undefined, onNext: () => undefined, onComplete: complete, onError: vi.fn()
        });
        expect(complete).not.toHaveBeenCalled();
        frame();
        expect(complete).toHaveBeenCalledTimes(1);
    });

    it("cancels the pending native task and discards buffered data on disposal", () => {
        vi.useFakeTimers();
        try {
            const next = vi.fn(), done = vi.fn();
            const handle = Flux.range(1, 10).publishOn(Schedulers.macro(), 4).subscribe(next, undefined, done);
            expect(vi.getTimerCount()).toBe(1);
            handle.dispose();
            expect(vi.getTimerCount()).toBe(0);
            expect(next).not.toHaveBeenCalled();
            expect(done).not.toHaveBeenCalled();
        } finally {
            vi.useRealTimers();
        }
    });

    it("stops a running batch immediately on cancellation without scheduling more frames", () => {
        const {scheduler, frame, tasks} = frameScheduler();
        const values: number[] = [];
        const handle = Flux.range(1, 1000).publishOn(scheduler, 8).subscribe(value => {
            values.push(value);
            if (value === 2) handle.dispose();
        });
        frame();
        expect(values).toEqual([1, 2]);
        expect(tasks).toHaveLength(0);
    });

    it("propagates scheduler rejection and cancels upstream", async () => {
        const failure = new Error("rejected");
        const scheduler = Schedulers.fromExecutor(() => { throw failure; });
        const cancel = vi.fn();
        await expect(Flux.range(1, 20).doOnCancel(cancel).publishOn(scheduler, 2).toArray()).rejects.toBe(failure);
        expect(cancel).toHaveBeenCalledTimes(1);
        scheduler.dispose();
        await expect(Flux.just(1).publishOn(scheduler).toArray()).rejects.toThrow("scheduler rejected");
    });

    it("preserves bounded prefetch on immediate scheduling and supports inline executors", async () => {
        const requests: number[] = [];
        const schedule = vi.spyOn(Schedulers.immediate(), "schedule");
        try {
            await Flux.range(1, 20).doOnRequest(n => requests.push(n)).publishOn(Schedulers.immediate(), 8).toArray();
            expect(requests).toEqual([8, 6, 6, 6]);
            expect(schedule).not.toHaveBeenCalled();
        } finally {
            schedule.mockRestore();
        }
        const inline = Schedulers.fromExecutor(run => run());
        expect(await Flux.range(1, 10000).publishOn(inline, 1).count().block()).toBe(10000);
        expect(() => Flux.just(1).publishOn(inline, 0)).toThrow(RangeError);
    });
});
