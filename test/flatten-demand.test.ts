import {describe, expect, it, vi} from "vitest";
import {Flux, Mono, type Subscriber, type Subscription} from "@/index.js";

function manual<T>() {
    let source!: Subscriber<T>;
    const requests: number[] = [];
    const cancel = vi.fn();
    const flux = Flux.from<T>({subscribe(subscriber) {
        source = subscriber;
        subscriber.onSubscribe({request: n => requests.push(n), cancel});
    }});
    return {
        flux, requests, cancel,
        next: (value: T) => source.onNext(value),
        complete: () => source.onComplete(),
        error: (error: unknown) => source.onError(error)
    };
}

function read<T>(flux: Flux<T>, initialDemand = 0) {
    const values: T[] = [];
    const failures: unknown[] = [];
    const complete = vi.fn();
    let subscription!: Subscription;
    flux.subscribe({
        onSubscribe(sub) {
            subscription = sub;
            if (initialDemand > 0) sub.request(initialDemand);
        },
        onNext: value => values.push(value),
        onError: error => failures.push(error),
        onComplete: complete
    });
    return {subscription, values, failures, complete};
}

for (const operator of ["flatMap", "flatMapSequential"] as const) {
    describe(operator, () => {
        it("uses Reactor default request windows and stays bounded without downstream demand", () => {
            const outer: number[] = [], inner: number[] = [];
            const cancel = vi.fn();
            const result = read(Flux.range(0, 100000).doOnRequest(n => outer.push(n))[operator](id =>
                Flux.range(id, 1000).doOnRequest(n => inner.push(n)).doOnCancel(cancel)));
            expect(outer).toEqual([256]);
            expect(inner).toEqual(new Array(256).fill(32));
            expect(result.values).toEqual([]);
            result.subscription.cancel();
            expect(cancel).toHaveBeenCalledTimes(256);
            result.subscription.request(100);
            expect(result.values).toEqual([]);
        });

        it("reserves each concurrency slot until its buffered values are consumed", () => {
            const mapped: number[] = [];
            const result = read(Flux.range(1, 5)[operator](n => {
                mapped.push(n);
                return Mono.just(n);
            }, 2, 1));
            expect(mapped).toEqual([1, 2]);
            expect(result.values).toEqual([]);
            result.subscription.request(1);
            expect(mapped).toEqual([1, 2, 3]);
            expect(result.values).toEqual([1]);
            result.subscription.request(4);
            expect(result.values).toEqual([1, 2, 3, 4, 5]);
            expect(result.complete).toHaveBeenCalledTimes(1);
            expect(result.failures).toEqual([]);
        });

        it("replenishes an inner at 75 percent consumption and never over-requests", () => {
            const inner = manual<number>();
            const result = read(Flux.just(1)[operator](() => inner.flux, 2, 4));
            expect(inner.requests).toEqual([4]);
            for (let n = 1; n <= 4; n++) inner.next(n);
            result.subscription.request(2);
            expect(inner.requests).toEqual([4]);
            result.subscription.request(1);
            expect(inner.requests).toEqual([4, 3]);
            inner.next(5);
            inner.complete();
            expect(result.values).toEqual([1, 2, 3]);
            expect(result.complete).not.toHaveBeenCalled();
            result.subscription.request(2);
            expect(result.values).toEqual([1, 2, 3, 4, 5]);
            expect(result.complete).toHaveBeenCalledTimes(1);
        });

        it("eagerly starts async work, frees slots in the selected order, and preserves each inner sequence", async () => {
            const jobs = [manual<number>(), manual<number>(), manual<number>()];
            const result = read(Flux.range(0, 3)[operator](id => jobs[id]!.flux, 2, 2), Infinity);
            const [a, b, c] = jobs as [typeof jobs[number], typeof jobs[number], typeof jobs[number]];
            expect(jobs.map(job => job.requests)).toEqual([[2], [2], []]);
            b.next(20);
            b.next(21);
            b.complete();
            if (operator === "flatMapSequential") {
                expect(c.requests).toEqual([]);
                expect(result.values).toEqual([]);
            } else {
                expect(c.requests).toEqual([2]);
                expect(result.values).toEqual([20, 21]);
            }
            a.next(10);
            a.complete();
            expect(c.requests).toEqual([2]);
            c.next(30);
            c.complete();
            expect(result.values).toEqual(operator === "flatMapSequential" ? [10, 20, 21, 30] : [20, 21, 10, 30]);
            expect(result.complete).toHaveBeenCalledTimes(1);
        });

        it("cancels the outer and every active sibling on failure, discarding queued data exactly once", () => {
            const outer = manual<number>(), a = manual<Box>(), b = manual<Box>();
            const failure = new Error("failed"), dropped: number[] = [];
            const stream = outer.flux[operator](id => id ? b.flux : a.flux, 2, 2)
                .doOnDiscard(Box, value => dropped.push(value.id));
            const result = read(stream);
            outer.next(0);
            outer.next(1);
            a.next(new Box(1));
            b.next(new Box(2));
            b.error(failure);
            a.error(new Error("late"));
            outer.complete();
            expect(dropped.sort()).toEqual([1, 2]);
            expect(result.values).toEqual([]);
            expect(result.failures).toEqual([failure]);
            expect(result.complete).not.toHaveBeenCalled();
            expect(a.cancel).toHaveBeenCalledTimes(1);
            expect(outer.cancel).toHaveBeenCalledTimes(1);
        });

        it("cancels all inners on outer failure even when a cleanup hook throws", () => {
            const outer = manual<number>(), a = manual<number>(), b = manual<number>();
            a.cancel.mockImplementation(() => { throw new Error("cleanup"); });
            const result = read(outer.flux[operator](id => id ? b.flux : a.flux, 2));
            outer.next(0);
            outer.next(1);
            outer.error("failed");
            expect(result.failures).toEqual(["failed"]);
            expect(a.cancel).toHaveBeenCalledTimes(1);
            expect(b.cancel).toHaveBeenCalledTimes(1);
        });

        it("aborts pending work on iterator return and suppresses late signals", async () => {
            const a = manual<number>(), b = manual<number>();
            const iterator = Flux.just(a.flux, b.flux)[operator](source => source, 2, 1)[Symbol.asyncIterator]();
            const first = iterator.next();
            a.next(4);
            expect(await first).toEqual({done: false, value: 4});
            await iterator.return!();
            expect(a.cancel).toHaveBeenCalledTimes(1);
            expect(b.cancel).toHaveBeenCalledTimes(1);
            b.next(5);
            b.error(new Error("late"));
            await expect(iterator.next()).resolves.toMatchObject({done: true});
        });

        it("does not leave an inner or a subscription alive after a mapper throws", () => {
            const a = manual<number>();
            const outerCancel = vi.fn();
            const result = read(Flux.just(0, 1, 2).doOnCancel(outerCancel)[operator](n => {
                if (n) throw new Error("mapper");
                return a.flux;
            }));
            expect(result.failures).toHaveLength(1);
            expect(result.failures[0]).toMatchObject({message: "mapper"});
            expect(a.cancel).toHaveBeenCalledTimes(1);
            expect(outerCancel).toHaveBeenCalledTimes(1);
        });

        it("rejects excess emissions instead of growing the queues", () => {
            const outer = manual<number>(), inner = manual<number>();
            const result = read(outer.flux[operator](() => inner.flux, 1, 1));
            outer.next(1);
            inner.next(1);
            inner.next(2);
            expect(result.failures[0]).toBeInstanceOf(RangeError);
            expect(result.values).toEqual([]);
            expect(outer.cancel).toHaveBeenCalledTimes(1);
            expect(inner.cancel).toHaveBeenCalledTimes(1);
            const rogue = manual<number>();
            const overrun = read(rogue.flux[operator](() => Flux.never(), 1, 1));
            rogue.next(1);
            rogue.next(2);
            expect(overrun.failures[0]).toBeInstanceOf(RangeError);
        });

        it("stops an early take before starting further synchronous scalar inners", async () => {
            let mapped = 0;
            const source = Flux.range(0, 10000)[operator](value => {
                mapped++;
                return Mono.just(value);
            }).take(3);
            expect(await source.toArray()).toEqual([0, 1, 2]);
            expect(mapped).toBe(3);
        });

        it("does not recurse with synchronous single-credit refills", async () => {
            let depth = 0, highest = 0;
            const inner = Flux.from<number>({subscribe(subscriber) {
                let value = 0;
                subscriber.onSubscribe({
                    request(n) {
                        highest = Math.max(highest, ++depth);
                        for (let i = 0; i < n; i++) subscriber.onNext(++value);
                        if (value === 10000) subscriber.onComplete();
                        depth--;
                    },
                    cancel() {}
                });
            }});
            const result = await Flux.just(1)[operator](() => inner, 1, 1).toArray();
            expect(result).toHaveLength(10000);
            expect(highest).toBe(1);
        });

        it("propagates context through promise and publisher mappings and supports empty sources", async () => {
            const stream = Flux.just(0, 1, 2)[operator](value => value === 0 ? Flux.empty<number>() :
                Mono.deferContextual(context => Mono.fromPromise(Promise.resolve(value + context.get<number>("base")))))
                .contextWrite(context => context.put("base", 10));
            expect(await stream.toArray()).toEqual([11, 12]);
            expect(read(Flux.empty<number>()[operator](v => Mono.just(v))).complete).toHaveBeenCalledTimes(1);
        });

        it("validates request windows and protects cancellation before the initial outer request", () => {
            for (const invalid of [-1, 0, 1.5, NaN]) {
                expect(() => Flux.just(1)[operator](v => Flux.just(v), invalid)).toThrow(RangeError);
                expect(() => Flux.just(1)[operator](v => Flux.just(v), 1, invalid)).toThrow(RangeError);
            }
            const outer = manual<number>();
            outer.flux[operator](v => Flux.just(v), 1, 1).subscribe({
                onSubscribe: sub => sub.cancel(),
                onNext: vi.fn(),
                onError: vi.fn(),
                onComplete: vi.fn()
            });
            expect(outer.requests).toEqual([]);
            expect(outer.cancel).toHaveBeenCalledTimes(1);
        });
    });
}

class Box {
    constructor(readonly id: number) {}
}

describe("flattening safety", () => {
    it("keeps only a bounded window of unresolved promise tasks, including buffered results", async () => {
        const jobs: ((value: number) => void)[] = [];
        const result = read(Flux.range(1, 100000).flatMap(() => new Promise<number>(resolve => jobs.push(resolve)), 3));
        expect(jobs).toHaveLength(3);
        jobs[0]!(1);
        jobs[1]!(2);
        await Promise.resolve();
        expect(jobs).toHaveLength(3);
        result.subscription.request(1);
        expect(jobs).toHaveLength(4);
        result.subscription.cancel();
        jobs[2]!(3);
        jobs[3]!(4);
        await Promise.resolve();
        expect(result.values).toEqual([1]);
        expect(jobs).toHaveLength(4);
    });

    it("matches the nullish promise adapter and suppresses sibling rejections after failure", async () => {
        const values = await Flux.just(1, 2, 3).flatMap(id => Promise.resolve(id === 1 ? null : id === 2 ? undefined : id)).toArray();
        expect(values).toEqual([3]);
        const stream = read(Flux.just(1, 2).flatMap(id => Promise.reject(id)));
        await Promise.resolve();
        expect(stream.failures).toEqual([1]);
    });

    it("releases buffered values upon cancellation, including finished inners waiting behind a slower one", () => {
        const dropped: number[] = [];
        const pending = manual<Box>();
        const reader = read(Flux.just(1, 2, 3)
            .flatMapSequential(id => id === 1 ? pending.flux : Flux.just(new Box(id)), 3, 1)
            .doOnDiscard(Box, value => dropped.push(value.id)));
        pending.next(new Box(1));
        reader.subscription.cancel();
        reader.subscription.cancel();
        expect(dropped.sort()).toEqual([1, 2, 3]);
        expect(pending.cancel).toHaveBeenCalledTimes(1);
    });

    it("keeps all ready sources moving when demand arrives one item at a time", () => {
        const reader = read(Flux.just(1, 2, 3).flatMap(id => Flux.range(id * 10, 3), 3, 3));
        for (let i = 0; i < 9; i++) reader.subscription.request(1);
        expect(reader.values).toEqual([10, 20, 30, 11, 21, 31, 12, 22, 32]);
        expect(reader.complete).toHaveBeenCalledTimes(1);
    });

    it("bounds empty followers of an ordered publisher waiting indefinitely", () => {
        let mapped = 0;
        const reader = read(Flux.range(0, 100000).flatMapSequential(id => {
            mapped++;
            return id ? Flux.empty() : Flux.never();
        }, 4, 1));
        expect(mapped).toBe(4);
        reader.subscription.cancel();
    });

    it("defers a nested request error until the current delivery exits and never signals twice", async () => {
        const events: string[] = [];
        let subscription!: Subscription;
        Flux.range(1, 5).flatMap(id => Flux.just(id)).subscribe({
            onSubscribe: sub => {subscription = sub; sub.request(1);},
            onNext: () => {events.push("start"); subscription.request(-1); events.push("end");},
            onError: () => events.push("error"),
            onComplete: () => events.push("complete")
        });
        await Promise.resolve();
        expect(events).toEqual(["start", "end", "error"]);
    });
});
