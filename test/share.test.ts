import {describe, expect, it, vi} from "vitest";
import {Flux, Mono, Schedulers, type Subscriber, type Subscription} from "@/index.js";

describe("Flux.share", () => {
    it("keeps delivering when another reader throws during data or terminal delivery", () => {
        let upstream!: Subscriber<number>;
        const shared = Flux.from<number>({subscribe(subscriber) {
            upstream = subscriber;
            subscriber.onSubscribe({request() {}, cancel() {}});
        }}).share();
        const report = vi.fn(), failure = new Error("reader");
        vi.stubGlobal("reportError", report);
        try {
            const first = shared.subscribe(() => {throw failure});
            const second = shared.subscribe(undefined, () => {throw failure});
            const next = vi.fn(), terminal = vi.fn();
            const third = shared.subscribe(next, terminal);
            upstream.onNext(1);
            upstream.onNext(2);
            upstream.onError("upstream");
            expect(next.mock.calls).toEqual([[1], [2]]);
            expect(terminal).toHaveBeenCalledWith("upstream");
            expect(report.mock.calls).toEqual([[failure], [failure]]);
            expect([first, second, third].every(reader => reader.isDisposed())).toBe(true);
        } finally {
            vi.unstubAllGlobals();
        }
    });

    it("keeps a single connection until the last cancellation and ignores retired upstreams", () => {
        const connections: Subscriber<number>[] = [];
        const cancel = vi.fn();
        const source = Flux.from<number>({
            subscribe(subscriber) {
                connections.push(subscriber);
                subscriber.onSubscribe({request() {}, cancel});
            }
        }).share();
        const first: number[] = [], second: number[] = [];
        const a = source.subscribe(n => first.push(n));
        connections[0]!.onNext(1);
        const b = source.subscribe(n => second.push(n));
        connections[0]!.onNext(2);
        a.dispose();
        expect(cancel).not.toHaveBeenCalled();
        connections[0]!.onNext(3);
        b.dispose();
        expect(cancel).toHaveBeenCalledOnce();
        const c = source.subscribe(n => second.push(n));
        expect(connections).toHaveLength(2);
        connections[0]!.onNext(4);
        connections[0]!.onComplete();
        connections[1]!.onNext(5);
        connections[1]!.onComplete();
        expect(c.isDisposed()).toBe(true);
        expect(first).toEqual([1, 2]);
        expect(second).toEqual([2, 3, 5]);
    });

    it("bounds prefetch and resumes remaining readers when the slowest cancels", () => {
        const requests: number[] = [], seen: number[] = [];
        const source = Flux.range(0, 1000).doOnRequest(n => requests.push(n)).share();
        let slow!: Subscription;
        const first: number[] = [];
        source.subscribe({
            onSubscribe(s) {slow = s}, onNext(n) {first.push(n)},
            onError(e) {throw e}, onComplete() {}
        });
        expect(requests).toEqual([256]);
        const second = source.subscribe(n => seen.push(n));
        expect(seen).toEqual([]);
        slow.request(2);
        expect(first).toEqual([0, 1]);
        expect(seen).toEqual([0, 1]);
        slow.cancel();
        expect(seen).toEqual(Array.from({length: 1000}, (_, i) => i));
        expect(second.isDisposed()).toBe(true);
        expect(requests.every(n => n <= 256)).toBe(true);
    });

    it("handles cancellation and a new subscriber joining from onNext", () => {
        const source = Flux.range(1, 4).share();
        const a: number[] = [], b: number[] = [];
        source.subscribe(n => {
            a.push(n);
            if (n === 2) source.subscribe(n => b.push(n));
        });
        expect(a).toEqual([1, 2, 3, 4]);
        expect(b).toEqual([3, 4]);
    });

    it("isolates invalid demand and terminates all current readers on an error", () => {
        const errors: unknown[] = [];
        let active!: Subscriber<number>;
        const source = Flux.from<number>({subscribe(s) {
            active = s;
            s.onSubscribe({request() {}, cancel() {}});
        }}).share();
        const first = source.subscribe(undefined, e => errors.push(e));
        source.subscribe({onSubscribe(s) {s.request(0)}, onNext() {}, onError(e) {errors.push(e)}, onComplete() {}});
        expect(errors[0]).toBeInstanceOf(RangeError);
        expect(first.isDisposed()).toBe(false);
        active.onError("failure");
        expect(errors[1]).toBe("failure");
        expect(first.isDisposed()).toBe(true);
    });

    it("reconnects after completion while shareNext retains the first value", async () => {
        let i = 0;
        const source = Flux.defer(() => Flux.just(++i, 42));
        const first = source.shareNext();
        expect(await first.block()).toBe(1);
        expect(await first.block()).toBe(1);
        const shared = source.share();
        expect(await shared.toArray()).toEqual([2, 42]);
        expect(await shared.toArray()).toEqual([3, 42]);
    });

    it("propagates context through the direct publisher to iterator bridge", async () => {
        const source = Flux.deferContextual(c => Flux.just(c.get("owner"))).share();
        const values = await source.handle((value, sink) => sink.next(value))
            .contextWrite(c => c.put("owner", 17)).toArray();
        expect(values).toEqual([17]);
    });
});

describe("handle termination", () => {
    it("distinguishes dropping a value from finishing the stream", async () => {
        const seen: number[] = [];
        const result = await Flux.range(1, 5).handle<number>((n, sink) => {
            seen.push(n);
            if (n === 1) return;
            if (n === 3) sink.complete();
            else sink.next(n);
        }).toArray();
        expect(seen).toEqual([1, 2, 3]);
        expect(result).toEqual([2]);
    });

    it("emits a pending value before completion or failure", async () => {
        expect(await Flux.range(1, 5).handle((n, sink) => {sink.next(n); sink.complete()}).toArray()).toEqual([1]);
        const seen: number[] = [];
        await expect(Flux.just(1).handle<number>((n, sink) => {sink.next(n); sink.error(new Error("stop"))})
            .doOnNext(n => seen.push(n)).toArray()).rejects.toThrow("stop");
        expect(seen).toEqual([1]);
    });
});

describe("lifecycle and discard boundaries", () => {
    it("releases the upstream even when the cancellation scheduler closes first", () => {
        const cancel = vi.fn();
        const scheduler = Schedulers.newSingle();
        const handle = Flux.from<number>({subscribe(s) {
            s.onSubscribe({request() {}, cancel});
        }}).cancelOn(scheduler).subscribe();
        handle.dispose();
        scheduler.dispose();
        expect(cancel).toHaveBeenCalledOnce();
    });

    it("cancels the upstream when a pending publishOn task is revoked", () => {
        const cancel = vi.fn(), failure = vi.fn();
        const scheduler = Schedulers.newSingle();
        const handle = Flux.from<number>({subscribe(s) {
            s.onSubscribe({request() {s.onNext(1)}, cancel});
        }}).publishOn(scheduler).subscribe(undefined, failure);
        scheduler.dispose();
        expect(cancel).toHaveBeenCalledOnce();
        expect(failure).toHaveBeenCalledOnce();
        expect(handle.isDisposed()).toBe(true);
    });

    it("settles a pending subscribeOn when its scheduler closes", async () => {
        const scheduler = Schedulers.newSingle();
        const pending = Flux.just(1).subscribeOn(scheduler).toArray();
        scheduler.dispose();
        await expect(pending).rejects.toThrow("subscribeOn scheduler was disposed");
        await expect(Flux.just(1).subscribeOn(scheduler).toArray()).rejects.toThrow("rejected");
    });
    it("passes the first request before a synchronous onBackpressureError source emits", async () => {
        const first = Flux.range(1, 3).onBackpressureError().next();
        expect(await first.cancelOn(Schedulers.immediate()).block()).toBe(1);
        expect(await first.cancelOn(Schedulers.micro()).block()).toBe(1);
        expect(await first.cancelOn(Schedulers.timeout()).block()).toBe(1);
        expect(await first.onTerminateDetach().block()).toBe(1);
    });
    class Item {
        constructor(readonly id: number) {}
    }

    it("releases filtered objects in registration order in both execution paths", async () => {
        const discarded: number[] = [];
        const sequence = Flux.just(new Item(1), new Item(2), new Item(3))
            .filter(value => value.id > 1)
            .mapNotNull(value => value.id === 2 ? null : value)
            .doOnDiscard(Item, value => {discarded.push(value.id); throw new Error("cleanup")})
            .doOnDiscard(Item, value => discarded.push(-value.id));
        expect(await sequence.toArray()).toEqual([new Item(3)]);
        for await (const value of sequence) expect(value.id).toBe(3);
        expect(discarded).toEqual([1, -1, 2, -2, 1, -1, 2, -2]);
        const item = new Item(4);
        await Mono.just(item).filter(() => false).doOnDiscard(Item, v => discarded.push(v.id)).block();
        expect(discarded[discarded.length - 1]).toBe(4);
    });

    it("cleans overwritten latest values and the still pending value on cancellation", () => {
        const discarded: number[] = [];
        let reader!: Subscription;
        Flux.just(new Item(1), new Item(2), new Item(3)).onBackpressureLatest()
            .doOnDiscard(Item, item => discarded.push(item.id))
            .subscribe({onSubscribe(s) {reader = s}, onNext() {}, onError(e) {throw e}, onComplete() {}});
        expect(discarded).toEqual([1, 2]);
        reader.cancel();
        expect(discarded).toEqual([1, 2, 3]);
    });

    it("detaches immediately and schedules upstream cancellation once", async () => {
        const cancel = vi.fn(), next = vi.fn();
        let producer!: Subscriber<number>;
        const handle = Flux.from<number>({subscribe(s) {
            producer = s;
            s.onSubscribe({request() {}, cancel});
        }}).cancelOn(Schedulers.micro()).onTerminateDetach().subscribe(next);
        handle.dispose();
        handle.dispose();
        producer.onNext(1);
        expect(next).not.toHaveBeenCalled();
        expect(cancel).not.toHaveBeenCalled();
        await Promise.resolve();
        expect(cancel).toHaveBeenCalledOnce();
    });

    it("schedules cancellation of an iterator even before the first pull", async () => {
        const tasks: Array<() => void> = [];
        const scheduler = Schedulers.fromExecutor(task => tasks.push(task));
        const cancelled = vi.fn();
        const iterator = new Flux<number>(signal => {
            signal.addEventListener("abort", cancelled);
            return [1];
        }).cancelOn(scheduler)[Symbol.asyncIterator]();
        await iterator.return?.();
        expect(cancelled).not.toHaveBeenCalled();
        expect(tasks).toHaveLength(1);
        tasks.shift()!();
        expect(cancelled).toHaveBeenCalledOnce();
        expect((await iterator.next()).done).toBe(true);
    });
});
