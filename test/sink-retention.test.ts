import {describe, expect, it, vi} from "vitest";
import {Flux, Sinks} from "@/index.js";
import type {Subscription} from "@/index.js";
import {AsyncQueue, Fifo} from "@/internal/async-queue.js";
import {EmitFailureHandlers, EmitResult, type ManySink} from "@/sinks/types.js";
import {SignalType} from "@/signal/signal-type.js";

const flush = () => new Promise<void>(resolve => queueMicrotask(resolve));

function probe<T>(sink: ManySink<T>, demand = 0) {
    const next: T[] = [];
    const errors: unknown[] = [];
    let completions = 0;
    let subscription!: Subscription;
    sink.asFlux().subscribe({
        onSubscribe(sub) {
            subscription = sub;
            if (demand) sub.request(demand);
        },
        onNext: value => next.push(value),
        onError: error => errors.push(error),
        onComplete: () => completions++
    });
    return {next, errors, get completions() {return completions;}, subscription};
}

describe("browser queue retention", () => {
    it("releases a consumed reference even with a long unread tail, including across compaction", () => {
        const queue = new Fifo<object | undefined>();
        const first = {};
        queue.push(first);
        queue.push(undefined);
        for (let i = 0; i < 4096; i++) queue.push({i});
        expect(queue.peek()).toBe(first);
        expect(queue.size).toBe(4098);
        expect(queue.poll()).toBe(first);
        expect((queue as unknown as {entries: unknown[]}).entries.includes(first)).toBe(false);
        expect(queue.poll()).toBeUndefined();
        for (let i = 0; i < 4096; i++) expect(queue.poll()).toEqual({i});
        expect(queue.size).toBe(0);
    });

    it("drops queued data on abort or return, but drains data before an ordinary error", async () => {
        const abort = new AbortController();
        const queue = new AsyncQueue<object>(abort.signal);
        queue.push({});
        abort.abort();
        expect(queue.size()).toBe(0);
        await expect(queue.next()).rejects.toThrow("cancelled");
        const stopped = new AsyncQueue<number>();
        stopped.push(1);
        stopped.push(2);
        stopped.complete();
        await stopped.return();
        expect(stopped.size()).toBe(0);
        await expect(stopped.next()).resolves.toMatchObject({done: true});
        const failed = new AsyncQueue<number>();
        failed.push(1);
        failed.error(new Error("boom"));
        await expect(failed.next()).resolves.toEqual({done: false, value: 1});
        await expect(failed.next()).rejects.toThrow("boom");
    });

    it("detaches a one-sink reader on early iterator return or abort and unregisters cancellation on completion", async () => {
        const sink = Sinks.one<number>();
        const controller = new AbortController();
        const remove = vi.spyOn(controller.signal, "removeEventListener");
        const open = () => (sink.asMono().iterate(controller.signal) as AsyncIterable<number>)[Symbol.asyncIterator]();
        const first = open();
        expect(sink.currentSubscriberCount()).toBe(1);
        await first.return!();
        expect(sink.currentSubscriberCount()).toBe(0);
        const second = open();
        sink.tryEmitValue(7);
        await expect(second.next()).resolves.toMatchObject({value: 7});
        expect(remove).toHaveBeenCalledTimes(2);
        controller.abort();
        const pending = Sinks.one<number>();
        (pending.asMono().iterate(controller.signal) as AsyncIterable<number>)[Symbol.asyncIterator]();
        expect(pending.currentSubscriberCount()).toBe(0);
    });

    it("delivers a single-result failure or empty completion even before a request", async () => {
        const error = new Error("failed");
        const failed = Sinks.one<number>(), empty = Sinks.empty<number>();
        const events: unknown[] = [];
        for (const sink of [failed, empty]) {
            sink.asMono().subscribe({
                onSubscribe() {}, onNext: v => events.push(v),
                onError: e => events.push(e), onComplete: () => events.push("complete")
            });
        }
        failed.tryEmitError(error);
        empty.tryEmitEmpty();
        await flush();
        expect(events).toEqual([error, "complete"]);
    });
});

describe("many sink demand and cancellation", () => {
    it.each(["onBackpressureBuffer", "onBackpressureError"] as const)("ends unicast %s permanently on cancellation", async policy => {
        const sink = Sinks.many().unicast()[policy]<number>();
        const one = probe(sink, 1);
        expect(sink.tryEmitNext(1)).toBe("OK");
        one.subscription.cancel();
        for (let i = 0; i < 1000; i++) expect(sink.tryEmitNext(i)).toBe("FAIL_CANCELLED");
        expect(sink.tryEmitComplete()).toBe("FAIL_CANCELLED");
        expect(sink.tryEmitError(new Error())).toBe("FAIL_CANCELLED");
        expect(sink.currentSubscriberCount()).toBe(0);
        await expect(sink.asFlux().toArray()).rejects.toThrow("only one");
        expect(one.next).toEqual([]);
    });

    it("unicast onBackpressureError never consumes demand twice within one browser turn", async () => {
        const sink = Sinks.many().unicast().onBackpressureError<number>();
        const one = probe(sink);
        expect(sink.tryEmitNext(0)).toBe("FAIL_OVERFLOW");
        one.subscription.request(1);
        expect([sink.tryEmitNext(1), sink.tryEmitNext(2)]).toEqual(["OK", "FAIL_OVERFLOW"]);
        expect(one.next).toEqual([]);
        await flush();
        expect(one.next).toEqual([1]);
        expect(sink.tryEmitNext(3)).toBe("FAIL_OVERFLOW");
        sink.tryEmitComplete();
        await flush();
        expect(one.completions).toBe(1);
    });

    it("directAllOrNothing checks everyone before reserving any demand", async () => {
        const sink = Sinks.many().multicast().directAllOrNothing<number>();
        const fast = probe(sink, 2), slow = probe(sink);
        expect(sink.tryEmitNext(0)).toBe("FAIL_OVERFLOW");
        slow.subscription.request(1);
        expect(sink.tryEmitNext(1)).toBe("OK");
        expect(sink.tryEmitNext(2)).toBe("FAIL_OVERFLOW");
        await flush();
        slow.subscription.cancel();
        expect(sink.tryEmitNext(3)).toBe("OK");
        sink.tryEmitComplete();
        await flush();
        expect(fast.next).toEqual([1, 3]);
        expect(slow.next).toEqual([1]);
        expect(slow.completions).toBe(0);
        expect(fast.completions).toBe(1);
    });

    it("best effort skips only listeners without demand and completes even with no demand", async () => {
        const sink = Sinks.many().multicast().directBestEffort<number>();
        const fast = probe(sink, 2), slow = probe(sink, 1);
        expect([sink.tryEmitNext(1), sink.tryEmitNext(2), sink.tryEmitNext(3)]).toEqual(["OK", "OK", "FAIL_OVERFLOW"]);
        slow.subscription.request(1);
        sink.tryEmitNext(4);
        sink.tryEmitComplete();
        await flush();
        expect(fast.next).toEqual([1, 2]);
        expect(slow.next).toEqual([1, 4]);
        expect(fast.completions).toBe(1);
        expect(slow.completions).toBe(1);
        const late = probe(sink);
        await flush();
        expect(late.completions).toBe(1);
    });

    it("keeps undefined payloads used by browser notification streams", async () => {
        const sink = Sinks.many().multicast().directBestEffort<void>();
        const result = sink.asFlux().take(2).toArray();
        sink.emitNext(undefined);
        sink.emitNext(undefined);
        expect(await result).toEqual([undefined, undefined]);
        expect(sink.currentSubscriberCount()).toBe(0);
    });

    it("delivers an invalid request as a single terminal error and releases its subscription", async () => {
        const sink = Sinks.many().replay().latestOrDefault(2);
        const one = probe(sink);
        one.subscription.request(0);
        one.subscription.request(1);
        sink.tryEmitComplete();
        await flush();
        expect(one.errors).toHaveLength(1);
        expect(one.errors[0]).toBeInstanceOf(RangeError);
        expect(one.next).toEqual([]);
        expect(one.completions).toBe(0);
        expect(sink.currentSubscriberCount()).toBe(0);
    });

    it("shares bounded replay history while preserving the original cursor of a slow subscriber", async () => {
        const sink = Sinks.many().replay().limit<number>(2);
        sink.emitNext(1);
        sink.emitNext(2);
        const slow = probe(sink);
        sink.emitNext(3);
        sink.emitNext(4);
        sink.emitComplete();
        expect(await sink.asFlux().collectList().block()).toEqual([3, 4]);
        slow.subscription.request(1);
        await flush();
        expect(slow.next).toEqual([1]);
        expect(slow.completions).toBe(0);
        slow.subscription.request(3);
        await flush();
        expect(slow.next).toEqual([1, 2, 3, 4]);
        expect(slow.completions).toBe(1);
    });

    it("does not copy a replay-all backlog into a new reader and propagates an ordered error", async () => {
        const sink = Sinks.many().replay().all<number>();
        for (let i = 0; i < 4096; i++) sink.tryEmitNext(i);
        const push = vi.spyOn(Fifo.prototype, "push");
        try {
            expect(await sink.asFlux().blockFirst()).toBe(0);
            expect(sink.currentSubscriberCount()).toBe(0);
            expect(push).not.toHaveBeenCalled();
        } finally {
            push.mockRestore();
        }
        const reader = probe(sink, Infinity);
        const failure = new Error("boom");
        sink.tryEmitError(failure);
        await vi.waitFor(() => expect(reader.errors).toEqual([failure]));
        expect(reader.next).toEqual(Array.from({length: 4096}, (_, i) => i));
        expect(reader.completions).toBe(0);
    });

    it("respects reentrant publication, termination and cancellation from inside onNext", async () => {
        const sink = Sinks.many().replay().latestOrDefault(1);
        const values: number[] = [];
        const done = vi.fn();
        const subscription = sink.asFlux().subscribe(value => {
            values.push(value);
            if (value === 1) {
                sink.emitNext(2);
                sink.emitNext(3);
                sink.emitComplete();
            } else subscription.dispose();
        }, undefined, done);
        await flush();
        expect(values).toEqual([1, 2]);
        expect(done).not.toHaveBeenCalled();
        expect(await sink.asFlux().toArray()).toEqual([3]);
    });

    it("supports individual pulls and early iterator return without an orphaned subscription", async () => {
        const sink = Sinks.many().multicast().directBestEffort<number>();
        const controller = new AbortController();
        const stream = sink.asFlux().iterate(controller.signal) as AsyncIterable<number>;
        const iterator = stream[Symbol.asyncIterator]();
        expect(sink.tryEmitNext(0)).toBe("FAIL_OVERFLOW");
        const first = iterator.next();
        expect(sink.tryEmitNext(1)).toBe("OK");
        expect(sink.tryEmitNext(2)).toBe("FAIL_OVERFLOW");
        expect(await first).toEqual({value: 1, done: false});
        await iterator.return!();
        expect(sink.currentSubscriberCount()).toBe(0);
        const pending = stream[Symbol.asyncIterator]().next();
        controller.abort();
        await expect(pending).resolves.toMatchObject({done: true});
        expect(sink.currentSubscriberCount()).toBe(0);
    });

    it("enforces the slowest multicast demand and drains shared backlog before completion", async () => {
        const sink = Sinks.many().multicast().onBackpressureBuffer<number>(8);
        const fast = probe(sink, Infinity), slow = probe(sink);
        for (let i = 1; i <= 8; i++) expect(sink.tryEmitNext(i)).toBe("OK");
        expect(sink.tryEmitNext(9)).toBe("FAIL_OVERFLOW");
        sink.tryEmitComplete();
        await flush();
        expect(fast.next).toEqual([]);
        slow.subscription.request(1);
        await flush();
        expect(fast.next).toEqual([1]);
        expect(slow.next).toEqual([1]);
        expect(fast.completions).toBe(0);
        slow.subscription.cancel();
        await flush();
        expect(fast.next).toEqual([1, 2, 3, 4, 5, 6, 7, 8]);
        expect(fast.completions).toBe(1);
    });

    it("convenience emit reports overflow to listeners and tolerates redundant termination", async () => {
        const sink = Sinks.many().multicast().onBackpressureBuffer<number>(1);
        const reader = probe(sink);
        sink.emitNext(1);
        sink.emitNext(2);
        sink.emitComplete();
        await flush();
        expect(reader.errors).toHaveLength(1);
        expect(reader.errors[0]).toMatchObject({reason: "FAIL_OVERFLOW"});
        expect(sink.tryEmitNext(3)).toBe("FAIL_TERMINATED");
    });

    it("bounds multicast warmup, stops after cancellation, and allows explicit reuse", async () => {
        expect(() => Sinks.many().multicast().onBackpressureBuffer(0)).toThrow(RangeError);
        const sink = Sinks.many().multicast().onBackpressureBuffer<number>();
        for (let i = 0; i < 256; i++) expect(sink.tryEmitNext(i)).toBe("OK");
        expect(sink.tryEmitNext(256)).toBe("FAIL_ZERO_SUBSCRIBER");
        expect(await sink.asFlux().blockFirst()).toBe(0);
        expect(sink.tryEmitNext(257)).toBe("OK");
        expect(await sink.asFlux().toArray()).toEqual([]);
        const cold = Sinks.many().multicast().onBackpressureBuffer<number>();
        probe(cold).subscription.cancel();
        expect(cold.tryEmitNext(1)).toBe("FAIL_CANCELLED");
        expect(cold.tryEmitComplete()).toBe("OK");
        const rounded = Sinks.many().multicast().onBackpressureBuffer<number>(2);
        for (let i = 0; i < 8; i++) expect(rounded.tryEmitNext(i)).toBe("OK");
        expect(rounded.tryEmitNext(8)).toBe("FAIL_ZERO_SUBSCRIBER");
        const large = Sinks.many().multicast().onBackpressureBuffer<number>(10_000_001);
        expect(large).toMatchObject({capacity: 10_000_001, pending: undefined});
        const reusable = Sinks.many().multicast().onBackpressureBuffer<number>(2, false);
        probe(reusable).subscription.cancel();
        reusable.tryEmitNext(3);
        expect(await reusable.asFlux().blockFirst()).toBe(3);
    });

    it("replenishes only consumed upstream credit and cancels the bridge when its last listener leaves", async () => {
        const sink = Sinks.unsafe().manyWithUpstream().multicastOnBackpressureBuffer<number>(2);
        const cancel = vi.fn();
        const requests: number[] = [];
        let current = 0;
        sink.subscribeTo(Flux.from<number>({subscribe(sub) {
            sub.onSubscribe({request(n) {
                requests.push(n);
                for (let i = 0; i < n; i++) sub.onNext(++current);
            }, cancel});
        }}));
        expect(requests).toEqual([2]);
        const reader = probe(sink, 1);
        await flush();
        expect(reader.next).toEqual([1]);
        expect(requests).toEqual([2, 1]);
        reader.subscription.cancel();
        expect(cancel).toHaveBeenCalledTimes(1);
    });

    it("expires the busy-loop deadline from handler creation even for error signals", () => {
        vi.useFakeTimers();
        try {
            const handler = EmitFailureHandlers.busyLooping(20);
            expect(handler(SignalType.ERROR, EmitResult.FAIL_NON_SERIALIZED)).toBe(true);
            vi.advanceTimersByTime(20);
            expect(handler(SignalType.NEXT, EmitResult.FAIL_NON_SERIALIZED)).toBe(false);
        } finally {
            vi.useRealTimers();
        }
    });
});
