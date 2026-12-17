import {describe, expect, it, vi} from "vitest";
import {Context, Flux, Mono} from "@/index.js";
import type {Subscriber, Subscription} from "@/index.js";
import type {CoreSubscriber} from "@/subscription/core-subscriber.js";

describe("synchronous operator fusion", () => {
    it("respects cancellation between an adjacent mapper and predicate", () => {
        let demand!: Subscription;
        const predicate = vi.fn(() => true);
        const unexpected = vi.fn();
        Flux.just(1).map(n => {demand.cancel(); return n}).filter(predicate)
            .subscribe({onSubscribe(s) {demand = s; s.request(1)},
                onNext: unexpected, onError: unexpected, onComplete: unexpected});
        expect(predicate).not.toHaveBeenCalled();
        expect(unexpected).not.toHaveBeenCalled();
    });

    it("keeps all selection state local across forks, concurrent cursors and resubscription", async () => {
        const values = Flux.just(-2, -1, 0, 0, 1, 2, 1, 2)
            .skip(1).skipWhile(n => n < 0).distinctUntilChanged().map(x => x + 1);
        expect(await values.toArray()).toEqual([1, 2, 3, 2, 3]);
        const distinct = values.distinct();
        const left = distinct[Symbol.asyncIterator](), right = distinct[Symbol.asyncIterator]();
        expect((await left.next()).value).toBe(1);
        expect((await left.next()).value).toBe(2);
        expect((await right.next()).value).toBe(1);
        await left.return?.();
        expect((await right.next()).value).toBe(2);
        await right.return?.();
        expect(await distinct.toArray()).toEqual([1, 2, 3]);
        expect(await distinct.skip(2).toArray()).toEqual([3]);
        expect(await values.toArray()).toEqual([1, 2, 3, 2, 3]);
    });

    it("replenishes finite demand for each skipped or duplicate item and reports discarded objects", () => {
        class Row { constructor(readonly value: number) {} }
        const discarded: number[] = [];
        const seen: number[] = [];
        let demand!: Subscription;
        const done = vi.fn();
        Flux.just(-1, 0, 0, 1, 1, 2).map(n => new Row(n)).skip(1)
            .distinctUntilChanged(row => row.value).doOnDiscard(Row, row => discarded.push(row.value))
            .subscribe({onSubscribe(s) {demand = s}, onNext: row => seen.push(row.value),
                onComplete: done, onError(e) {throw e}});
        demand.request(2);
        expect(seen).toEqual([0, 1]);
        expect(discarded).toEqual([-1, 0]);
        demand.request(1);
        expect(seen).toEqual([0, 1, 2]);
        expect(discarded).toEqual([-1, 0, 1]);
        expect(done).toHaveBeenCalledOnce();
    });

    it("preserves explicit undefined, rejection, empty and promised values in scalar terminals", async () => {
        const next = vi.fn();
        expect(await Mono.empty<number>().map(next).toArray()).toEqual([]);
        expect(await Flux.just(1).map(() => undefined).toArray()).toEqual([undefined]);
        expect(await Mono.just(1).map(() => undefined).toArray()).toEqual([undefined]);
        expect(await Flux.just(1).skip(1).doOnNext(next).toPromise()).toBeUndefined();
        expect(next).not.toHaveBeenCalled();
        const error = Error("terminal");
        await expect(Flux.just(1).map(() => {throw error}).toPromise()).rejects.toBe(error);
        const promise = Promise.resolve(4);
        expect((await Mono.just(promise).map(v => v).toArray())[0]).toBe(promise);
        expect(await Flux.just(promise).toPromise()).toBe(4);
    });

    it("assembles and drains 30,000 stages without recursive subscribe, request or next", async () => {
        let source = Flux.just(1);
        for (let i = 0; i < 10_000; i++) {
            source = source.map(n => n + 1).filter(n => n > 0).doOnNext(() => {});
        }
        expect(await source.toArray()).toEqual([10_001]);
        const direct: number[] = [];
        source.subscribe(v => direct.push(v));
        expect(direct).toEqual([10_001]);
        const values = [];
        for await (const value of source) values.push(value);
        expect(values).toEqual([10_001]);
    });

    it("preserves Mono type, laziness, cardinality and isolated branches before and after compilation", async () => {
        const next = vi.fn();
        let base = Mono.just(2).doOnNext(next);
        for (let i = 0; i < 3_000; i++) base = base.map(x => x + 1);
        const first = base.filter(() => false);
        const second = base.map(x => x * 2);
        expect(next).not.toHaveBeenCalled();
        expect(await first.block()).toBeUndefined();
        expect(await base.block()).toBe(3002);
        expect(second).toBeInstanceOf(Mono);
        expect(await second.block()).toBe(6004);
        expect(await base.map(String).block()).toBe("3002");
        expect(next).toHaveBeenCalledTimes(4);
    });

    it("preserves context, callback order and bounded compensation across multiple filters", () => {
        const log: string[] = [];
        let credit!: Subscription;
        const values: string[] = [];
        Flux.from<number>({
            subscribe(subscriber) {
                expect((subscriber as CoreSubscriber<number>).currentContext?.().get("key")).toBe("value");
                let i = 0;
                subscriber.onSubscribe({
                    request(n) {
                        log.push("r" + n);
                        for (let j = 0; j < n; j++) subscriber.onNext(++i);
                    },
                    cancel() {log.push("cancel")}
                });
            }
        }).map(x => x * 2)
            .filter(x => x !== 2)
            .doOnNext(n => log.push("s" + n))
            .filter(n => n !== 4)
            .map(String)
            .contextWrite(Context.of("key", "value"))
            .subscribe({onSubscribe(s) {credit = s}, onNext: v => values.push(v), onError: e => {throw e}, onComplete() {}});
        expect(log).toEqual([]);
        credit.request(2);
        credit.cancel();
        expect(values).toEqual(["6", "8"]);
        expect(log).toEqual(["r2", "s4", "r2", "s6", "s8", "cancel"]);
    });

    it("does not fuse across observable request boundaries", () => {
        const requests: number[] = [];
        const seen: number[] = [];
        Flux.range(0, 10).map(x => x + 1).filter(x => x % 2 === 0)
            .doOnRequest(n => requests.push(n))
            .filter(x => x >= 4).map(n => n * 3).take(2)
            .subscribe(value => seen.push(value));
        expect(seen).toEqual([12, 18]);
        expect(requests).toEqual([2, 1]);
    });

    it("stops in the current element when the callback cancels", () => {
        const observed = vi.fn();
        let sub!: Subscription;
        Flux.range(0, 5).map(x => x).doOnNext(() => sub.cancel()).filter(observed).map(observed)
            .subscribe({onSubscribe(s) {sub = s; s.request(1)}, onNext: observed, onError: observed, onComplete: observed});
        expect(observed).not.toHaveBeenCalled();
    });

    it("cancels the upstream on mapper failure and closes explicit async iterators", async () => {
        const closed = vi.fn();
        const source = new Flux(async function* () {
            try { yield 1; yield 2; } finally {closed()}
        }).filter(() => true).map(n => n + 1).doOnNext(() => {throw new Error("observer")});
        await expect(source.toArray()).rejects.toThrow("observer");
        await expect(source[Symbol.asyncIterator]().next()).rejects.toThrow("observer");
        expect(closed).toHaveBeenCalledTimes(2);
    });

    it("preserves explicit browser state resets while mapNotNull intentionally filters them", async () => {
        expect(await Flux.just(1, 2).map(n => n === 1 ? null : n).toArray()).toEqual([null, 2]);
        expect(await Mono.just(1).map(() => null).block()).toBeNull();
        expect(await Flux.just(1, 2).map(n => n === 1 ? undefined : n).toArray()).toEqual([undefined, 2]);
        expect(await Mono.just(1).mapNotNull(() => undefined).toArray()).toEqual([]);
        expect(await Flux.just(1, 2).mapNotNull(n => n === 1 ? null : n).toArray()).toEqual([2]);
    });

    it("continues after a failed stage with its own input and compensates bounded demand", async () => {
        const failures: unknown[] = [];
        const source = Flux.range(1, 6).map(n => n * 2)
            .filter(n => {if (n === 4) throw Error("predicate"); return true})
            .map(n => {if (n === 6) throw Error("mapper"); return n + 1});
        const recovered = source.onErrorContinue((_, value) => failures.push(value));
        expect(await recovered.take(2).toArray()).toEqual([3, 9]);
        expect(failures).toEqual([4, 6]);
        const values = [];
        for await (const value of recovered) values.push(value);
        expect(values).toEqual([3, 9, 11, 13]);
        expect(failures).toEqual([4, 6, 4, 6]);
        await expect(source.toArray()).rejects.toThrow("predicate");
        await expect(source.onErrorStop().onErrorContinue(() => {}).toArray()).rejects.toThrow("predicate");
    });

    it("does not suppress upstream terminal errors or errors thrown by a recovery callback", async () => {
        const handler = vi.fn();
        await expect(Flux.error(new Error("source")).onErrorContinue(handler).toArray()).rejects.toThrow("source");
        expect(handler).not.toHaveBeenCalled();
        await expect(Flux.just(1).map(() => {throw Error("mapper")})
            .onErrorContinue(() => {throw Error("callback")}).toArray()).rejects.toThrow("callback");
        await expect(Mono.just(1).map(() => {throw Error("mapper")}).onErrorContinue(handler).block()).resolves.toBeUndefined();
        expect(handler).toHaveBeenCalledWith(expect.any(Error), 1);
    });

    it("keeps an asynchronous iterator lazy and closes it on early return", async () => {
        const log: number[] = [];
        const values: string[] = [];
        const closed = vi.fn();
        const input = new Flux(async function* () {
            try {yield 1; yield 2; yield 3} finally {closed()}
        });
        for await (const value of input.map(v => v + 1).doOnNext(n => log.push(n)).filter(n => n > 2).map(String)) {
            values.push(value);
            break;
        }
        expect(values).toEqual(["3"]);
        expect(log).toEqual([2, 3]);
        expect(closed).toHaveBeenCalledOnce();
    });
});

describe("terminal subscriptions", () => {
    it("sends a known failure after the handshake without waiting for credit", async () => {
        const failure = new Error("broken");
        for (const error of [Flux.error(failure), Mono.error(() => {throw failure})]) {
            const signals: unknown[] = [];
            error.map(() => 1).subscribe({
                onSubscribe() {signals.push("subscribe")}, onError(e) {signals.push(e)},
                onNext() {throw Error("unexpected value")}, onComplete() {throw Error("unexpected completion")}
            });
            expect(signals).toEqual(["subscribe", failure]);
            await expect(error[Symbol.asyncIterator]().next()).rejects.toBe(failure);
        }
    });

    it("disposes handles on termination and rejects a late onSubscribe after cancellation", () => {
        expect(Flux.just(1).map(n => n).subscribe().isDisposed()).toBe(true);
        expect(Mono.error(new Error()).subscribe(undefined, () => {}).isDisposed()).toBe(true);
        let upstream!: Subscriber<number>;
        const onNext = vi.fn(), request = vi.fn(), cancel = vi.fn();
        const handle = Flux.from<number>({subscribe(subscriber) {upstream = subscriber}}).subscribe(onNext);
        handle.dispose();
        upstream.onSubscribe({request, cancel});
        upstream.onNext(1);
        handle.dispose();
        expect(cancel).toHaveBeenCalledOnce();
        expect(request).not.toHaveBeenCalled();
        expect(onNext).not.toHaveBeenCalled();
    });
});
