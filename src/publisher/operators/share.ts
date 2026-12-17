/**
 * @packageDocumentation
 * Ref-counted multicast with a bounded shared prefetch window.
 */
import {Context} from "@/context/context.js";
import {addCap, normalizeRequest, UNBOUNDED_DEMAND} from "@/core/demand.js";
import {Flux} from "@/publisher/flux.js";
import {subscriberContext} from "@/publisher/operators/lift.js";
import type {CoreSubscriber} from "@/subscription/core-subscriber.js";
import type {Subscriber} from "@/subscription/subscriber.js";
import type {Subscription} from "@/subscription/subscription.js";

/** Request in batches so an asynchronous or remote publisher need not round-trip per value. */
const PREFETCH = 256;

/** A broken listener must not interrupt delivery or cleanup for the other readers. */
function reportSubscriberFailure(error: unknown): void {
    if (typeof globalThis.reportError === "function") globalThis.reportError(error);
    else console.error(error);
}

/** The first subscriber connects. The last cancellation or terminal signal retires this connection. */
export function shareFlux<T>(source: Flux<T>): Flux<T> {
    let current: Connection<T> | undefined;
    return Flux.from<T>({
        /** Attach to the current connection or start a fresh one. */
        subscribe(subscriber) {
            const connection = current ??= new Connection<T>(() => {current = undefined});
            connection.add(subscriber, source);
        }
    });
}

/** Per-reader credit. Values are retained once by the connection, never once per reader. */
class Reader<T> implements Subscription {
    /** Credits still available on this reader. */
    public credit = 0;

    /** Binds a downstream until its first terminal event or cancellation. */
    public constructor(public actual: Subscriber<T> | undefined, private connection: Connection<T> | undefined) {}

    /** Invalid demand fails only this reader. */
    public request(n: number): void {
        if (!this.connection) return;
        try {
            this.credit = addCap(this.credit, normalizeRequest(n));
        } catch (error) {
            const actual = this.actual;
            this.cancel();
            actual?.onError(error);
            return;
        }
        this.connection.drain();
    }

    /** Unlinks before invoking the source or any reader callback. */
    public detach(): Subscriber<T> | undefined {
        const actual = this.actual;
        this.connection = this.actual = undefined;
        return actual;
    }

    /** Removes this reader from the active cohort once. */
    public cancel(): void {
        const connection = this.connection;
        this.detach();
        connection?.remove(this);
    }
}

/** A single connection. Subscriber arrays change only on join and leave. */
class Connection<T> implements CoreSubscriber<T> {
    /** Copy-on-write protects the current delivery against reentrant subscribe and cancel. */
    private readers: Reader<T>[] = [];
    /** Active upstream or undefined before its handshake. */
    private upstream: Subscription | undefined;
    /** Whether the first reader already initiated subscription. */
    private started = false;
    /** A retired connection ignores even a late upstream handshake. */
    private retired = false;
    /** True once a terminal signal has been received. */
    private done = false;
    /** Terminal error, if any, including undefined. */
    private failure: {error: unknown} | undefined;
    /** Protects synchronous requests and downstream callbacks from recursion. */
    private draining = false;
    /** Bounded ring of prefetched values shared by all readers. */
    private readonly queue: (T | undefined)[] = [];
    /** First occupied ring slot. */
    private head = 0;
    /** Number of occupied slots. */
    private size = 0;
    /** Replenish after draining three quarters of the requested batch. */
    private consumed = 0;

    /** Releases the session pointer before closing callbacks can subscribe again. */
    public constructor(private retire: (() => void) | undefined) {}

    /** Joins before connecting so the first subscriber cannot miss a synchronous emission. */
    public add(subscriber: Subscriber<T>, source: Flux<T>): void {
        const reader = new Reader(subscriber, this);
        this.readers = [...this.readers, reader];
        try {
            subscriber.onSubscribe(reader);
        } catch (error) {
            reader.cancel();
            throw error;
        }
        if (!this.started && !this.retired) {
            this.started = true;
            try {
                source.subscribe(this);
            } catch (error) {
                this.onError(error);
            }
        }
    }

    /** A slow reader leaving can release queued values for the remaining readers. */
    public remove(reader: Reader<T>): void {
        this.readers = this.readers.filter(candidate => candidate !== reader);
        if (this.readers.length) {
            this.drain();
        } else if (!this.retired) {
            const upstream = this.upstream;
            this.close();
            if (!this.done) upstream?.cancel();
        }
    }

    /** Combines the context visible at connection time. */
    public currentContext(): Context {
        let context = Context.empty();
        for (const reader of this.readers) context = context.putAll(subscriberContext(reader.actual!).readOnly());
        return context;
    }

    /** Starts with a finite request, including for callback subscribers. */
    public onSubscribe(subscription: Subscription): void {
        if (this.retired || this.upstream || this.done) {
            subscription.cancel();
            return;
        }
        this.upstream = subscription;
        subscription.request(PREFETCH);
    }

    /** Adds one item to the shared ring and attempts delivery. */
    public onNext(value: T): void {
        if (this.retired || this.done) return;
        if (this.size === PREFETCH) {
            const upstream = this.upstream;
            this.queue.length = this.size = 0;
            this.onError(new RangeError("share upstream exceeded prefetch"));
            upstream?.cancel();
            return;
        }
        this.queue[(this.head + this.size++) % PREFETCH] = value;
        this.drain();
    }

    /** Errors are never gated by a reader that has no credit. */
    public onError(error: unknown): void {
        if (this.retired || this.done) return;
        this.failure = {error};
        this.onComplete();
    }

    /** Buffered values precede successful completion. */
    public onComplete(): void {
        if (this.retired || this.done) return;
        this.done = true;
        this.upstream = undefined;
        this.drain();
    }

    /** Drains in lockstep. No reader receives signals before its request. */
    public drain(): void {
        if (this.retired || this.draining) return;
        this.draining = true;
        try {
            while (this.size && !this.failure) {
                const readers = this.readers;
                for (const reader of readers) if (!reader.credit) return;
                const value = this.queue[this.head] as T;
                this.queue[this.head] = undefined;
                this.head = (this.head + 1) % PREFETCH;
                this.size--;
                for (const reader of readers) {
                    if (reader.credit !== UNBOUNDED_DEMAND) reader.credit--;
                    const actual = reader.actual;
                    try {
                        actual?.onNext(value);
                    } catch (error) {
                        reader.cancel();
                        try {
                            actual?.onError(error);
                        } catch (failure) {
                            reportSubscriberFailure(failure);
                        }
                    }
                }
                if (this.retired) return;
                if (++this.consumed === PREFETCH * 3 / 4) {
                    const request = this.consumed;
                    this.consumed = 0;
                    this.upstream?.request(request);
                }
            }
            if (this.done) {
                const readers = this.readers;
                const failure = this.failure;
                this.close();
                for (const reader of readers) {
                    const actual = reader.detach();
                    try {
                        if (failure) actual?.onError(failure.error);
                        else actual?.onComplete();
                    } catch (error) {
                        reportSubscriberFailure(error);
                    }
                }
            }
        } finally {
            this.draining = false;
        }
    }

    /** Clears all references even if the cancelled upstream retains this subscriber. */
    private close(): void {
        this.retired = true;
        this.readers = [];
        this.queue.length = this.size = 0;
        this.upstream = this.failure = undefined;
        this.retire?.();
        this.retire = undefined;
    }
}
