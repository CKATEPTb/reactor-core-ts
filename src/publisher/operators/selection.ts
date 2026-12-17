/**
 * @packageDocumentation
 * Flux, Mono and operator implementation modules.
 */
import {Context} from "@/context/context.js";
import {normalizeRequest} from "@/core/demand.js";
import {deepEqual, snapshotDeep} from "@/internal/deep-value.js";
import {ITERATION_DEMAND_HINT, iterationDemandHint} from "@/internal/iteration-demand.js";
import {
    type AnyIterable,
    isAsyncIterable,
    toAsyncIterator
} from "@/internal/iterable.js";
import {defaultIfEmptyIterable, takeUntilIterable, takeWhileIterable} from "@/internal/iterable-transform.js";
import {fuseLocalFilter} from "@/publisher/operators/fusion.js";
import {Flux} from "@/publisher/flux.js";
import {identity} from "@/publisher/helpers.js";
import {liftFlux, liftTake, subscriberContext} from "@/publisher/operators/lift.js";
import type {PublisherInput} from "@/publisher/types.js";
import type {CoreSubscriber} from "@/subscription/core-subscriber.js";
import type {Subscriber} from "@/subscription/subscriber.js";
import type {Subscription} from "@/subscription/subscription.js";

declare module "@/publisher/flux.js" {
    /** Selection and filtering operators added to Flux. */
    interface Flux<T> {
        /** Emits at most the first `n` source values. */
        take(n: number): Flux<T>;

        /** Emits values while the predicate returns true, then cancels upstream. */
        takeWhile(predicate: (value: T) => boolean): Flux<T>;

        /** Emits values until the predicate returns true, including the matching value. */
        takeUntil(predicate: (value: T) => boolean): Flux<T>;

        /** Drops the first `n` source values. */
        skip(n: number): Flux<T>;

        /** Drops values while the predicate returns true, then relays the rest. */
        skipWhile(predicate: (value: T) => boolean): Flux<T>;

        /** Emits only the first value for each selected key. */
        distinct<K = T>(keySelector?: (value: T) => K): Flux<T>;

        /** Drops adjacent values whose selected key is equal to the previous key. */
        distinctUntilChanged<K = T>(keySelector?: (value: T) => K): Flux<T>;

        /**
         * Drops adjacent values with equal nested state. Snapshots arrays, enumerable properties of ordinary objects,
         * and local `Date`, `RegExp`, `Map` and `Set` values; other object types retain identity comparison.
         */
        distinctUntilChangedDeep<K = T>(keySelector?: (value: T) => K): Flux<T>;

        /** Emits `defaultValue` when the source completes without values. */
        defaultIfEmpty(defaultValue: T): Flux<T>;

        /** Switches to `alternate` when the source completes without values. */
        switchIfEmpty(alternate: PublisherInput<T>): Flux<T>;
    }
}

Flux.prototype.take = function take<T>(this: Flux<T>, n: number): Flux<T> {
    if (!Number.isInteger(n) || n < 0) {
        throw new RangeError("take expects a non-negative integer");
    }
    if (n === 0) {
        return Flux.empty<T>();
    }
    const source = this;
    return liftTake(source, (signal, context) => {
        const controller = new AbortController();
        const abort = () => controller.abort(signal.reason);
        signal.addEventListener("abort", abort, {once: true});
        let values: AnyIterable<T>;
        try {
            values = source.iterate(controller.signal, context);
        } catch (error) {
            signal.removeEventListener("abort", abort);
            throw error;
        }
        if (!isAsyncIterable<T>(values)) {
            return (function* () {
                let remaining = n;
                try {
                    for (const value of values) {
                        yield value;
                        remaining -= 1;
                        if (remaining === 0) {
                            controller.abort();
                            return;
                        }
                    }
                } finally {
                    signal.removeEventListener("abort", abort);
                    if (signal.aborted && !controller.signal.aborted) {
                        controller.abort(signal.reason);
                    }
                }
            })();
        }
        return (async function* () {
            const iterator = toAsyncIterator(values);
            let remaining = n;
            let cancelledSource = false;
            try {
                while (!signal.aborted) {
                    const result = await iterator.next();
                    if (result.done) {
                        return;
                    }
                    yield result.value;
                    remaining -= 1;
                    if (remaining === 0) {
                        cancelledSource = true;
                        controller.abort();
                        return;
                    }
                }
            } finally {
                signal.removeEventListener("abort", abort);
                if (signal.aborted && !controller.signal.aborted) {
                    controller.abort(signal.reason);
                }
                if (cancelledSource || signal.aborted) {
                    await iterator.return?.();
                }
            }
        })();
    }, n);
};

Flux.prototype.takeWhile = function takeWhile<T>(this: Flux<T>, predicate: (value: T) => boolean): Flux<T> {
    const source = this;
    return new Flux((signal, context) => takeWhileIterable(source.iterate(signal, context), predicate));
};

Flux.prototype.takeUntil = function takeUntil<T>(this: Flux<T>, predicate: (value: T) => boolean): Flux<T> {
    const source = this;
    return new Flux((signal, context) => takeUntilIterable(source.iterate(signal, context), predicate));
};

Flux.prototype.skip = function skip<T>(this: Flux<T>, n: number): Flux<T> {
    if (!Number.isInteger(n) || n < 0) {
        throw new RangeError("skip expects a non-negative integer");
    }
    if (n === 0) {
        return this;
    }
    return fuseLocalFilter(this, () => {
        let remaining = n;
        return () => {
            if (remaining === 0) return true;
            remaining--;
            return false;
        };
    });
};

Flux.prototype.skipWhile = function skipWhile<T>(this: Flux<T>, predicate: (value: T) => boolean): Flux<T> {
    return fuseLocalFilter(this, () => {
        let open = false;
        return value => open ||= !predicate(value);
    });
};

Flux.prototype.distinct = function distinct<T, K = T>(
    this: Flux<T>,
    keySelector: (value: T) => K = identity as (value: T) => K
): Flux<T> {
    return fuseLocalFilter(this, () => {
        const seen = new Set<K>();
        return value => {
            const key = keySelector(value);
            if (seen.has(key)) return false;
            seen.add(key);
            return true;
        };
    });
};

Flux.prototype.distinctUntilChanged = function distinctUntilChanged<T, K = T>(
    this: Flux<T>,
    keySelector: (value: T) => K = identity as (value: T) => K
): Flux<T> {
    return adjacentChanges(this, keySelector, Object.is, identity);
};

Flux.prototype.distinctUntilChangedDeep = function distinctUntilChangedDeep<T, K = T>(
    this: Flux<T>,
    keySelector: (value: T) => K = identity as (value: T) => K
): Flux<T> {
    return adjacentChanges(this, keySelector, deepEqual, snapshotDeep);
};

/** Snapshot only accepted keys, separately for each subscription. */
function adjacentChanges<T, K>(
    source: Flux<T>, select: (value: T) => K,
    equals: (previous: unknown, key: K) => boolean, snapshot: (key: K) => unknown
): Flux<T> {
    return fuseLocalFilter(source, () => {
        let previous: unknown;
        let first = true;
        return value => {
            const key = select(value);
            if (!first && equals(previous, key)) return false;
            previous = snapshot(key);
            first = false;
            return true;
        };
    });
}

Flux.prototype.defaultIfEmpty = function defaultIfEmpty<T>(this: Flux<T>, defaultValue: T): Flux<T> {
    const source = this;
    return liftFlux(source,
        (signal, context) => defaultIfEmptyIterable(source.iterate(signal, context), defaultValue),
        actual => new DefaultIfEmptySubscriber(actual, defaultValue)
    );
};

/** Forwards each request unchanged and gates the fallback on outstanding demand. */
class DefaultIfEmptySubscriber<T> implements CoreSubscriber<T>, Subscription {
    /** Undefined before the handshake, null while the fallback awaits credit. */
    private upstream: Subscription | null | undefined;
    /** Whether any value has already been delivered. */
    private seen = false;
    /** One request is enough for the fallback when the source has never emitted. */
    private requested = false;

    /** Stores the downstream and fallback until a source value or termination. */
    public constructor(private actual: Subscriber<T> | undefined, private fallback: T | undefined) {}

    /** Preserves contextual reads upstream. */
    public currentContext(): Context {
        return this.actual ? subscriberContext(this.actual) : Context.empty();
    }

    /** Propagates known terminal batches through the selection operator. */
    public [ITERATION_DEMAND_HINT](): number | undefined {
        return iterationDemandHint(this.actual);
    }

    /** Relays the first subscription and cancels duplicates. */
    public onSubscribe(subscription: Subscription): void {
        if (!this.actual || this.upstream !== undefined) {
            subscription.cancel();
            return;
        }
        this.upstream = subscription;
        try {
            this.actual.onSubscribe(this);
        } catch (error) {
            this.cancel();
            throw error;
        }
    }

    /** A real value excludes the fallback and releases it immediately. */
    public onNext(value: T): void {
        if (this.upstream) {
            this.seen = true;
            this.fallback = undefined;
            this.actual?.onNext(value);
        }
    }

    /** Delivers failure without replacing it with the fallback. */
    public onError(error: unknown): void {
        if (this.upstream === null) {
            return;
        }
        this.fail(error);
    }

    /** Detaches a failed subscription, even if an empty source has already closed. */
    private fail(error: unknown): void {
        const actual = this.actual;
        this.actual = this.upstream = this.fallback = undefined;
        actual?.onError(error);
    }

    /** Emits a fallback only for an empty source and only when demand exists. */
    public onComplete(): void {
        this.upstream = null;
        if (!this.seen) {
            if (!this.requested || !this.actual) {
                return;
            }
            this.seen = true;
            const value = this.fallback as T;
            this.fallback = undefined;
            try {
                this.actual.onNext(value);
            } catch (error) {
                this.fail(error);
                return;
            }
        }
        const actual = this.actual;
        this.actual = undefined;
        actual?.onComplete();
    }

    /** Preserves the whole downstream batch across the operator. */
    public request(n: number): void {
        if (!this.actual) {
            return;
        }
        if (this.upstream) {
            this.requested = true;
            this.upstream.request(n);
        } else if (!this.seen) {
            try {
                normalizeRequest(n);
            } catch (error) {
                this.fail(error);
                return;
            }
            this.requested = true;
            this.onComplete();
        }
    }

    /** Cancels an active upstream or clears the waiting fallback. */
    public cancel(): void {
        const upstream = this.upstream;
        this.actual = this.upstream = this.fallback = undefined;
        upstream?.cancel();
    }
}

Flux.prototype.switchIfEmpty = function switchIfEmpty<T>(this: Flux<T>, alternate: PublisherInput<T>): Flux<T> {
    const source = this;
    return new Flux(async function* (signal, context) {
        let empty = true;
        for await (const value of source.iterate(signal, context)) {
            empty = false;
            yield value;
        }
        if (empty) {
            for await (const value of Flux.from(alternate).iterate(signal, context)) {
                yield value;
            }
        }
    });
};
