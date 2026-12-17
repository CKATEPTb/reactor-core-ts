/**
 * @packageDocumentation
 * Reactor lifecycle, context, logging and browser backpressure compatibility operators.
 */
import {Context} from "@/context/context.js";
import {ContextView} from "@/context/context-view.js";
import {UNBOUNDED_DEMAND} from "@/core/demand.js";
import type {Disposable} from "@/core/types.js";
import {Flux} from "@/publisher/flux.js";
import {EMPTY_ITERABLE} from "@/internal/iterable.js";
import {withDiscard} from "@/internal/discard.js";
import {consumePublisher, drainPublisher} from "@/internal/publisher-terminal.js";
import {scheduleDelay} from "@/publisher/helpers.js";
import {liftOneToOne, subscriberContext} from "@/publisher/operators/lift.js";
import {shareFlux} from "@/publisher/operators/share.js";
import {detachFlux} from "@/publisher/operators/detach.js";
import {CONTINUE_ON_ERROR} from "@/publisher/operators/fusion.js";
import {limitRateFlux} from "@/publisher/operators/limit-rate.js";
import {applyBackpressure, bufferPolicy, type BufferOverflowStrategy} from "@/publisher/operators/backpressure.js";
import type {PublisherInput} from "@/publisher/types.js";
import {toMillis} from "@/schedulers/duration.js";
import {Schedulers} from "@/schedulers/schedulers.js";
import type {DurationInput, Scheduler} from "@/schedulers/types.js";
import {Signal} from "@/signal/signal.js";
import type {Subscription} from "@/subscription/subscription.js";

/** Listener shape accepted by the lightweight `tap` compatibility operator. */
export interface FluxTapListener<T> {
    /** Invoked for each next value. */
    onNext?(value: T): void;

    /** Invoked when the sequence fails. */
    onError?(error: unknown): void;

    /** Invoked when the sequence completes. */
    onComplete?(): void;

    /** Invoked when the sequence is cancelled. */
    onCancel?(): void;

    /** Invoked for materialized next, error and complete signals. */
    onSignal?(signal: Signal<T>): void;
}

declare module "@/publisher/flux.js" {
    /** Lifecycle, context and browser backpressure compatibility operators added to Flux. */
    interface Flux<T> {
        /** Shares a live subscription and replays values and the terminal signal until their individual TTLs expire. */
        cache(ttl?: DurationInput, scheduler?: Scheduler): Flux<T>;

        /** Schedules cancellation on the provided scheduler when supported by the source. */
        cancelOn(scheduler: Scheduler): Flux<T>;

        /** Adds an assembly checkpoint marker. Browser implementation keeps the source unchanged. */
        checkpoint(description?: string, forceStackTrace?: boolean): Flux<T>;

        /** Captures ambient context when an integration provides it. Browser implementation keeps the source unchanged. */
        contextCapture(): Flux<T>;

        /** Writes subscriber context for upstream operators. */
        contextWrite(context: ContextView | Context | ((context: Context) => Context)): Flux<T>;

        /** Delays subscribing to the source. */
        delaySequence(delay: DurationInput, scheduler?: Scheduler): Flux<T>;

        /** Delays subscribing to the source by time or until another publisher signals. */
        delaySubscription(delay: DurationInput | PublisherInput<unknown>, scheduler?: Scheduler): Flux<T>;

        /** Delays each value until the trigger publisher derived from that value completes. */
        delayUntil(triggerProvider: (value: T) => PublisherInput<unknown>): Flux<T>;

        /** Invokes a callback after successful or failed termination. */
        doAfterTerminate(callback: () => void): Flux<T>;

        /** Invokes a callback before source iteration starts. */
        doFirst(callback: () => void): Flux<T>;

        /** Invokes a callback when the subscription is cancelled. */
        doOnCancel(callback: () => void): Flux<T>;

        /** Runs typed cleanup for values discarded by supported upstream operators. */
        doOnDiscard<R>(type: new (...args: never[]) => R, callback: (value: R) => void): Flux<T>;

        /** Invokes a callback for every materialized source signal. */
        doOnEach(callback: (signal: Signal<T>) => void): Flux<T>;

        /** Invokes a callback when unbounded demand is requested by the async bridge. */
        doOnRequest(callback: (request: number) => void): Flux<T>;

        /** Invokes a callback with a synthetic subscription before source iteration starts. */
        doOnSubscribe(callback: (subscription: Subscription) => void): Flux<T>;

        /** Invokes a callback before successful or failed termination. */
        doOnTerminate(callback: () => void): Flux<T>;

        /** Prefetches highTide values and replenishes after lowTide deliveries, defaulting to 75%. */
        limitRate(highTide: number, lowTide?: number): Flux<T>;

        /** Limits the total number of requested values. */
        limitRequest(n: number): Flux<T>;

        /** Logs source signals to the console. */
        log(category?: string): Flux<T>;

        /** Keeps metrics compatibility metadata. Browser implementation returns this source unchanged. */
        metrics(): Flux<T>;

        /** Keeps a human-readable sequence name. Browser implementation returns this source unchanged. */
        name(name: string): Flux<T>;

        /** Buffers excess values, delaying overflow errors until the backlog is consumed. */
        onBackpressureBuffer(maxSize?: number, strategy?: BufferOverflowStrategy): Flux<T>;

        /** Reports each overflow to the callback with the discarded value. */
        onBackpressureBuffer(maxSize: number, onOverflow: (value: T) => void, strategy?: BufferOverflowStrategy): Flux<T>;

        /** Evicts older values on overflow or expiry and reports each eviction. */
        onBackpressureBuffer(ttl: DurationInput, maxSize: number, onEviction: (value: T) => void, scheduler?: Scheduler): Flux<T>;

        /** Drops each item received without downstream demand and optionally reports it. */
        onBackpressureDrop(callback?: (value: T) => void): Flux<T>;

        /** Fails on the first item received without downstream demand. */
        onBackpressureError(): Flux<T>;

        /** Retains only the last item received without downstream demand. */
        onBackpressureLatest(): Flux<T>;

        /** Completes instead of failing when the optional predicate accepts the error. */
        onErrorComplete(predicate?: (error: unknown) => boolean): Flux<T>;

        /** Drops a failing input and continues in compatible upstream operators. */
        onErrorContinue(callback: (error: unknown, value: T | undefined) => void): Flux<T>;

        /** Stops error continuation mode. Browser implementation returns this source unchanged. */
        onErrorStop(): Flux<T>;

        /** Detaches both ends of a subscription on cancellation or termination. */
        onTerminateDetach(): Flux<T>;

        /** Transforms a shared source or returns a shared source view. */
        publish<R = T>(transformer?: (source: Flux<T>) => PublisherInput<R>): Flux<R>;

        /** Returns a Mono with the next value from this source. */
        publishNext(): import("@/publisher/mono.js").Mono<T>;

        /** Auto-connects at the first subscription and bounds history by count and optional age. */
        replay(history?: number, ttl?: DurationInput, scheduler?: Scheduler): Flux<T>;
        /** Auto-connects with an age limit and a scheduler for expiry. */
        replay(ttl: Exclude<DurationInput, number>, scheduler?: Scheduler): Flux<T>;

        /** Returns a shared browser view of this source. */
        share(): Flux<T>;

        /** Returns a Mono with the next value from a shared source. */
        shareNext(): import("@/publisher/mono.js").Mono<T>;

        /** Stores a metadata tag. Browser implementation returns this source unchanged. */
        tag(key: string, value: string): Flux<T>;

        /** Installs listener callbacks for values, terminal signals, and cancellation. */
        tap(listener: FluxTapListener<T> | (() => FluxTapListener<T>)): Flux<T>;

        /** Returns an async iterator stream view of this Flux. */
        toStream(): AsyncIterable<T>;
    }
}

/** A packed replay batch. Values expiring together share one link and one timestamp. */
type CacheEntry<T> = {values: T[]; next?: CacheEntry<T>; expiresAt?: number};

/** A single source subscription with one replay cursor per reader, including slow readers. */
type CacheHistory<T> = {
    head: CacheEntry<T>;
    tail: CacheEntry<T>;
    size: number;
    waiters: Set<() => void>;
    terminal?: Signal<T>;
    terminalExpiresAt?: number;
    timer: Disposable | undefined;
};

/** Reads the current history and waits only at its live tail. Cancelling detaches just this reader. */
function readCache<T>(history: CacheHistory<T>, signal: AbortSignal): AsyncIterable<T> {
    let cursor = history.head;
    let index = 0;
    return (async function* () {
        while (!signal.aborted) {
            if (index < cursor.values.length) {
                yield cursor.values[index++] as T;
            } else if (cursor.next) {
                cursor = cursor.next;
                index = 0;
            } else if (history.terminal) {
                if (history.terminal.isOnError()) {
                    throw history.terminal.error;
                }
                return;
            } else {
                await new Promise<void>(resolve => {
                    const wake = () => {
                        signal.removeEventListener("abort", wake);
                        history.waiters.delete(wake);
                        resolve();
                    };
                    history.waiters.add(wake);
                    signal.addEventListener("abort", wake, {once: true});
                });
            }
        }
    })();
}

Flux.prototype.cache = function cache<T>(this: Flux<T>, ttl?: DurationInput, scheduler = Schedulers.timeout()): Flux<T> {
    return cachedFlux(this, Infinity, ttl, scheduler);
};

/** Shares replay history. A late subscriber starts at the retained head, active readers keep their own cursor. */
function cachedFlux<T>(source: Flux<T>, limit: number, ttl?: DurationInput, scheduler = Schedulers.timeout()): Flux<T> {
    const lifetime = ttl === undefined ? Infinity : toMillis(ttl);
    let current: CacheHistory<T> | undefined;

    // Drop the cache's oldest references promptly even when the source becomes idle.
    const expire = (history: CacheHistory<T>, now: number) => {
        while (history.head.expiresAt !== undefined && history.head.expiresAt <= now) {
            if (!history.head.next) {
                history.tail = history.head.next = {values: []};
                // Idle readers already at the tail can release their expired batch now.
                for (const wake of history.waiters) wake();
            }
            history.size -= history.head.values.length;
            history.head = history.head.next;
        }
        if (history.terminalExpiresAt !== undefined && history.terminalExpiresAt <= now && current === history) {
            current = undefined;
            history.timer?.dispose();
            history.timer = undefined;
        }
    };
    const scheduleExpiry = (history: CacheHistory<T>, now: number) => {
        const deadline = history.head.expiresAt ?? history.terminalExpiresAt;
        if (history.timer || deadline === undefined || current !== history) {
            return;
        }
        history.timer = scheduler.schedule(() => {
            history.timer = undefined;
            const time = scheduler.now();
            expire(history, time);
            scheduleExpiry(history, time);
        }, Math.min(deadline - now, 2_147_483_647));
    };
    return new Flux((signal, context) => {
        if (signal.aborted) {
            return EMPTY_ITERABLE;
        }
        if (current && Number.isFinite(lifetime)) {
            // Browser timers may be throttled while a tab is hidden.
            expire(current, scheduler.now());
        }
        if (current) {
            return readCache(current, signal);
        }
        const head: CacheEntry<T> = {values: []};
        const history: CacheHistory<T> = {head, tail: head, size: 0, waiters: new Set(), timer: undefined};
        current = history;
        const reader = readCache(history, signal);
        const finish = (terminal: Signal<T>) => {
            history.terminal = terminal;
            if (Number.isFinite(lifetime)) {
                const now = scheduler.now();
                history.terminalExpiresAt = now + lifetime;
                expire(history, now);
                scheduleExpiry(history, now);
            }
            for (const wake of history.waiters) wake();
        };
        // A cache stays connected when any individual reader cancels.
        void consumePublisher<T, void>(source, new AbortController().signal, context, UNBOUNDED_DEMAND, {
            onNext: value => {
                const timed = Number.isFinite(lifetime);
                const now = timed ? scheduler.now() : 0;
                const deadline = now + lifetime;
                // Bounded histories use individual links. Advancing the head must not
                // erase a value that an already attached slow reader has yet to pull.
                if (history.tail.values.length && (limit !== Infinity || history.tail.expiresAt !== deadline)) {
                    history.tail = history.tail.next = {values: []};
                }
                history.tail.expiresAt = deadline;
                history.tail.values.push(value);
                if (++history.size > limit) {
                    if (!history.head.next) history.tail = history.head.next = {values: []};
                    history.head = history.head.next;
                    history.size--;
                }
                if (timed) {
                    expire(history, now);
                    scheduleExpiry(history, now);
                }
                for (const wake of history.waiters) wake();
                return false;
            },
            result: () => undefined
        }).then(() => finish(Signal.complete()), error => finish(Signal.error(error)));
        return reader;
    });
}

Flux.prototype.cancelOn = function cancelOn<T>(this: Flux<T>, scheduler: Scheduler): Flux<T> {
    return detachFlux(this, scheduler);
};

Flux.prototype.checkpoint = function checkpoint<T>(
    this: Flux<T>,
    _description?: string,
    _forceStackTrace?: boolean
): Flux<T> {
    return this;
};

Flux.prototype.contextCapture = function contextCapture<T>(this: Flux<T>): Flux<T> {
    return this;
};

Flux.prototype.contextWrite = function contextWrite<T>(
    this: Flux<T>,
    contextUpdate: ContextView | Context | ((context: Context) => Context)
): Flux<T> {
    const source = this;
    return liftOneToOne(
        source,
        (signal, context) => {
            const nextContext =
                typeof contextUpdate === "function"
                    ? contextUpdate(context)
                    : context.putAll(contextUpdate);
            return source.iterate(signal, nextContext);
        },
        subscriber => {
            const context = subscriberContext(subscriber);
            const nextContext =
                typeof contextUpdate === "function"
                    ? contextUpdate(context)
                    : context.putAll(contextUpdate);
            return {
                onNext: passThrough,
                currentContext: () => nextContext
            };
        }
    );
};

Flux.prototype.delaySequence = function delaySequence<T>(
    this: Flux<T>,
    delay: DurationInput,
    scheduler?: Scheduler
): Flux<T> {
    return this.delaySubscription(delay, scheduler);
};

Flux.prototype.delaySubscription = function delaySubscription<T>(
    this: Flux<T>,
    delay: DurationInput | PublisherInput<unknown>,
    scheduler?: Scheduler
): Flux<T> {
    const source = this;
    return new Flux(async function* (signal, context) {
        if (isDuration(delay)) {
            await scheduleDelay(scheduler ?? Schedulers.timeout(), delay, signal);
        } else {
            await drain(delay, signal, context);
        }
        for await (const value of source.iterate(signal, context)) {
            yield value;
        }
    });
};

Flux.prototype.delayUntil = function delayUntil<T>(
    this: Flux<T>,
    triggerProvider: (value: T) => PublisherInput<unknown>
): Flux<T> {
    const source = this;
    return new Flux(async function* (signal, context) {
        for await (const value of source.iterate(signal, context)) {
            await drain(triggerProvider(value), signal, context);
            yield value;
        }
    });
};

Flux.prototype.doAfterTerminate = function doAfterTerminate<T>(this: Flux<T>, callback: () => void): Flux<T> {
    const source = this;
    return liftOneToOne(
        source,
        async function* (signal, context) {
            let terminated = false;
            try {
                for await (const value of source.iterate(signal, context)) {
                    yield value;
                }
                terminated = true;
            } finally {
                if (terminated) {
                    callback();
                }
            }
        },
        () => ({
            onNext: passThrough,
            /** Runs the callback after non-cancellation terminal signals. */
            onFinally(signal) {
                if (signal !== "cancel") {
                    callback();
                }
            }
        })
    );
};

Flux.prototype.doFirst = function doFirst<T>(this: Flux<T>, callback: () => void): Flux<T> {
    const source = this;
    return liftOneToOne(
        source,
        (signal, context) => {
            callback();
            return source.iterate(signal, context);
        },
        () => {
            callback();
            return {onNext: passThrough};
        }
    );
};

Flux.prototype.doOnCancel = function doOnCancel<T>(this: Flux<T>, callback: () => void): Flux<T> {
    const source = this;
    return liftOneToOne(
        source,
        (signal, context) => {
            signal.addEventListener("abort", callback, {once: true});
            return source.iterate(signal, context);
        },
        () => ({
            onNext: passThrough,
            onCancel: callback
        })
    );
};

Flux.prototype.doOnDiscard = function doOnDiscard<T, R>(
    this: Flux<T>,
    type: new (...args: never[]) => R,
    callback: (value: R) => void
): Flux<T> {
    return this.contextWrite(context => withDiscard(context, type, callback));
};

Flux.prototype.doOnEach = function doOnEach<T>(this: Flux<T>, callback: (signal: Signal<T>) => void): Flux<T> {
    const source = this;
    return liftOneToOne(
        source,
        async function* (signal, context) {
            try {
                for await (const value of source.iterate(signal, context)) {
                    callback(Signal.next(value));
                    yield value;
                }
                callback(Signal.complete());
            } catch (error) {
                callback(Signal.error(error));
                throw error;
            }
        },
        () => ({
            /** Observes one next signal and relays its value. */
            onNext(value) {
                callback(Signal.next(value));
                return value;
            },
            onError: error => callback(Signal.error(error)),
            onComplete: () => callback(Signal.complete())
        })
    );
};

Flux.prototype.doOnRequest = function doOnRequest<T>(this: Flux<T>, callback: (request: number) => void): Flux<T> {
    const source = this;
    return liftOneToOne(
        source,
        (signal, context) => {
            callback(UNBOUNDED_DEMAND);
            return source.iterate(signal, context);
        },
        () => ({
            onNext: passThrough,
            onRequest: callback
        })
    );
};

Flux.prototype.doOnSubscribe = function doOnSubscribe<T>(
    this: Flux<T>,
    callback: (subscription: Subscription) => void
): Flux<T> {
    const source = this;
    return liftOneToOne(
        source,
        (signal, context) => {
            callback(noopSubscription());
            return source.iterate(signal, context);
        },
        () => ({
            onNext: passThrough,
            onSubscribe: callback
        })
    );
};

Flux.prototype.doOnTerminate = function doOnTerminate<T>(this: Flux<T>, callback: () => void): Flux<T> {
    const source = this;
    return liftOneToOne(
        source,
        async function* (signal, context) {
            try {
                for await (const value of source.iterate(signal, context)) {
                    yield value;
                }
                callback();
            } catch (error) {
                callback();
                throw error;
            }
        },
        () => ({
            onNext: passThrough,
            onError: callback,
            onComplete: callback
        })
    );
};

Flux.prototype.limitRate = function limitRate<T>(this: Flux<T>, highTide: number, lowTide?: number): Flux<T> {
    return limitRateFlux(this, highTide, lowTide);
};

Flux.prototype.limitRequest = function limitRequest<T>(this: Flux<T>, n: number): Flux<T> {
    return this.take(n);
};

Flux.prototype.log = function log<T>(this: Flux<T>, category = "Flux"): Flux<T> {
    return this.doOnEach(signal => console.debug(category, signal.type, signal.value ?? signal.error));
};

Flux.prototype.metrics = function metrics<T>(this: Flux<T>): Flux<T> {
    return this;
};

Flux.prototype.name = function name<T>(this: Flux<T>, _name: string): Flux<T> {
    return this;
};

Flux.prototype.onBackpressureBuffer = function onBackpressureBuffer<T>(this: Flux<T>, ...args: unknown[]): Flux<T> {
    return applyBackpressure(this, bufferPolicy<T>(args));
};

Flux.prototype.onBackpressureDrop = function onBackpressureDrop<T>(
    this: Flux<T>,
    callback?: (value: T) => void
): Flux<T> {
    return applyBackpressure(this, {capacity: 0, strategy: "DROP_LATEST", callback, delayError: false});
};

Flux.prototype.onBackpressureError = function onBackpressureError<T>(this: Flux<T>): Flux<T> {
    return applyBackpressure(this, {capacity: 0, strategy: "ERROR", delayError: false});
};

Flux.prototype.onBackpressureLatest = function onBackpressureLatest<T>(this: Flux<T>): Flux<T> {
    return applyBackpressure(this, {capacity: 1, strategy: "DROP_OLDEST", delayError: false});
};

Flux.prototype.onErrorComplete = function onErrorComplete<T>(
    this: Flux<T>,
    predicate: (error: unknown) => boolean = () => true
): Flux<T> {
    const source = this;
    return new Flux(async function* (signal, context) {
        try {
            for await (const value of source.iterate(signal, context)) {
                yield value;
            }
        } catch (error) {
            if (!predicate(error)) {
                throw error;
            }
        }
    });
};

Flux.prototype.onErrorContinue = function onErrorContinue<T>(
    this: Flux<T>,
    callback: (error: unknown, value: T | undefined) => void
): Flux<T> {
    return this.contextWrite(context => context.put(CONTINUE_ON_ERROR, callback));
};

Flux.prototype.onErrorStop = function onErrorStop<T>(this: Flux<T>): Flux<T> {
    return this.contextWrite(context => context.delete(CONTINUE_ON_ERROR));
};

Flux.prototype.onTerminateDetach = function onTerminateDetach<T>(this: Flux<T>): Flux<T> {
    return detachFlux(this);
};

Flux.prototype.publish = function publish<T, R = T>(
    this: Flux<T>,
    transformer?: (source: Flux<T>) => PublisherInput<R>
): Flux<R> {
    return transformer ? Flux.from(transformer(this.share())) : (this.share() as unknown as Flux<R>);
};

Flux.prototype.publishNext = function publishNext<T>(this: Flux<T>) {
    return this.shareNext();
};

Flux.prototype.replay = function replay<T>(
    this: Flux<T>, history?: number | DurationInput, ttl?: DurationInput | Scheduler, scheduler?: Scheduler
): Flux<T> {
    if (typeof history === "object") return cachedFlux(this, Infinity, history, ttl as Scheduler | undefined);
    if (history !== undefined && (!Number.isSafeInteger(history) || history < 0)) {
        throw new RangeError("replay history must be a non-negative integer");
    }
    return cachedFlux(this, history ?? Infinity, ttl as DurationInput | undefined, scheduler);
};

Flux.prototype.share = function share<T>(this: Flux<T>): Flux<T> {
    return shareFlux(this);
};

Flux.prototype.shareNext = function shareNext<T>(this: Flux<T>) {
    return this.next().share();
};

Flux.prototype.tag = function tag<T>(this: Flux<T>, _key: string, _value: string): Flux<T> {
    return this;
};

Flux.prototype.tap = function tap<T>(this: Flux<T>, listener: FluxTapListener<T> | (() => FluxTapListener<T>)): Flux<T> {
    const source = this;
    return liftOneToOne(
        source,
        async function* (signal, context) {
            const actual = typeof listener === "function" ? listener() : listener;
            signal.addEventListener("abort", () => actual.onCancel?.(), {once: true});
            try {
                for await (const value of source.iterate(signal, context)) {
                    actual.onNext?.(value);
                    actual.onSignal?.(Signal.next(value));
                    yield value;
                }
                actual.onComplete?.();
                actual.onSignal?.(Signal.complete());
            } catch (error) {
                actual.onError?.(error);
                actual.onSignal?.(Signal.error(error));
                throw error;
            }
        },
        () => {
            const actual = typeof listener === "function" ? listener() : listener;
            return {
                /** Notifies the listener about one value and relays it. */
                onNext(value) {
                    actual.onNext?.(value);
                    actual.onSignal?.(Signal.next(value));
                    return value;
                },
                /** Notifies the listener about an error signal. */
                onError(error) {
                    actual.onError?.(error);
                    actual.onSignal?.(Signal.error(error));
                },
                /** Notifies the listener about successful completion. */
                onComplete() {
                    actual.onComplete?.();
                    actual.onSignal?.(Signal.complete());
                },
                onCancel: () => actual.onCancel?.()
            };
        }
    );
};

Flux.prototype.toStream = function toStream<T>(this: Flux<T>): AsyncIterable<T> {
    return this;
};

/** Returns true when a value can be treated as a duration input. */
function isDuration(value: unknown): value is DurationInput {
    return typeof value === "number" || (typeof value === "object" && value !== null && !isPublisherLike(value));
}

/** Returns true when a value looks like a publisher or iterable source. */
function isPublisherLike(value: object): boolean {
    return (
        typeof (value as { subscribe?: unknown }).subscribe === "function" ||
        typeof (value as { then?: unknown }).then === "function" ||
        typeof (value as { [Symbol.iterator]?: unknown })[Symbol.iterator] === "function" ||
        typeof (value as { [Symbol.asyncIterator]?: unknown })[Symbol.asyncIterator] === "function"
    );
}

/** Consumes a publisher input and ignores all emitted values. */
async function drain(source: PublisherInput<unknown>, signal: AbortSignal, context: Context): Promise<void> {
    await drainPublisher(Flux.from(source), signal, context);
}

/** Creates a no-op subscription object for doOnSubscribe callbacks. */
function noopSubscription(): Subscription {
    return {
        /** Ignores request accounting for synthetic subscriptions. */
        request() {
            // no-op
        },
        /** Ignores cancellation for synthetic subscriptions. */
        cancel() {
            // no-op
        }
    };
}

/** Returns an operator value unchanged. */
function passThrough<T>(value: T): T {
    return value;
}
