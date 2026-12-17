/**
 * @packageDocumentation
 * Demand boundaries for sources consumed at an unbounded upstream request rate.
 */
import {Context} from "@/context/context.js";
import {addCap, normalizeRequest, UNBOUNDED_DEMAND} from "@/core/demand.js";
import type {Disposable} from "@/core/types.js";
import {AsyncQueue, Fifo} from "@/internal/async-queue.js";
import {type Discard, discardHook} from "@/internal/discard.js";
import {isUnboundedIteration, ITERATION_DEMAND_HINT} from "@/internal/iteration-demand.js";
import type {Flux} from "@/publisher/flux.js";
import {liftFlux, subscriberContext} from "@/publisher/operators/lift.js";
import {toMillis} from "@/schedulers/duration.js";
import {Schedulers} from "@/schedulers/schedulers.js";
import type {DurationInput, Scheduler} from "@/schedulers/types.js";
import type {CoreSubscriber} from "@/subscription/core-subscriber.js";
import type {Subscriber} from "@/subscription/subscriber.js";
import type {Subscription} from "@/subscription/subscription.js";

/** Action taken when a size-limited buffer is full. */
export type BufferOverflowStrategy = "ERROR" | "DROP_LATEST" | "DROP_OLDEST";

/** Configuration shared by subscriptions without sharing buffered values. */
interface Policy<T> {
    /** Number of elements allowed to wait for demand. */
    capacity: number;
    /** Action taken on the first element beyond capacity. */
    strategy: BufferOverflowStrategy;
    /** Receives discarded values when an overflow or eviction callback was supplied. */
    callback?: ((value: T) => void) | undefined;
    /** Whether pending data precedes an upstream error. */
    delayError: boolean;
    /** Optional time limit for queued values, in milliseconds. */
    expiry?: {ttl: number; scheduler: Scheduler};
}

/** Normalizes the size, overflow strategy and time-bound buffer overloads. */
export function bufferPolicy<T>(args: unknown[]): Policy<T> {
    if (!args.length || args[0] === undefined) {
        return {capacity: Infinity, strategy: "ERROR", delayError: true};
    }
    const timed = typeof args[1] === "number";
    const capacity = (timed ? args[1] : args[0]) as number;
    if (!Number.isSafeInteger(capacity) || capacity < 1) {
        throw new RangeError("maxSize must be a positive integer");
    }
    if (timed) {
        const ttl = toMillis(args[0] as DurationInput);
        const scheduler = (args[3] ?? Schedulers.parallel()) as Scheduler;
        if (!Number.isFinite(ttl) || ttl <= 0) {
            throw new RangeError("ttl must be a positive duration");
        }
        if (typeof args[2] !== "function" || typeof scheduler.schedule !== "function" || typeof scheduler.now !== "function") {
            throw new TypeError("Expected an eviction callback and a scheduler");
        }
        return {
            capacity, strategy: "DROP_OLDEST", delayError: true,
            callback: args[2] as (value: T) => void, expiry: {ttl, scheduler}
        };
    }
    const callback = typeof args[1] === "function" ? args[1] as (value: T) => void : undefined;
    const strategy = (callback ? args[2] : args[1]) ?? "ERROR";
    if (strategy !== "DROP_OLDEST" && strategy !== "DROP_LATEST" && strategy !== "ERROR") {
        throw new TypeError("Unknown buffer overflow strategy");
    }
    return {capacity, strategy, callback, delayError: !!callback || strategy === "ERROR"};
}

/** Applies identical overflow semantics to direct subscriptions and async iteration. */
export function applyBackpressure<T>(source: Flux<T>, policy: Policy<T>): Flux<T> {
    if (policy.callback !== undefined && typeof policy.callback !== "function") {
        throw new TypeError("Expected an overflow callback");
    }
    return liftFlux(source, async function* (signal, context) {
        if (signal.aborted) {
            return;
        }
        const queue = new AsyncQueue<T>();
        const batch = isUnboundedIteration(signal) ? UNBOUNDED_DEMAND : 1;
        const relay: CoreSubscriber<T> = {
            currentContext: () => context,
            onSubscribe: subscription => subscription.request(batch),
            onNext: value => queue.push(value),
            onError: error => queue.error(error),
            onComplete: () => queue.complete()
        };
        const boundary = new BackpressureSubscriber(relay, policy);
        const cancel = () => {
            boundary.cancel();
            void queue.return();
        };
        signal.addEventListener("abort", cancel, {once: true});
        try {
            source.subscribe(boundary);
            for await (const value of queue) {
                yield value;
                if (batch !== UNBOUNDED_DEMAND) {
                    boundary.request(1);
                }
            }
        } finally {
            signal.removeEventListener("abort", cancel);
            cancel();
        }
    }, actual => new BackpressureSubscriber(actual, policy));
}

/** Tracks downstream demand separately from the single unbounded upstream request. */
class BackpressureSubscriber<T> implements CoreSubscriber<T>, Subscription {
    /** Downstream reference cleared on cancellation and terminal delivery. */
    private actual: Subscriber<T> | undefined;
    /** Policy released with the subscriber, including user callbacks. */
    private policy: Policy<T> | undefined;
    /** Upstream retained only until it terminates. */
    private upstream: Subscription | undefined;
    /** Excess items, allocated lazily on the first overrun. */
    private buffer: Fifo<T> | undefined;
    /** Expiration timestamps in the same order as the buffered values. */
    private deadlines: Fifo<number> | undefined;
    /** Only the earliest pending expiry needs a browser timer. */
    private timer: Disposable | undefined;
    /** Remaining downstream demand. */
    private requested = 0;
    /** Serializes reentrant demand and signal delivery. */
    private draining = false;
    /** Prevents any new values after an upstream terminal event. */
    private done = false;
    /** Delayed terminal failure, including thrown undefined. */
    private failure: {error: unknown} | undefined;
    /** Optional cleanup for items removed without delivery. */
    private discard: Discard | undefined;

    /** Initializes this subscriber without allocating a queue on the normal demand path. */
    public constructor(actual: Subscriber<T>, policy: Policy<T>) {
        this.actual = actual;
        this.policy = policy;
        this.discard = discardHook(subscriberContext(actual));
    }

    /** Keeps contextual operators upstream of the boundary on the same context. */
    public currentContext(): Context {
        return this.actual ? subscriberContext(this.actual) : Context.empty();
    }

    /** Exposes the fixed request used by this operator. */
    public [ITERATION_DEMAND_HINT](): number {
        return UNBOUNDED_DEMAND;
    }

    /** Exposes the demand boundary before requesting from a synchronous upstream. */
    public onSubscribe(subscription: Subscription): void {
        if (!this.actual || this.done || this.upstream) {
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
        if (this.upstream) {
            subscription.request(UNBOUNDED_DEMAND);
        }
    }

    /** Sends immediately when demand is available, otherwise applies the configured policy. */
    public onNext(value: T): void {
        const policy = this.policy;
        if (!policy || this.done) {
            return;
        }
        if (!this.draining && this.requested > 0 && !this.buffer?.size) {
            this.drain(true, value);
            return;
        }
        const full = (this.buffer?.size ?? 0) >= policy.capacity;
        let discarded = value;
        if (!full || policy.strategy === "DROP_OLDEST") {
            if (full) {
                discarded = this.poll();
            }
            (this.buffer ??= new Fifo()).push(value);
            if (policy.expiry) {
                (this.deadlines ??= new Fifo()).push(policy.expiry.scheduler.now() + policy.expiry.ttl);
            }
        }
        if (full) {
            if (policy.expiry) {
                this.evict(discarded);
            } else {
                const discard = this.discard;
                try {
                    policy.callback?.(discarded);
                } catch (error) {
                    this.fail(error, policy.delayError);
                    return;
                } finally {
                    discard?.(discarded);
                }
            }
            if (policy.strategy === "ERROR") {
                this.fail(new RangeError("Backpressure overflow: insufficient downstream demand"), policy.delayError);
                return;
            }
        }
        if (policy.expiry) {
            this.drain();
        }
    }

    /** Forwards errors immediately or after draining a delayed-error buffer. */
    public onError(error: unknown): void {
        if (!this.done && this.policy) {
            this.upstream = undefined;
            this.fail(error, this.policy.delayError);
        }
    }

    /** Completes once all outstanding buffered items have been delivered or evicted. */
    public onComplete(): void {
        if (!this.done && this.actual) {
            this.done = true;
            this.upstream = undefined;
            this.drain();
        }
    }

    /** Adds downstream credit without requesting more upstream. */
    public request(n: number): void {
        if (!this.actual) {
            return;
        }
        try {
            this.requested = addCap(this.requested, normalizeRequest(n));
        } catch (error) {
            this.fail(error, false);
            return;
        }
        if (this.buffer?.size) {
            this.drain();
        }
    }

    /** Cancels the upstream and releases the entire backlog. */
    public cancel(): void {
        if (this.actual) {
            this.release();
        }
    }

    /** Dequeues one value and its matching deadline. */
    private poll(): T {
        this.deadlines?.poll();
        return this.buffer!.poll();
    }

    /** Reports TTL evictions, ignoring cleanup failures after removal. */
    private evict(value: T): void {
        const discard = this.discard;
        try {
            if (this.deadlines) this.policy?.callback?.(value);
        } catch {
            // Eviction is best-effort cleanup.
        } finally {
            discard?.(value);
        }
    }

    /** Drains requested values and delivers exactly one terminal signal when ready. */
    private drain(direct = false, first?: T): void {
        if (this.draining || !this.actual) {
            return;
        }
        this.draining = true;
        try {
            if (direct) {
                this.emit(first as T);
            }
            const expiry = this.policy?.expiry;
            if (expiry && this.deadlines?.size) {
                const now = expiry.scheduler.now();
                while (this.deadlines?.size && this.deadlines.peek() <= now) {
                    this.evict(this.poll());
                }
            }
            while (this.requested > 0 && this.buffer?.size) {
                this.emit(this.poll());
            }
            if (!this.buffer?.size) {
                this.timer?.dispose();
                this.timer = undefined;
                if (this.done && this.actual) {
                    const actual = this.actual;
                    const failure = this.failure;
                    this.release();
                    if (failure) {
                        actual.onError(failure.error);
                    } else {
                        actual.onComplete();
                    }
                }
            }
        } finally {
            this.draining = false;
        }
        const expiry = this.policy?.expiry;
        if (expiry && this.deadlines?.size && !this.timer) {
            try {
                const delay = Math.max(1, this.deadlines.peek() - expiry.scheduler.now());
                this.timer = expiry.scheduler.schedule(() => {
                    this.timer = undefined;
                    this.drain();
                }, delay);
                if (this.timer.isDisposed()) {
                    throw new Error("The buffer expiry scheduler is disposed");
                }
            } catch (error) {
                this.fail(error, false);
            }
        }
    }

    /** Consumes one credit before invoking potentially reentrant downstream callbacks. */
    private emit(value: T): void {
        if (this.requested !== UNBOUNDED_DEMAND) {
            this.requested--;
        }
        try {
            this.actual!.onNext(value);
        } catch (error) {
            if (this.actual) {
                this.fail(error, false);
            }
        }
    }

    /** Stops upstream production immediately, optionally preserving buffered data. */
    private fail(error: unknown, delay: boolean): void {
        if (!this.actual) {
            return;
        }
        this.done = true;
        this.failure = {error};
        if (!delay) {
            if (this.deadlines || this.discard) {
                while (this.buffer?.size) {
                    this.evict(this.poll());
                }
            }
            this.buffer?.clear();
            this.deadlines?.clear();
        }
        const upstream = this.upstream;
        this.upstream = undefined;
        upstream?.cancel();
        this.drain();
    }

    /** Detaches callbacks, pending timers and upstream on every exit path. */
    private release(): void {
        this.actual = undefined;
        this.done = true;
        this.timer?.dispose();
        this.timer = undefined;
        if (this.deadlines || this.discard) {
            while (this.buffer?.size) {
                this.evict(this.poll());
            }
        }
        this.policy = this.discard = undefined;
        this.failure = undefined;
        this.buffer = undefined;
        this.deadlines = undefined;
        const upstream = this.upstream;
        this.upstream = undefined;
        upstream?.cancel();
    }
}
