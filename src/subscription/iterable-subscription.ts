/**
 * @packageDocumentation
 * Demand-aware consumption of synchronous and asynchronous iterable sources.
 */
import {addCap, normalizeRequest, UNBOUNDED_DEMAND} from "@/core/demand.js";
import type {Context} from "@/context/context.js";
import {closeAsyncIterator, EMPTY_ITERABLE, isAsyncIterable} from "@/internal/iterable.js";
import {applyIterationDemandHint, markUnboundedIteration} from "@/internal/iteration-demand.js";
import {scheduleMicrotask} from "@/internal/microtask.js";
import type {Flux} from "@/publisher/flux.js";
import type {Subscriber} from "@/subscription/subscriber.js";
import type {Subscription} from "@/subscription/subscription.js";

/** Subscription implementation that drains a Flux only when demand is requested. */
export class IterableSubscription<T> implements Subscription {
    /** Controller released on cancellation or termination along with its signal listeners. */
    private controller: AbortController | undefined = new AbortController();
    /** Iterator owned while an asynchronous source is active. */
    private asyncIterator: AsyncIterator<T> | undefined;
    /** Iterator owned while a synchronous source is active. */
    private syncIterator: Iterator<T> | undefined;
    /** Stores a synchronous source assembly failure until it can be signalled. */
    private startFailure: unknown;
    /** Tracks whether source assembly failed, even if it threw undefined. */
    private hasStartFailure = false;
    /** At most one value prefetched when checking for completion after exact demand. */
    private pending: IteratorResult<T> | undefined;
    /** Outstanding downstream demand. */
    private requested = 0;
    /** Guards both delivery and lookahead against reentrant requests. */
    private draining = false;
    /** Source factory owner, needed only during assembly. */
    private flux: Flux<T> | undefined;
    /** Cleared before delivering a terminal signal or cancelling upstream. */
    private subscriber: Subscriber<T> | undefined;
    /** Context needed only during assembly. */
    private context: Context | undefined;

    /** Creates a subscription for the provided Flux and subscriber. */
    public constructor(flux: Flux<T>, subscriber: Subscriber<T>, context: Context) {
        this.flux = flux;
        this.subscriber = subscriber;
        this.context = context;
        applyIterationDemandHint(this.controller!.signal, subscriber);
    }

    /** Starts source assembly without pulling any values from it. */
    public start(): void {
        if (!this.flux || !this.controller) {
            return;
        }
        const flux = this.flux;
        this.flux = undefined;
        try {
            const source = flux.iterate(this.controller.signal, this.context);
            if (source === EMPTY_ITERABLE) {
                return;
            }
            if (isAsyncIterable<T>(source)) {
                this.asyncIterator = source[Symbol.asyncIterator]();
            } else {
                this.syncIterator = source[Symbol.iterator]();
            }
        } catch (error) {
            this.startFailure = error;
            this.hasStartFailure = true;
        } finally {
            this.context = undefined;
        }
    }

    /** Delivers known empty and failed sources after onSubscribe, even without demand. */
    public deliverStartSignal(): void {
        if (!this.subscriber) {
            return;
        }
        if (this.hasStartFailure) {
            this.fail(this.startFailure);
        } else if (!this.syncIterator && !this.asyncIterator && !this.flux) {
            this.complete();
        }
    }

    /** Requests more values without recursively entering an active drain. */
    public request(n: number): void {
        if (!this.subscriber) {
            return;
        }
        let request: number;
        try {
            request = normalizeRequest(n);
        } catch (error) {
            const subscriber = this.subscriber;
            this.cancel();
            // An invalid request inside onNext must not nest a second signal inside it.
            if (this.draining) {
                scheduleMicrotask(() => subscriber.onError(error));
            } else {
                subscriber.onError(error);
            }
            return;
        }
        if (request === UNBOUNDED_DEMAND) {
            markUnboundedIteration(this.controller!.signal);
        }
        this.requested = addCap(this.requested, request);
        if (this.draining) {
            return;
        }
        if (this.flux) {
            this.start();
        }
        if (this.syncIterator) {
            this.drainSync(this.syncIterator);
        } else if (this.asyncIterator) {
            void this.drainAsync();
        } else {
            this.deliverStartSignal();
        }
    }

    /** Cancels iteration and closes upstream resources. */
    public cancel(): void {
        if (this.subscriber) {
            this.release("cancel");
        }
    }

    /** Drains synchronous data and lookahead without allocating a promise per request. */
    private drainSync(iterator: Iterator<T>): void {
        this.draining = true;
        try {
            while (this.subscriber) {
                const result = this.pending ?? iterator.next();
                this.pending = undefined;
                if (!this.accept(result)) {
                    break;
                }
            }
        } catch (error) {
            this.fail(error);
        } finally {
            this.draining = false;
            // A generator cannot be closed while its next() call is still running.
            if (!this.subscriber && this.syncIterator) {
                this.closeSyncIterator();
            }
        }
    }

    /** Serializes asynchronous reads, including a single speculative terminal check. */
    private async drainAsync(): Promise<void> {
        this.draining = true;
        try {
            while (this.subscriber && this.asyncIterator) {
                const result = await (this.pending ?? this.asyncIterator.next());
                this.pending = undefined;
                if (!this.accept(result)) {
                    break;
                }
            }
        } catch (error) {
            this.fail(error);
        } finally {
            this.draining = false;
        }
    }

    /** Delivers an available signal or parks the next value until demand resumes. */
    private accept(result: IteratorResult<T>): boolean {
        const subscriber = this.subscriber;
        if (!subscriber) {
            return false;
        }
        if (result.done) {
            this.complete();
            return false;
        }
        if (this.requested === 0) {
            this.pending = result;
            return false;
        }
        if (this.requested !== UNBOUNDED_DEMAND) {
            this.requested -= 1;
        }
        try {
            subscriber.onNext(result.value);
        } catch (error) {
            if (this.subscriber) {
                this.cancel();
                subscriber.onError(error);
            }
            return false;
        }
        return true;
    }

    /** Delivers completion once, after detaching the completed iterator. */
    private complete(): void {
        const subscriber = this.subscriber;
        this.release("complete");
        subscriber?.onComplete();
    }

    /** Closes a failed source and delivers its error once. */
    private fail(error: unknown): void {
        const subscriber = this.subscriber;
        if (subscriber) {
            this.release("error");
            subscriber.onError(error);
        }
    }

    /** Releases strong references even when callers keep their subscription handle. */
    private release(reason: "complete" | "error" | "cancel"): void {
        const controller = this.controller;
        const asyncIterator = this.asyncIterator;
        this.subscriber = undefined;
        this.controller = undefined;
        this.flux = undefined;
        this.context = undefined;
        this.pending = undefined;
        this.startFailure = undefined;
        this.asyncIterator = undefined;
        if (reason === "cancel") {
            controller?.abort();
        }
        if (reason === "complete") {
            this.syncIterator = undefined;
        } else if (asyncIterator) {
            void closeAsyncIterator(asyncIterator);
        } else if (!this.draining) {
            this.closeSyncIterator();
        }
    }

    /** Closes a synchronous iterator without masking failure or cancellation. */
    private closeSyncIterator(): void {
        const iterator = this.syncIterator;
        this.syncIterator = undefined;
        try {
            iterator?.return?.();
        } catch {
            // Best-effort cleanup.
        }
    }
}
