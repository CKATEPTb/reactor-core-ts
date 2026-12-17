/**
 * @packageDocumentation
 * Detachment and cancellation boundaries for direct and iterable subscriptions.
 */
import {Context} from "@/context/context.js";
import {inheritIterationDemand, ITERATION_DEMAND_HINT, iterationDemandHint} from "@/internal/iteration-demand.js";
import {closeAsyncIterator, EMPTY_ITERABLE, resolvedDoneResult, toAsyncIterator} from "@/internal/iterable.js";
import type {Flux} from "@/publisher/flux.js";
import {liftFlux, subscriberContext} from "@/publisher/operators/lift.js";
import {Schedulers} from "@/schedulers/schedulers.js";
import {ScheduledTask} from "@/schedulers/scheduled-task.js";
import type {Scheduler} from "@/schedulers/types.js";
import type {CoreSubscriber} from "@/subscription/core-subscriber.js";
import type {Subscriber} from "@/subscription/subscriber.js";
import type {Subscription} from "@/subscription/subscription.js";

/** Keeps a retained upstream subscriber from pinning the downstream, and vice versa. */
export function detachFlux<T>(source: Flux<T>, scheduler?: Scheduler): Flux<T> {
    if (scheduler === Schedulers.immediate()) return source;
    // Keep the original iteration path. A second Publisher bridge would subscribe
    // before next() has a chance to deliver its first credit.
    return liftFlux(source, (signal, context) => {
        if (!scheduler) return source.iterate(signal, context);
        if (signal.aborted) return EMPTY_ITERABLE;
        const controller = new AbortController();
        inheritIterationDemand(signal, controller.signal);
        const iterator = toAsyncIterator(source.iterate(controller.signal, context));
        let closed = false;
        const close = () => {
            closed = true;
            signal.removeEventListener("abort", cancel);
        };
        const cancel = () => {
            if (closed) return;
            close();
            scheduleCancellation(scheduler, () => {
                controller.abort();
                void closeAsyncIterator(iterator);
            });
        };
        signal.addEventListener("abort", cancel, {once: true});
        if (signal.aborted) cancel();
        return {
            /** A single iterator owns the scheduled cancellation and the child signal. */
            [Symbol.asyncIterator]() {
                return {
                    /** Pulls exactly once per downstream read, with no background drain. */
                    async next() {
                        if (closed) return resolvedDoneResult<T>();
                        try {
                            const result = await iterator.next();
                            if (closed) return resolvedDoneResult<T>();
                            if (result.done) close();
                            return result;
                        } catch (error) {
                            close();
                            throw error;
                        }
                    },
                    /** Stops accepting new pulls immediately. */
                    return() {
                        cancel();
                        return resolvedDoneResult<T>();
                    }
                };
            }
        };
    }, actual => new DetachingSubscriber(actual, scheduler));
}

/** A rejected task must not leave the upstream alive. */
function scheduleCancellation(scheduler: Scheduler | undefined, cancel: () => void): void {
    if (!scheduler || scheduler.isDisposed()) {
        cancel();
        return;
    }
    let started = false;
    try {
        const task = scheduler.schedule(() => {
            started = true;
            cancel();
        });
        if (!started && task.isDisposed()) {
            started = true;
            cancel();
        } else if (!started && task instanceof ScheduledTask) {
            task.onCancel(cancel);
        }
    } catch (error) {
        if (started) throw error;
        cancel();
    }
}

/** Detaches synchronously even when the physical cancellation is deferred. */
class DetachingSubscriber<T> implements CoreSubscriber<T>, Subscription {
    /** Active upstream until termination or disposal. */
    private upstream: Subscription | undefined;

    /** Keeps the optional cancellation scheduler only during the subscription. */
    public constructor(private actual: Subscriber<T> | undefined, private scheduler: Scheduler | undefined) {}

    /** Exposes the original subscriber context during source assembly. */
    public currentContext(): Context {
        return this.actual ? subscriberContext(this.actual) : Context.empty();
    }

    /** Preserves the batching hint for terminal consumers. */
    public [ITERATION_DEMAND_HINT](): number | undefined {
        return iterationDemandHint(this.actual);
    }

    /** Forwards one handshake. */
    public onSubscribe(subscription: Subscription): void {
        if (!this.actual || this.upstream) {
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

    /** Forwards values only before disposal. */
    public onNext(value: T): void {
        this.actual?.onNext(value);
    }

    /** Releases both references before delivering an error. */
    public onError(error: unknown): void {
        this.detach()?.onError(error);
    }

    /** Releases both references before completion. */
    public onComplete(): void {
        this.detach()?.onComplete();
    }

    /** Passes through downstream demand. */
    public request(n: number): void {
        this.upstream?.request(n);
    }

    /** Schedules only the cancellation itself, never a downstream callback. */
    public cancel(): void {
        const {upstream, scheduler} = this;
        this.detach();
        if (!upstream) return;
        scheduleCancellation(scheduler, () => upstream.cancel());
    }

    /** Clears both sides and the scheduler, returning the active subscriber once. */
    private detach(): Subscriber<T> | undefined {
        const subscriber = this.actual;
        this.actual = this.upstream = this.scheduler = undefined;
        return subscriber;
    }
}
