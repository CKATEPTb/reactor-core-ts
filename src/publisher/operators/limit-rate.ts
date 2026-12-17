/**
 * @packageDocumentation
 * Translates downstream demand into bounded upstream prefetch and refill requests.
 */
import {Context} from "@/context/context.js";
import {addCap, normalizeRequest, UNBOUNDED_DEMAND} from "@/core/demand.js";
import type {Disposable} from "@/core/types.js";
import {Fifo} from "@/internal/async-queue.js";
import {Flux} from "@/publisher/flux.js";
import {subscriberContext} from "@/publisher/operators/lift.js";
import {CooperativeScheduler, sliceTime} from "@/schedulers/cooperative-scheduler.js";
import type {Scheduler} from "@/schedulers/types.js";
import {ScheduledTask} from "@/schedulers/scheduled-task.js";
import type {CoreSubscriber} from "@/subscription/core-subscriber.js";
import type {Subscriber} from "@/subscription/subscriber.js";
import type {Subscription} from "@/subscription/subscription.js";

/** Replenishes on consumption. A nonpositive low tide selects strict, non-overlapping batches. */
export function limitRateFlux<T>(source: Flux<T>, highTide: number, lowTide = highTide, scheduler?: Scheduler): Flux<T> {
    if (!Number.isSafeInteger(highTide) || highTide <= 0 || !Number.isSafeInteger(lowTide)) {
        throw new RangeError("limitRate requires a positive integer highTide and integer lowTide");
    }
    const refill = lowTide <= 0 ? highTide
        : lowTide >= highTide ? highTide - Math.floor(highTide / 4) : lowTide;
    return Flux.from<T>({
        subscribe: subscriber => source.subscribe(new RateSubscriber(subscriber, highTide, refill, scheduler))
    });
}

/** One high-tide window shared between outstanding upstream credits and queued values. */
class RateSubscriber<T> implements CoreSubscriber<T>, Subscription {
    /** Upstream connection, cleared as soon as the source terminates. */
    private upstream: Subscription | undefined;
    /** Items awaiting downstream demand. */
    private readonly queue = new Fifo<T>();
    /** Requested but not yet received from the upstream. */
    private outstanding = 0;
    /** Requested but not yet delivered downstream. */
    private requested = 0;
    /** Values delivered since the last refill. */
    private delivered = 0;
    /** Serializes reentrant requests and synchronous emissions. */
    private draining = false;
    /** One pending browser task per subscriber, independent of the number of buffered values. */
    private task: Disposable | undefined;
    /** A terminal signal held until already accepted values have been delivered. */
    private terminal: "complete" | {error: unknown} | undefined;

    /** Holds one downstream until termination or cancellation. */
    public constructor(
        private actual: Subscriber<T> | undefined,
        private readonly highTide: number,
        private readonly refill: number,
        private scheduler: Scheduler | undefined
    ) {}

    /** Preserves the downstream context across the request boundary. */
    public currentContext(): Context {
        return this.actual ? subscriberContext(this.actual) : Context.empty();
    }

    /** Prefetches even if the downstream has not yet requested any values. */
    public onSubscribe(subscription: Subscription): void {
        if (!this.actual || this.upstream || this.terminal) {
            subscription.cancel();
            return;
        }
        this.upstream = subscription;
        this.actual.onSubscribe(this);
        this.fetch(this.highTide);
    }

    /** Accepts only data covered by the current window. */
    public onNext(value: T): void {
        if (!this.actual || this.terminal) return;
        if (!this.outstanding) {
            this.fail(new RangeError("Upstream emitted a value without demand"));
            return;
        }
        this.outstanding--;
        this.queue.push(value);
        this.drain();
    }

    /** Holds an upstream failure behind pending values. */
    public onError(error: unknown): void {
        if (!this.actual || this.terminal) return;
        this.upstream = undefined;
        this.terminal = {error};
        this.drain();
    }

    /** Completes once all buffered values have been consumed. */
    public onComplete(): void {
        if (!this.actual || this.terminal) return;
        this.upstream = undefined;
        this.terminal = "complete";
        this.drain();
    }

    /** Adds downstream credit without forwarding an unbounded request upstream. */
    public request(n: number): void {
        if (!this.actual) return;
        try {
            this.requested = addCap(this.requested, normalizeRequest(n));
        } catch (error) {
            this.fail(error);
            return;
        }
        this.drain();
    }

    /** Releases all queue entries and disconnects both ends before calling user code. */
    public cancel(): void {
        const upstream = this.upstream;
        const task = this.task;
        this.actual = this.upstream = this.terminal = undefined;
        this.scheduler = this.task = undefined;
        this.queue.clear();
        task?.dispose();
        upstream?.cancel();
    }

    /** Stops an invalid or failed request immediately. */
    private fail(error: unknown): void {
        const actual = this.actual;
        this.cancel();
        actual?.onError(error);
    }

    /** Accounts for synchronous publishers that emit inside request. */
    private fetch(n: number): void {
        if (!this.upstream) return;
        this.outstanding += n;
        try {
            this.upstream.request(n);
        } catch (error) {
            this.fail(error);
        }
    }

    /** Coalesces ready data into one scheduled drain; an empty terminal signal needs no demand. */
    private drain(): void {
        if (this.draining || this.task) return;
        const scheduler = this.scheduler;
        if (!scheduler) {
            this.emit(UNBOUNDED_DEMAND);
            return;
        }
        // A custom executor may run inline. Loop in that case instead of recursively scheduling.
        while (this.actual && (this.queue.size ? this.requested : this.terminal)) {
            let ran = false;
            let inline = true;
            try {
                const task = scheduler.schedule(() => {
                    ran = true;
                    this.task = undefined;
                    this.emit(this.highTide, scheduler instanceof CooperativeScheduler ? scheduler.budgetMs : 0);
                    if (!inline) this.drain();
                });
                inline = false;
                if (!ran) {
                    if (!this.actual) task.dispose();
                    else if (task.isDisposed()) this.fail(new Error("publishOn scheduler rejected the task"));
                    else {
                        this.task = task;
                        if (task instanceof ScheduledTask) task.onCancel(() => {
                            if (this.actual) this.fail(new Error("publishOn scheduler was disposed"));
                        });
                    }
                    return;
                }
            } catch (error) {
                this.fail(error);
                return;
            }
        }
    }

    /** Refills only after delivery and never recursively drains a synchronous refill. */
    private emit(budget: number, budgetMs = 0): void {
        this.draining = true;
        try {
            let last = budgetMs ? sliceTime() : 0;
            const deadline = last + budgetMs;
            let interval = 1;
            let untilCheck = 1;
            while (this.actual && this.requested && this.queue.size && budget-- > 0) {
                if (this.requested !== UNBOUNDED_DEMAND) this.requested--;
                this.actual.onNext(this.queue.poll());
                if (++this.delivered === this.refill) {
                    this.delivered = 0;
                    this.fetch(this.refill);
                }
                if (budgetMs && --untilCheck === 0 && budget > 0) {
                    const now = sliceTime();
                    const remaining = deadline - now;
                    if (remaining <= 0) break;
                    // Target four samples per slice. Bound growth when the browser
                    // rounds its clock or a previously cheap callback becomes slow.
                    const elapsed = now - last;
                    const target = Math.min(remaining, budgetMs / 4);
                    const estimate = elapsed > 0 ? Math.floor(interval * target / elapsed) : Infinity;
                    interval = Math.max(1, Math.min(64, interval * 4, estimate));
                    untilCheck = interval;
                    last = now;
                }
            }
            if (this.actual && !this.queue.size && this.terminal) {
                const {actual, terminal} = this;
                this.cancel();
                if (terminal === "complete") actual.onComplete();
                else actual.onError(terminal.error);
            }
        } catch (error) {
            this.fail(error);
        } finally {
            this.draining = false;
        }
    }
}
