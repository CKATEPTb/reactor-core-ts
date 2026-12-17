/**
 * @packageDocumentation
 * Bounded, demand-aware merging of publishers in arrival or source order.
 */
import {Context} from "@/context/context.js";
import {addCap, normalizeRequest, UNBOUNDED_DEMAND} from "@/core/demand.js";
import {Fifo} from "@/internal/async-queue.js";
import {type Discard, discardHook} from "@/internal/discard.js";
import {scheduleMicrotask} from "@/internal/microtask.js";
import {Flux} from "@/publisher/flux.js";
import {innerSource, subscribeInner} from "@/publisher/operators/inner-source.js";
import {subscriberContext} from "@/publisher/operators/lift.js";
import type {PublisherInput} from "@/publisher/types.js";
import type {CoreSubscriber} from "@/subscription/core-subscriber.js";
import {SCALAR_VALUE, type ScalarSource} from "@/subscription/scalar-subscription.js";
import type {Subscriber} from "@/subscription/subscriber.js";
import type {Subscription} from "@/subscription/subscription.js";

/** Uses Reactor's default outer and inner request sizes. Explicit Infinity keeps the original unbounded option. */
export function flatten<T, R>(
    source: Flux<T>,
    mapper: (value: T) => PublisherInput<R>,
    ordered: boolean,
    concurrency = 256,
    prefetch = 32
): Flux<R> {
    if (typeof mapper !== "function") throw new TypeError("flatMap expects a mapper");
    if (concurrency !== UNBOUNDED_DEMAND && (!Number.isSafeInteger(concurrency) || concurrency < 1)) {
        throw new RangeError("concurrency must be a positive integer or Infinity");
    }
    if (!Number.isSafeInteger(prefetch) || prefetch < 1) {
        throw new RangeError("prefetch must be a positive integer");
    }
    return Flux.from<R>({
        subscribe: subscriber => new MergeSubscriber(subscriber, mapper, ordered, concurrency, prefetch).start(source)
    });
}

/** Coordinates upstream slots, per-inner prefetch and downstream credit independently. */
class MergeSubscriber<T, R> implements CoreSubscriber<T>, Subscription {
    /** Retained only until outer completion, failure or cancellation. */
    private upstream: Subscription | undefined;
    /** Number of outer items requested but not received. */
    private outstanding = 0;
    /** Slots freed since the last upstream request. */
    private slots = 0;
    /** Coalesced outer replenishment for directly delivered scalars. */
    private scalars = 0;
    /** Outstanding downstream credit. */
    private requested = 0;
    /** An inner keeps its slot until its final buffered value has been consumed. */
    private readonly active = new Set<Inner<T, R>>();
    /** Earliest unfinished publisher when source order must be preserved. */
    private first: Inner<T, R> | undefined;
    /** At most one entry per ready inner. In ordered mode only the head can be ready. */
    private readonly ready = new Fifo<Inner<T, R>>();
    /** Defers refill requests until the current synchronous upstream call has returned. */
    private readonly refills = new Fifo<Inner<T, R>>();
    /** Prevents recursion during synchronous request, delivery and completion. */
    private draining = false;
    /** Protects against nested downstream signals from user callbacks. */
    private emitting = false;
    /** True when the outer source can no longer produce more inners. */
    private done = false;
    /** Downstream discard hook for queued values that will never be delivered. */
    private discard: Discard | undefined;
    /** Number of items consumed before replenishing the inner request window. */
    private readonly limit: number;

    /** Captures the mapper only for the lifetime of the outer source. */
    public constructor(
        private actual: Subscriber<R> | undefined,
        private mapper: ((value: T) => PublisherInput<R>) | undefined,
        private readonly ordered: boolean,
        private readonly concurrency: number,
        private readonly prefetch: number
    ) {
        this.limit = prefetch - Math.floor(prefetch / 4);
        this.discard = discardHook(this.currentContext());
    }

    /** Ensures the downstream handshake even if a custom publisher throws during assembly. */
    public start(source: Flux<T>): void {
        try {
            source.subscribe(this);
        } catch (error) {
            if (!this.upstream && !this.done) this.actual?.onSubscribe(this);
            this.fail(error);
        }
    }

    /** Makes downstream context visible to the outer and every inner subscription. */
    public currentContext(): Context {
        return this.actual ? subscriberContext(this.actual) : Context.empty();
    }

    /** Opens the initial window unless the downstream cancelled during onSubscribe. */
    public onSubscribe(subscription: Subscription): void {
        if (!this.actual || this.upstream || this.done) {
            subscription.cancel();
            return;
        }
        this.upstream = subscription;
        this.actual.onSubscribe(this);
        this.slots = this.concurrency;
        this.drain();
    }

    /** Maps exactly one admitted item. A scalar with credit needs no inner subscription or queue. */
    public onNext(value: T): void {
        if (!this.actual || !this.mapper) return;
        if (!this.outstanding) {
            this.discard?.(value);
            this.fail(new RangeError("flatMap outer source exceeded its requested concurrency"));
            return;
        }
        this.outstanding--;
        try {
            const publisher = innerSource(this.mapper(value));
            if (!this.actual) return;
            if (SCALAR_VALUE in publisher) {
                const scalar = (publisher as ScalarSource<R>)[SCALAR_VALUE];
                if (!this.first && (scalar === undefined || this.canEmit())) {
                    if (scalar !== undefined) this.emit(scalar);
                    if (this.ordered) this.releaseSlot();
                    else if (this.upstream && this.concurrency !== UNBOUNDED_DEMAND &&
                        ++this.scalars === this.concurrency - Math.floor(this.concurrency / 4)) {
                        this.slots += this.scalars;
                        this.scalars = 0;
                    }
                    this.drain();
                    return;
                }
            }
            const inner = new Inner(this);
            this.active.add(inner);
            if (this.ordered) this.first ??= inner;
            subscribeInner(publisher, inner);
        } catch (error) {
            this.fail(error);
        }
    }

    /** Stops every active inner immediately on outer failure. */
    public onError(error: unknown): void {
        if (this.done) return;
        this.upstream = undefined;
        this.fail(error);
    }

    /** Waits for accepted inners and buffered values before completing. */
    public onComplete(): void {
        this.done = true;
        this.mapper = this.upstream = undefined;
        this.drain();
    }

    /** Adds downstream credit, never forwarding it as an unbounded request to an inner. */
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

    /** Releases all retained user callbacks, queues and subscriptions before returning. */
    public cancel(): void {
        if (!this.actual) return;
        const upstream = this.upstream;
        const discard = this.discard;
        this.actual = this.mapper = this.upstream = this.discard = this.first = undefined;
        this.ready.clear();
        this.refills.clear();
        cancelSafely(upstream);
        for (const inner of this.active) inner.release(discard);
        this.active.clear();
    }

    /** Preserves the first failure even when a sibling throws while being cancelled. */
    public fail(error: unknown): void {
        const actual = this.actual;
        if (!actual) return;
        this.cancel();
        if (this.emitting) scheduleMicrotask(() => actual.onError(error));
        else actual.onError(error);
    }

    /** Also guards an asynchronous inner handshake that happens outside the main drain. */
    public startInner(inner: Inner<T, R>): void {
        const draining = this.draining;
        this.draining = true;
        try {
            inner.fetch(this.prefetch);
        } finally {
            this.draining = draining;
        }
        this.drain();
    }

    /** Delivers immediately when possible, otherwise buffers against this inner's own credit. */
    public accept(inner: Inner<T, R>, value: R): void {
        if (!this.actual) return;
        const eligible = !this.ordered || inner === this.first;
        if (eligible && this.canEmit()) {
            this.deliver(inner, value);
        } else {
            if (eligible && !inner.queue.size) this.ready.push(inner);
            inner.queue.push(value);
        }
        this.drain();
    }

    /** Retires a consumed inner, advancing past any already finished ordered followers. */
    public finish(inner: Inner<T, R>): void {
        if (!this.actual || inner.queue.size || (this.ordered && inner !== this.first)) return;
        if (!this.active.delete(inner)) return;
        this.releaseSlot();
        if (this.ordered) {
            while ((this.first = this.active.values().next().value)) {
                if (this.first.queue.size) {
                    this.ready.push(this.first);
                    break;
                }
                if (!this.first.done) break;
                this.active.delete(this.first);
                this.releaseSlot();
            }
        }
        this.drain();
    }

    /** Records a replenishment only while a finite outer window remains active. */
    private releaseSlot(): void {
        if (this.upstream && this.concurrency !== UNBOUNDED_DEMAND) this.slots++;
    }

    /** Prevents direct delivery from overtaking already queued values. */
    private canEmit(): boolean {
        return this.requested > 0 && !this.emitting && !this.ready.size;
    }

    /** Advances the low tide only when a downstream consumer actually receives the value. */
    private deliver(inner: Inner<T, R>, value: R): void {
        this.emit(value);
        if (this.actual && !inner.done && ++inner.consumed === this.limit) this.refills.push(inner);
    }

    /** Keeps user code outside the demand bookkeeping and protects against nested signals. */
    private emit(value: R): void {
        if (this.requested !== UNBOUNDED_DEMAND) this.requested--;
        this.emitting = true;
        try {
            this.actual!.onNext(value);
        } catch (error) {
            this.fail(error);
        } finally {
            this.emitting = false;
        }
    }

    /** Iteratively processes each active source once per round, avoiding Promise.race and recursive request. */
    private drain(): void {
        if (this.draining || this.emitting || !this.actual) return;
        this.draining = true;
        try {
            while (this.actual) {
                if (this.slots && this.upstream) {
                    const count = this.slots;
                    this.slots = 0;
                    this.outstanding += count;
                    this.upstream.request(count);
                }
                for (let n = this.refills.size; this.actual && n > 0; n--) {
                    const inner = this.refills.poll();
                    if (!inner.done) {
                        inner.consumed -= this.limit;
                        inner.fetch(this.limit);
                    }
                }
                for (let n = this.ready.size; this.actual && this.requested && n > 0; n--) {
                    const inner = this.ready.poll();
                    const value = inner.queue.poll();
                    if (inner.queue.size) this.ready.push(inner);
                    this.deliver(inner, value);
                    if (inner.done && !inner.queue.size) this.finish(inner);
                }
                if (this.actual && this.done && !this.active.size) {
                    const actual = this.actual;
                    this.cancel();
                    actual.onComplete();
                    return;
                }
                if (!(this.slots && this.upstream) && !this.refills.size && !(this.ready.size && this.requested)) break;
            }
        } catch (error) {
            this.fail(error);
        } finally {
            this.draining = false;
        }
    }
}

/** A single request window, with a lazy backing array only when buffering is necessary. */
class Inner<T, R> implements CoreSubscriber<R> {
    /** Values waiting for downstream demand or for an earlier inner to finish. */
    public readonly queue = new Fifo<R>();
    /** Values delivered since the previous refill. */
    public consumed = 0;
    /** Whether no more items can arrive. */
    public done = false;
    /** Requested but not yet received from this inner source. */
    private outstanding = 0;
    /** The live subscription, cleared even when a completed inner still has buffered values. */
    private upstream: Subscription | undefined;

    /** Binds this inner to one outer slot. */
    public constructor(private parent: MergeSubscriber<T, R> | undefined) {}

    /** Propagates downstream context through the mapping boundary. */
    public currentContext(): Context {
        return this.parent?.currentContext() ?? Context.empty();
    }

    /** Rejects a late or duplicate handshake, including one after outer cancellation. */
    public onSubscribe(subscription: Subscription): void {
        if (!this.parent || this.upstream) {
            cancelSafely(subscription);
            return;
        }
        this.upstream = subscription;
        this.parent.startInner(this);
    }

    /** Counts credit before entering the potentially synchronous publisher. */
    public fetch(n: number): void {
        this.outstanding += n;
        try {
            this.upstream?.request(n);
        } catch (error) {
            this.parent?.fail(error);
        }
    }

    /** Bounds queued items even when a publisher violates Reactive Streams demand. */
    public onNext(value: R): void {
        const parent = this.parent;
        if (!parent) return;
        if (!this.outstanding) {
            discardHook(this.currentContext())?.(value);
            parent.fail(new RangeError("flatMap inner source exceeded its requested prefetch"));
            return;
        }
        this.outstanding--;
        parent.accept(this, value);
    }

    /** Fails fast without asking the already terminated publisher to cancel. */
    public onError(error: unknown): void {
        this.done = true;
        this.upstream = undefined;
        this.parent?.fail(error);
    }

    /** Gives the outer a chance to release this slot once all buffered items are delivered. */
    public onComplete(): void {
        const parent = this.parent;
        this.done = true;
        this.parent = this.upstream = undefined;
        parent?.finish(this);
    }

    /** Disconnects before cancelling, since a custom cancel implementation can reenter. */
    public release(discard: Discard | undefined): void {
        const upstream = this.upstream;
        this.done = true;
        this.parent = this.upstream = undefined;
        cancelSafely(upstream);
        if (discard) {
            while (this.queue.size) discard(this.queue.poll());
        }
        this.queue.clear();
    }
}

/** A failing cancellation hook must not strand the other live publishers. */
export function cancelSafely(subscription: Subscription | undefined): void {
    try {
        subscription?.cancel();
    } catch {
        // Cancellation is best effort.
    }
}
