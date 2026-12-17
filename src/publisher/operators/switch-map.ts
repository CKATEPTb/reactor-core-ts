/**
 * @packageDocumentation
 * Latest-only publisher switching without a shared queue or retained obsolete tasks.
 */
import {Context} from "@/context/context.js";
import {addCap, normalizeRequest, UNBOUNDED_DEMAND} from "@/core/demand.js";
import {scheduleMicrotask} from "@/internal/microtask.js";
import {Flux} from "@/publisher/flux.js";
import {cancelSafely} from "@/publisher/operators/flat-map.js";
import {innerSource, subscribeInner} from "@/publisher/operators/inner-source.js";
import {subscriberContext} from "@/publisher/operators/lift.js";
import type {PublisherInput} from "@/publisher/types.js";
import type {CoreSubscriber} from "@/subscription/core-subscriber.js";
import type {Subscriber} from "@/subscription/subscriber.js";
import type {Subscription} from "@/subscription/subscription.js";

/** Only the current publisher receives outstanding downstream demand. */
export function switchLatest<T, R>(source: Flux<T>, mapper: (value: T) => PublisherInput<R>): Flux<R> {
    if (typeof mapper !== "function") throw new TypeError("switchMap expects a mapper");
    return Flux.from<R>({
        subscribe: subscriber => new SwitchSubscriber(subscriber, mapper).start(source)
    });
}

/** Subscribes eagerly to the outer sequence, but never prefetches from its current inner. */
class SwitchSubscriber<T, R> implements CoreSubscriber<T>, Subscription {
    /** Outer subscription until it terminates. */
    private upstream: Subscription | undefined;
    /** The only inner allowed to emit. */
    private current: SwitchInner<T, R> | undefined;
    /** Requested but not yet delivered, transferred across switches. */
    private requested = 0;
    /** Prevents recursive requests to a synchronous inner. */
    private requesting = false;
    /** Prevents nested signals inside downstream onNext. */
    private emitting = false;

    /** Holds the downstream until closure and the mapper only until outer completion. */
    public constructor(
        private actual: Subscriber<R> | undefined,
        private mapper: ((value: T) => PublisherInput<R>) | undefined
    ) {}

    /** Converts a thrown subscription failure into a single downstream error. */
    public start(source: Flux<T>): void {
        try {
            source.subscribe(this);
        } catch (error) {
            if (!this.upstream && this.mapper) this.actual?.onSubscribe(this);
            this.fail(error);
        }
    }

    /** Makes downstream context visible to the outer publisher. */
    public currentContext(): Context {
        return this.actual ? subscriberContext(this.actual) : Context.empty();
    }

    /** Requests outer changes even when there is no demand for inner values. */
    public onSubscribe(subscription: Subscription): void {
        if (!this.actual || !this.mapper || this.upstream) {
            cancelSafely(subscription);
            return;
        }
        this.upstream = subscription;
        this.actual.onSubscribe(this);
        try {
            this.upstream?.request(UNBOUNDED_DEMAND);
        } catch (error) {
            this.fail(error);
        }
    }

    /** Detaches the old publisher before invoking user code, including cancellation callbacks. */
    public onNext(value: T): void {
        const mapper = this.mapper;
        if (!mapper) return;
        const previous = this.current;
        const inner = this.current = new SwitchInner(this);
        previous?.cancel();
        if (this.current !== inner) return;
        try {
            const publisher = innerSource(mapper(value));
            if (this.current === inner) subscribeInner(publisher, inner);
        } catch (error) {
            if (this.current === inner) this.fail(error);
        }
    }

    /** Fails on an outer error, cancelling the last active subscription. */
    public onError(error: unknown): void {
        if (!this.mapper) return;
        this.upstream = undefined;
        this.fail(error);
    }

    /** Only the last accepted inner can delay outer completion. */
    public onComplete(): void {
        this.mapper = this.upstream = undefined;
        this.drain();
    }

    /** Transfers newly requested credit without duplicating previous requests. */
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

    /** Cancels both subscriptions and drops the mapper and subscriber immediately. */
    public cancel(): void {
        const upstream = this.upstream;
        const inner = this.current;
        this.actual = this.mapper = this.upstream = this.current = undefined;
        inner?.cancel();
        cancelSafely(upstream);
    }

    /** Releases both ends and preserves signal order even for invalid reentrant requests. */
    public fail(error: unknown): void {
        const actual = this.actual;
        if (!actual) return;
        this.cancel();
        if (this.emitting) scheduleMicrotask(() => actual.onError(error));
        else actual.onError(error);
    }

    /** Delivers an accepted value synchronously and deducts credit before any reentrant switch. */
    public accept(value: R): void {
        if (!this.actual) return;
        if (this.requested !== UNBOUNDED_DEMAND) this.requested--;
        this.emitting = true;
        try {
            this.actual.onNext(value);
        } catch (error) {
            this.fail(error);
        } finally {
            this.emitting = false;
        }
        this.drain();
    }

    /** Drops a completed inner without retaining its last result. */
    public finish(): void {
        this.current = undefined;
        this.drain();
    }

    /** Handles switches and additional requests from inside synchronous callbacks iteratively. */
    public drain(): void {
        if (this.requesting || this.emitting || !this.actual) return;
        this.requesting = true;
        try {
            while (this.current?.requestUpTo(this.requested)) {
                // A reentrant request or replacement can add more work.
            }
            if (this.actual && !this.mapper && !this.current) {
                const actual = this.actual;
                this.cancel();
                actual.onComplete();
            }
        } catch (error) {
            this.fail(error);
        } finally {
            this.requesting = false;
        }
    }
}

/** An inner that drops its owner before cancellation, so stale signals are inert. */
class SwitchInner<T, R> implements CoreSubscriber<R> {
    /** Active inner subscription, cleared on every exit. */
    private upstream: Subscription | undefined;
    /** Credit sent to this particular publisher. */
    private outstanding = 0;

    /** Connects this inner to its owner until replacement or a terminal signal. */
    public constructor(private parent: SwitchSubscriber<T, R> | undefined) {}

    /** Forwards context to context-aware inner publishers. */
    public currentContext(): Context {
        return this.parent?.currentContext() ?? Context.empty();
    }

    /** Rejects a late handshake from an obsolete inner. */
    public onSubscribe(subscription: Subscription): void {
        if (!this.parent || this.upstream) {
            cancelSafely(subscription);
            return;
        }
        this.upstream = subscription;
        this.parent.drain();
    }

    /** Forwards only the difference between outstanding and downstream credit. */
    public requestUpTo(n: number): boolean {
        if (!this.upstream || n <= this.outstanding) return false;
        const request = n - this.outstanding;
        this.outstanding = n;
        try {
            this.upstream.request(request);
        } catch (error) {
            this.parent?.fail(error);
        }
        return true;
    }

    /** Rejects emissions that exceed demand instead of queuing them. */
    public onNext(value: R): void {
        if (!this.parent) return;
        if (!this.outstanding) {
            this.parent.fail(new RangeError("switchMap inner source exceeded demand"));
            return;
        }
        this.outstanding--;
        this.parent.accept(value);
    }

    /** Only the current inner can terminate the stream with an error. */
    public onError(error: unknown): void {
        const parent = this.parent;
        this.parent = this.upstream = undefined;
        parent?.fail(error);
    }

    /** Only the current inner can release the final completion. */
    public onComplete(): void {
        const parent = this.parent;
        this.parent = this.upstream = undefined;
        parent?.finish();
    }

    /** Drops references before user-provided cancellation can reenter. */
    public cancel(): void {
        const upstream = this.upstream;
        this.parent = this.upstream = undefined;
        cancelSafely(upstream);
    }
}
