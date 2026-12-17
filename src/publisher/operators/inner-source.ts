/**
 * @packageDocumentation
 * Direct adapter for already running promises returned by mapping functions.
 */
import {isAsyncIterable, isIterable} from "@/internal/iterable.js";
import {Flux} from "@/publisher/flux.js";
import type {Publisher} from "@/publisher/publisher.js";
import type {PublisherInput} from "@/publisher/types.js";
import type {Subscriber} from "@/subscription/subscriber.js";
import type {Subscription} from "@/subscription/subscription.js";

/** Keeps Flux.from precedence for objects that implement both then and another protocol. */
export function innerSource<R>(input: PublisherInput<R>): Flux<R> | PromiseLike<R> {
    if (input instanceof Flux) return input;
    if (input != null && typeof (input as Publisher<R>).subscribe !== "function" &&
        !isAsyncIterable(input) && !isIterable(input) && typeof (input as PromiseLike<R>).then === "function") {
        return input as PromiseLike<R>;
    }
    return Flux.from(input);
}

/** Forwards publishers directly and observes started promises even before the first request. */
export function subscribeInner<R>(source: Flux<R> | PromiseLike<R>, actual: Subscriber<R>): void {
    if (source instanceof Flux) {
        source.subscribe(actual);
    } else {
        const subscription = new PromiseSubscription(actual);
        subscription.observe(source);
        actual.onSubscribe(subscription);
    }
}

/** Holds at most one result. A pending promise retains no subscriber after cancellation. */
class PromiseSubscription<R> implements Subscription {
    /** True after the first positive request from the internal subscriber. */
    private requested = false;
    /** A non-nullish result awaiting demand, following Flux.from(Promise) semantics. */
    private value: R | undefined;

    /** Only the adapter retains the subscriber, never the promise reaction directly. */
    public constructor(private actual: Subscriber<R> | undefined) {}

    /** Observes rejection immediately. Native promises cannot be forcibly aborted. */
    public observe(source: PromiseLike<R>): void {
        void Promise.resolve(source).then(
            value => {
                if (!this.actual) return;
                if (value == null) this.complete();
                else {
                    this.value = value;
                    this.deliver();
                }
            },
            error => {
                const actual = this.actual;
                this.cancel();
                actual?.onError(error);
            }
        );
    }

    /** The owning inner has already validated and accounted for demand. */
    public request(): void {
        this.requested = true;
        this.deliver();
    }

    /** Drops any pending result and disconnects the stream before the promise settles. */
    public cancel(): void {
        this.actual = this.value = undefined;
    }

    /** Clears the result before delivery, so a reentrant request cannot duplicate it. */
    private deliver(): void {
        if (!this.actual || !this.requested || this.value === undefined) return;
        const value = this.value;
        this.value = undefined;
        this.actual.onNext(value);
        this.complete();
    }

    /** Delivers completion unless cancelled from inside onNext. */
    private complete(): void {
        const actual = this.actual;
        this.cancel();
        actual?.onComplete();
    }
}
