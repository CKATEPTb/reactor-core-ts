/**
 * @packageDocumentation
 * Direct subscriptions for already known scalar and empty sources.
 */
import {normalizeRequest} from "@/core/demand.js";
import {scheduleMicrotask} from "@/internal/microtask.js";
import type {CoreSubscriber} from "@/subscription/core-subscriber.js";
import type {Subscriber} from "@/subscription/subscriber.js";
import type {Subscription} from "@/subscription/subscription.js";

/** Internal proof that a publisher is a value or empty without user code on subscribe. */
export const SCALAR_VALUE = Symbol("scalar-value");

/** Trusted scalar sources can bypass an inner subscription in flattening operators. */
export interface ScalarSource<T> {
    /** Undefined only for a known empty source. */
    readonly [SCALAR_VALUE]: T | undefined;
}

/** A zero-or-one source needs no iterator, controller, or demand counter. */
export class ScalarSubscription<T> implements Subscription {
    /** Prevents a nested request from completing during onNext. */
    private emitting = false;

    /** Only empty sources use undefined, since just rejects nullish inputs. */
    private constructor(private actual: Subscriber<T> | undefined, private value: T | undefined) {}

    /** Signals a known empty source without demand, unless onSubscribe cancels it. */
    public static subscribe<T>(actual: CoreSubscriber<T>, value: T | undefined): void {
        actual.currentContext?.();
        const subscription = new ScalarSubscription(actual, value);
        actual.onSubscribe(subscription);
        if (value === undefined) subscription.complete();
    }

    /** Delivers the only value once and observes cancellation before completing. */
    public request(n: number): void {
        const actual = this.actual;
        if (!actual) return;
        try {
            normalizeRequest(n);
        } catch (error) {
            this.cancel();
            if (this.emitting) scheduleMicrotask(() => actual.onError(error));
            else actual.onError(error);
            return;
        }
        if (this.emitting) return;
        if (this.value !== undefined) {
            const value = this.value;
            this.value = undefined;
            this.emitting = true;
            try {
                actual.onNext(value);
            } catch (error) {
                if (this.actual) {
                    this.cancel();
                    actual.onError(error);
                }
                return;
            }
        }
        this.complete();
    }

    /** Detaches before invoking the terminal callback. */
    private complete(): void {
        const actual = this.actual;
        this.actual = undefined;
        actual?.onComplete();
    }

    /** Drops the queued scalar and the downstream even before the first request. */
    public cancel(): void {
        this.actual = this.value = undefined;
    }
}
