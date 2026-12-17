/**
 * @packageDocumentation
 * Synchronous subscriptions for arrays with native iteration.
 */
import {addCap, normalizeRequest, UNBOUNDED_DEMAND} from "@/core/demand.js";
import {scheduleMicrotask} from "@/internal/microtask.js";
import type {Subscriber} from "@/subscription/subscriber.js";
import type {Subscription} from "@/subscription/subscription.js";

/** Distinguishes a parked sparse array entry from the absence of a prefetched item. */
const NO_VALUE = Symbol("no-array-value");

/** Reads the live array in order without allocating an iterator result for each item. */
export class ArraySubscription<T> implements Subscription {
    /** Offset used by the next indexed read. */
    private index = 0;
    /** One item of lookahead, matching the generic iterable subscription. */
    private pending: T | typeof NO_VALUE = NO_VALUE;
    /** Demand remaining on this subscription alone. */
    private credit = 0;
    /** Serializes requests from accessors and downstream handlers. */
    private draining = false;

    /** Retains the shared array only for the lifetime of this subscription. */
    public constructor(private actual: Subscriber<T> | undefined, private items: readonly T[] | undefined) {}

    /** Drains synchronously, merging reentrant requests into the active loop. */
    public request(n: number): void {
        const actual = this.actual;
        const items = this.items;
        if (!actual || !items) return;
        try {
            this.credit = addCap(this.credit, normalizeRequest(n));
        } catch (error) {
            this.cancel();
            if (this.draining) scheduleMicrotask(() => actual.onError(error));
            else actual.onError(error);
            return;
        }
        if (this.draining) return;
        this.draining = true;
        try {
            if (this.pending !== NO_VALUE) {
                const value = this.pending;
                this.pending = NO_VALUE;
                if (this.credit !== UNBOUNDED_DEMAND) this.credit--;
                actual.onNext(value);
            }
            while (this.actual && this.index < items.length) {
                const value = items[this.index++]!;
                // An indexed accessor can cancel or request during the read.
                if (!this.actual) return;
                if (this.credit === 0) {
                    this.pending = value;
                    return;
                }
                if (this.credit !== UNBOUNDED_DEMAND) this.credit--;
                actual.onNext(value);
            }
            if (this.actual) {
                this.cancel();
                actual.onComplete();
            }
        } catch (error) {
            if (this.actual) {
                this.cancel();
                actual.onError(error);
            }
        } finally {
            this.draining = false;
        }
    }

    /** Drops the array, the one prefetched value and the subscriber immediately. */
    public cancel(): void {
        this.actual = this.items = undefined;
        this.pending = NO_VALUE;
    }
}
