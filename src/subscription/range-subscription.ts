/**
 * @packageDocumentation
 * Direct delivery for nonempty Flux.range sources.
 */
import {addCap, normalizeRequest, UNBOUNDED_DEMAND} from "@/core/demand.js";
import {scheduleMicrotask} from "@/internal/microtask.js";
import type {Subscriber} from "@/subscription/subscriber.js";
import type {Subscription} from "@/subscription/subscription.js";

/** Bounded by an offset so adding a large starting value cannot stall the loop. */
export class RangeSubscription implements Subscription {
    /** Zero-based index of the next number. */
    private offset = 0;
    /** Remaining requested values, saturated at infinity. */
    private credit = 0;
    /** Serializes requests made inside onNext. */
    private draining = false;

    /** Each subscriber owns its own position and outstanding demand. */
    public constructor(
        private actual: Subscriber<number> | undefined,
        private readonly start: number,
        private readonly count: number
    ) {}

    /** A nested request only updates credit, even for one-at-a-time consumers. */
    public request(n: number): void {
        const actual = this.actual;
        if (!actual) return;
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
            while (this.actual && this.credit > 0) {
                if (this.credit !== UNBOUNDED_DEMAND) this.credit--;
                actual.onNext(this.start + this.offset++);
                if (this.offset === this.count) {
                    if (this.actual) {
                        this.actual = undefined;
                        actual.onComplete();
                    }
                    break;
                }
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

    /** Stops an active loop and releases the downstream before any further callback. */
    public cancel(): void {
        this.actual = undefined;
    }
}
