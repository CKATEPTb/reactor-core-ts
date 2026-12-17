/**
 * @packageDocumentation
 * Per-subscriber demand, replay cursors and asynchronous sink delivery.
 */
import {addCap, normalizeRequest, UNBOUNDED_DEMAND} from "@/core/demand.js";
import {Fifo} from "@/internal/async-queue.js";
import {scheduleMicrotask} from "@/internal/microtask.js";
import type {DefaultManySink} from "@/sinks/many.js";
import type {Subscriber} from "@/subscription/subscriber.js";
import type {Subscription} from "@/subscription/subscription.js";

/** One shared history entry, referenced by the sink and unread subscriber cursors. */
export interface ReplayEntry<T> {
    /** The recorded value, including undefined for void streams. */
    value: T;
    /** The next recorded value, linked only when it arrives. */
    next?: ReplayEntry<T>;
}

/** Distinguishes normal completion from an error, even when the error is undefined. */
export type Terminal = "complete" | {error: unknown};

/** Tests all demand before reserving any of it for an all-or-nothing publication. */
export function allReady<T>(subscribers: Set<ManySubscription<T>>): boolean {
    for (const sub of subscribers) {
        if (!sub.ready) return false;
    }
    return true;
}

/** One subscriber's demand and asynchronous delivery state. */
export class ManySubscription<T> implements Subscription {
    /** Number of elements requested but not yet delivered. */
    private demand = 0;
    /** Reserved live values awaiting browser delivery. */
    private pending: Fifo<T> | undefined;
    /** First unread replay entry. No history is copied into a per-reader array. */
    private cursor: ReplayEntry<T> | undefined;
    /** Terminal signal to deliver after accepted data. */
    private terminal: Terminal | undefined;
    /** Keeps at most one drain microtask outstanding per subscriber. */
    private scheduled = false;

    /** Binds this subscription to a downstream and its owning sink. */
    public constructor(
        private actual: Subscriber<T> | undefined,
        private owner: DefaultManySink<T> | undefined
    ) {}

    /** Excludes demand already reserved for asynchronous delivery. */
    public get ready(): boolean {
        return this.demand === UNBOUNDED_DEMAND || this.demand > (this.pending?.size ?? 0);
    }

    /** Increases demand without synchronously invoking user callbacks. */
    public request(n: number): void {
        if (!this.actual) return;
        try {
            this.demand = addCap(this.demand, normalizeRequest(n));
        } catch (error) {
            this.owner?.detach(this);
            this.pending = undefined;
            this.cursor = undefined;
            this.finish({error});
            return;
        }
        this.owner?.resume();
        if (this.cursor || this.pending?.size) this.schedule();
    }

    /** Removes the subscription and releases references even if the disposable remains reachable. */
    public cancel(): void {
        this.owner?.detach(this);
        this.owner = undefined;
        this.actual = undefined;
        this.pending = undefined;
        this.cursor = undefined;
        this.terminal = undefined;
    }

    /** Transfers ownership of the unicast queue without copying a warmup burst. */
    public acceptWarmup(values: Fifo<T>): void {
        this.pending = values;
    }

    /** Reserves one value for delivery in emission order. */
    public push(value: T): void {
        (this.pending ??= new Fifo<T>()).push(value);
        if (!this.scheduled && this.demand) this.schedule();
    }

    /** Wakes a caught-up replay reader or leaves an older unread cursor in place. */
    public replay(entry: ReplayEntry<T>): void {
        this.cursor ??= entry;
        if (!this.scheduled && this.demand) this.schedule();
    }

    /** Retains only the terminal signal after the owner has stopped producing. */
    public finish(terminal: Terminal): void {
        this.owner = undefined;
        this.terminal = terminal;
        this.schedule();
    }

    /** Enqueues a browser microtask for a whole burst of signals. */
    private schedule(): void {
        if (!this.scheduled) {
            this.scheduled = true;
            scheduleMicrotask(this.drain);
        }
    }

    /** Drains a bounded batch and respects cancellation from inside onNext. */
    private readonly drain = (): void => {
        let remaining = 256;
        while (this.actual && this.demand && remaining-- && (this.cursor || this.pending?.size)) {
            const actual = this.actual;
            let value: T;
            if (this.cursor) {
                value = this.cursor.value;
                this.cursor = this.cursor.next;
            } else {
                value = this.pending!.poll();
            }
            if (this.demand !== UNBOUNDED_DEMAND) this.demand--;
            try {
                actual.onNext(value);
            } catch (error) {
                this.cancel();
                actual.onError(error);
                return;
            }
        }
        this.scheduled = false;
        if (!this.actual) return;
        if (this.cursor || this.pending?.size) {
            if (this.demand) this.schedule();
        } else if (this.terminal) {
            const terminal = this.terminal;
            const actual = this.actual;
            this.cancel();
            if (terminal === "complete") actual.onComplete();
            else actual.onError(terminal.error);
        }
    };
}
