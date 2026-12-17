/**
 * @packageDocumentation
 * Demand-aware browser sinks with batched, asynchronous signal delivery.
 */
import {UNBOUNDED_DEMAND} from "@/core/demand.js";
import {Fifo} from "@/internal/async-queue.js";
import {scheduleMicrotask} from "@/internal/microtask.js";
import {Flux} from "@/publisher/flux.js";
import type {PublisherInput} from "@/publisher/types.js";
import {SignalType} from "@/signal/signal-type.js";
import {type EmitFailureHandler, EmitFailureHandlers, EmissionException, emitOrThrow, EmitResult, type ManySink} from "@/sinks/types.js";
import {allReady, ManySubscription, type ReplayEntry, type Terminal} from "@/sinks/subscribers.js";
import type {Subscriber} from "@/subscription/subscriber.js";
import type {Subscription} from "@/subscription/subscription.js";

/** Delivery modes supported by many-valued sinks. */
type ManyMode = "unicast" | "unicast-error" | "multicast-buffer" | "multicast-all" | "multicast-best" | "replay";

/** Configuration for a many-valued sink implementation. */
export interface ManyOptions<T> {
    /** Delivery mode used by the sink. */
    mode: ManyMode;
    /** Maximum number of replayed values retained in history. */
    replayLimit?: number;
    /** Initial value replayed by latest-or-default sinks. */
    latestDefault?: T;
    /** Maximum shared backlog awaiting the slowest multicast subscriber. */
    bufferSize?: number;
    /** Shuts down a buffered multicast sink once all subscribers have cancelled. */
    autoCancel?: boolean;
}

/** Default implementation for unicast, multicast and replay many-valued sinks. */
export class DefaultManySink<T> implements ManySink<T> {
    /** Active subscribers. Never allocated for a sink without a listener. */
    private subscribers: Set<ManySubscription<T>> | undefined;
    /** Avoids allocating a Set iterator per notification in the common single-reader case. */
    private soleReader: ManySubscription<T> | undefined;
    /** Warmup queue and shared backlog waiting for demand from all listeners. */
    private pending: Fifo<T> | undefined;
    /** Oldest value visible to a newly attached replay subscriber. */
    private history: ReplayEntry<T> | undefined;
    /** Newest replay entry. */
    private tail: ReplayEntry<T> | undefined;
    /** Count of replay entries still visible to new subscribers. */
    private historySize = 0;
    /** Cached completion or failure for late subscribers. */
    private terminal: Terminal | undefined;
    /** Indicates that a single-use or auto-cancelling sink has shut down. */
    private cancelled = false;
    /** Tracks whether a unicast sink has accepted its single subscriber. */
    private unicastAttached = false;
    /** Delivery policy without a retained reference to the original default value. */
    private readonly mode: ManyMode;
    /** Replay history limit; active readers keep their own cursor. */
    private readonly replayLimit: number;
    /** Initial upstream multicast request. */
    private readonly bufferSize: number;
    /** Effective capacity after Reactor's small-queue rounding. */
    private readonly capacity: number;
    /** Reactor distinguishes cancelling an unused multicast queue from one that has warmed up. */
    private warmed = false;
    /** Stops buffering on cancellation of the last multicast subscriber. */
    private readonly autoCancel: boolean;
    /** Subscription held by the optional upstream bridge. */
    private upstream: Subscription | undefined;
    /** Replenishment credits coalesced outside the publisher's onNext stack. */
    private refill = 0;

    /** Creates a many-valued sink with the provided delivery mode. */
    public constructor(options: ManyOptions<T>) {
        this.mode = options.mode;
        this.replayLimit = options.replayLimit ?? Infinity;
        this.bufferSize = options.bufferSize ?? 256;
        this.autoCancel = options.autoCancel ?? true;
        if (!Number.isSafeInteger(this.bufferSize) || this.bufferSize <= 0 || this.bufferSize > 0x7fffffff) {
            throw new RangeError("bufferSize must be a strictly positive integer");
        }
        this.capacity = multicastCapacity(this.bufferSize);
        if ("latestDefault" in options) {
            this.remember(options.latestDefault);
        }
    }

    /** Preserves native demand while allowing explicit iteration through the Flux adapter. */
    public asFlux(): Flux<T> {
        return Flux.from<T>({subscribe: subscriber => this.attach(subscriber)});
    }

    /** Attempts to emit a value to current subscribers. */
    public tryEmitNext(value: T): EmitResult {
        if (this.terminal) return EmitResult.FAIL_TERMINATED;
        if (this.cancelled) {
            // A warmed auto-cancelled multicast accepts and immediately discards, without retaining new values.
            return this.warmed ? EmitResult.OK : EmitResult.FAIL_CANCELLED;
        }
        const subscribers = this.subscribers;
        const only = this.soleReader;
        if (this.mode === "replay") {
            const entry = this.remember(value);
            if (only) only.replay(entry);
            else if (subscribers) {
                for (const sub of subscribers) sub.replay(entry);
            }
            return EmitResult.OK;
        }
        if (only && this.mode !== "multicast-buffer") {
            if (this.mode !== "unicast" && !only.ready) return EmitResult.FAIL_OVERFLOW;
            only.push(value);
            return EmitResult.OK;
        }
        if (this.mode === "multicast-buffer") {
            this.warmed = true;
            if (!subscribers || !allReady(subscribers)) {
                if (this.pending && this.pending.size >= this.capacity) {
                    return subscribers ? EmitResult.FAIL_OVERFLOW : EmitResult.FAIL_ZERO_SUBSCRIBER;
                }
                (this.pending ??= new Fifo<T>()).push(value);
                return EmitResult.OK;
            }
        }
        if (!subscribers) {
            if (this.mode !== "unicast") return EmitResult.FAIL_ZERO_SUBSCRIBER;
            (this.pending ??= new Fifo<T>()).push(value);
            return EmitResult.OK;
        }
        if (this.mode === "multicast-all" && !allReady(subscribers)) {
            return EmitResult.FAIL_OVERFLOW;
        }
        let accepted = false;
        for (const sub of subscribers) {
            if ((this.mode === "multicast-best" || this.mode === "unicast-error") && !sub.ready) continue;
            sub.push(value);
            accepted = true;
        }
        return accepted ? EmitResult.OK : EmitResult.FAIL_OVERFLOW;
    }

    /** Attempts to complete this sink. */
    public tryEmitComplete(): EmitResult {
        return this.terminate("complete");
    }

    /** Attempts to fail this sink. */
    public tryEmitError(error: unknown): EmitResult {
        return this.terminate({error});
    }

    /** Emits a value or delegates failure handling to the provided handler. */
    public emitNext(value: T, handler: EmitFailureHandler = EmitFailureHandlers.FAIL_FAST): void {
        let result: EmitResult;
        do {
            result = this.tryEmitNext(value);
            if (result === EmitResult.OK) return;
        } while (handler(SignalType.NEXT, result));
        if (result === EmitResult.FAIL_OVERFLOW) this.emitError(new EmissionException(result), handler);
        if (result === EmitResult.FAIL_NON_SERIALIZED) throw new EmissionException(result);
    }

    /** Completes this sink or delegates failure handling to the provided handler. */
    public emitComplete(handler: EmitFailureHandler = EmitFailureHandlers.FAIL_FAST): void {
        emitOrThrow(SignalType.COMPLETE, () => this.tryEmitComplete(), handler);
    }

    /** Fails this sink or delegates failure handling to the provided handler. */
    public emitError(error: unknown, handler: EmitFailureHandler = EmitFailureHandlers.FAIL_FAST): void {
        emitOrThrow(SignalType.ERROR, () => this.tryEmitError(error), handler, error);
    }

    /** Returns the current number of active subscribers. */
    public currentSubscriberCount(): number {
        return this.subscribers?.size ?? 0;
    }

    /** Bridges an upstream publisher, limiting initial multicast prefetch to the shared buffer. */
    public subscribeTo(source: PublisherInput<T>): void {
        Flux.from(source).subscribe({
            onSubscribe: subscription => {
                if (this.upstream || this.terminal || this.cancelled) {
                    subscription.cancel();
                    return;
                }
                this.upstream = subscription;
                subscription.request(this.mode === "multicast-buffer" ? this.bufferSize : UNBOUNDED_DEMAND);
            },
            onNext: value => {
                this.emitNext(value);
                if (this.mode === "multicast-buffer" && !this.pending?.size) this.replenish(1);
            },
            onError: error => this.tryEmitError(error),
            onComplete: () => this.tryEmitComplete()
        });
    }

    /** Handles an emission failure and returns false to fail fast by default. */
    public onEmitFailure(_signalType: SignalType, _emitResult: EmitResult): boolean {
        return false;
    }

    /** Attaches before onSubscribe so synchronous request, cancellation and emission all see the subscription. */
    private attach(actual: Subscriber<T>): void {
        const sub = new ManySubscription(actual, this);
        if (this.unicastAttached) {
            sub.finish({error: new Error("Unicast sink allows only one subscriber")});
        } else if (this.cancelled) {
            sub.finish("complete");
        } else {
            if (this.mode === "unicast" || this.mode === "unicast-error") {
                this.unicastAttached = true;
                if (this.pending) {
                    sub.acceptWarmup(this.pending);
                    this.pending = undefined;
                }
            }
            if (this.history) sub.replay(this.history);
            if (this.terminal && !this.pending?.size) {
                sub.finish(this.terminal);
            } else {
                const subscribers = this.subscribers ??= new Set();
                subscribers.add(sub);
                this.soleReader = subscribers.size === 1 ? sub : undefined;
            }
        }
        try {
            actual.onSubscribe(sub);
        } catch (error) {
            sub.cancel();
            throw error;
        }
    }

    /** Removes cancelled listeners and releases pending data when the sink cannot be reused. */
    public detach(sub: ManySubscription<T>): void {
        const subscribers = this.subscribers;
        if (!subscribers?.delete(sub)) return;
        this.soleReader = subscribers.size === 1 ? subscribers.values().next().value : undefined;
        if (subscribers.size === 0) {
            this.subscribers = undefined;
            if (this.unicastAttached || (this.mode === "multicast-buffer" && this.autoCancel)) {
                this.cancelled = true;
                this.pending = undefined;
                this.cancelUpstream();
            }
        } else {
            this.resume();
        }
    }

    /** Releases buffered multicast values to all subscribers at the slowest requested rate. */
    public resume(): void {
        const subscribers = this.subscribers;
        const pending = this.pending;
        if (!pending?.size || !subscribers) return;
        let released = 0;
        while (pending.size && allReady(subscribers)) {
            const value = pending.poll();
            for (const sub of subscribers) sub.push(value);
            released++;
        }
        if (this.terminal && !pending.size) this.finishSubscribers(this.terminal);
        if (released) this.replenish(released);
    }

    /** Requests the next batch without recursion into a synchronous publisher. */
    private replenish(count: number): void {
        if (!this.upstream) return;
        this.refill += count;
        if (this.refill === count) {
            scheduleMicrotask(() => {
                const demand = this.refill;
                this.refill = 0;
                this.upstream?.request(demand);
            });
        }
    }

    /** Accepts a single terminal signal and preserves ordered delivery after buffered data. */
    private terminate(terminal: Terminal): EmitResult {
        if (this.terminal) return EmitResult.FAIL_TERMINATED;
        if (this.cancelled && this.mode !== "multicast-buffer") return EmitResult.FAIL_CANCELLED;
        if (this.mode === "unicast-error" && !this.subscribers) return EmitResult.FAIL_ZERO_SUBSCRIBER;
        this.terminal = terminal;
        this.cancelUpstream();
        if (this.mode === "multicast-buffer" && terminal !== "complete") {
            this.pending = undefined;
        }
        if (!this.pending?.size) this.finishSubscribers(terminal);
        return EmitResult.OK;
    }

    /** Detaches active subscribers once the shared backlog has been handed off. */
    private finishSubscribers(terminal: Terminal): void {
        if (!this.subscribers) return;
        for (const sub of this.subscribers) sub.finish(terminal);
        this.soleReader = undefined;
        this.subscribers = undefined;
    }

    /** Stops an upstream bridge after termination or auto-cancellation. */
    private cancelUpstream(): void {
        const upstream = this.upstream;
        this.upstream = undefined;
        upstream?.cancel();
    }

    /** Appends once for every reader, dropping the oldest sink reference at the history limit. */
    private remember(value: T): ReplayEntry<T> {
        const entry = {value};
        if (this.tail) this.tail.next = entry;
        else this.history = entry;
        this.tail = entry;
        if (this.historySize === this.replayLimit) this.history = this.history!.next;
        else this.historySize++;
        return entry;
    }
}

/** Follows Reactor's small-queue rounding without allocating ahead of actual demand. */
function multicastCapacity(size: number): number {
    if (size === 1 || size === 256) return size;
    // Queues.get switches to an unbounded queue here. Keep the requested cap in a browser.
    if (size > 10_000_000) return size;
    return 2 ** Math.ceil(Math.log2(Math.max(8, size)));
}
