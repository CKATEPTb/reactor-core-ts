/**
 * @packageDocumentation
 * Work sharing on a single browser event loop. Each rail owns independent
 * operator state and demand. Subscribing to the view merges its output.
 */
import {Context} from "@/context/context.js";
import {addCap, normalizeRequest, UNBOUNDED_DEMAND} from "@/core/demand.js";
import {Flux} from "@/publisher/flux.js";
import {subscriberContext} from "@/publisher/operators/lift.js";
import type {PublisherInput} from "@/publisher/types.js";
import type {Scheduler} from "@/schedulers/types.js";
import type {CoreSubscriber} from "@/subscription/core-subscriber.js";
import type {Subscriber} from "@/subscription/subscriber.js";
import type {Subscription} from "@/subscription/subscription.js";

/** Rail and buffer counts must be usable as array lengths. */
function positive(n: number): number {
    if (!Number.isInteger(n) || n < 1 || n > 0x7fffffff) {
        throw new RangeError("Parallelism and prefetch must be positive 32-bit integers");
    }
    return n;
}

/** One source subscription and one set of rails per consumer. */
type Build<T> = (prefetch: number) => Flux<T>;

/** A rail transformation whose input and output types were checked at assembly. */
type RailStep = (rail: Flux<unknown>) => Flux<unknown>;

/** Persistent rail programs can be forked and materialized without recursive calls. */
class RailPlan {
    /** In execution order after the first subscription. */
    private steps: RailStep[] | undefined;

    /** Keep only the previous transformations, never their intermediate Flux wrappers. */
    public constructor(private previous: RailPlan | undefined, private readonly step: RailStep) {}

    /** Compile once, sharing any previously materialized prefix. */
    public apply(input: Flux<unknown>): Flux<unknown> {
        if (!this.steps) {
            const reverse: RailStep[] = [];
            for (let node: RailPlan | undefined = this; node; node = node.previous) {
                if (node.steps) {
                    for (let i = node.steps.length - 1; i >= 0; i--) reverse.push(node.steps[i]!);
                    break;
                }
                reverse.push(node.step);
            }
            this.previous = undefined;
            this.steps = reverse.reverse();
        }
        for (const step of this.steps) input = step(input);
        return input;
    }
}

/** A Flux-compatible view with explicit rail scheduling and bounded merging. */
export class ParallelFlux<T> extends Flux<T> {
    /** Merged view for ordinary Flux operators, subscribers and async iterators. */
    private readonly merged: Flux<T>;

    /** Defer the allocation of rails until the first subscription. */
    private constructor(
        private readonly source: Flux<unknown>,
        private readonly railCount: number,
        private readonly prefetch: number,
        private readonly plan?: RailPlan
    ) {
        const build: Build<T> = mergePrefetch => Flux.from<T>({
            /** A fresh splitter per subscription prevents cross-talk between consumers. */
            subscribe(actual) {
                const split = new Split(source, railCount, prefetch, subscriberContext(actual));
                const inputs = new Array<Flux<T>>(railCount);
                for (let i = 0; i < railCount; i++) {
                    const input = Flux.from<unknown>(split.add());
                    inputs[i] = (plan ? plan.apply(input) : input) as Flux<T>;
                }
                // The merge coordinator bounds each rail and handles downstream cancellation.
                Flux.fromArray(inputs).flatMap<T>(input => input, railCount, mergePrefetch).subscribe(actual);
            }
        });
        const merged = build(32);
        super((signal, context) => merged.iterate(signal, context));
        this.merged = merged;
        this.build = build;
    }

    /** Rebuilds the merged boundary with a custom prefetch. */
    private readonly build: Build<T>;

    /** Start with a conservative number of logical lanes, independent of CPU core count. */
    public static split<T>(source: Flux<T>, parallelism = 4, prefetch = 256): ParallelFlux<T> {
        return new ParallelFlux<T>(source, positive(parallelism), positive(prefetch));
    }

    /** Direct demand and cancellation are preserved across the implicit merge. */
    protected override subscribeActual(actual: Subscriber<T>): void {
        this.merged.subscribe(actual);
    }

    /** Returns the number of logical rails. */
    public parallelism(): number {
        return this.railCount;
    }

    /** Merge available results without waiting for earlier asynchronous work to finish. */
    public sequential(prefetch = 32): Flux<T> {
        return prefetch === 32 ? this.merged : this.build(positive(prefetch));
    }

    /** Add an operation to each rail, sharing immutable assembly across subscriptions. */
    private perRail<R>(step: (rail: Flux<T>) => Flux<R>): ParallelFlux<R> {
        const plan = new RailPlan(this.plan, step as RailStep);
        return new ParallelFlux<R>(this.source, this.railCount, this.prefetch, plan);
    }

    /** Each rail independently schedules up to its configured prefetch. */
    public runOn(scheduler: Scheduler, prefetch = 256): ParallelFlux<T> {
        positive(prefetch);
        return this.perRail(rail => rail.publishOn(scheduler, prefetch));
    }

    /** Map values on their current rail. */
    public override map<R>(mapper: (value: T) => R): ParallelFlux<R> {
        return this.perRail(rail => rail.map(mapper));
    }

    /** Filter values on their current rail. */
    public override filter(predicate: (value: T) => boolean): ParallelFlux<T> {
        return this.perRail(rail => rail.filter(predicate));
    }

    /** Drop nullish mapping results before the rail merge. */
    public override mapNotNull<R>(mapper: (value: T) => R | null | undefined): ParallelFlux<R> {
        return this.perRail(rail => rail.mapNotNull(mapper));
    }

    /** Run the callback before the rail merge. */
    public override doOnNext(callback: (value: T) => void): ParallelFlux<T> {
        return this.perRail(rail => rail.doOnNext(callback));
    }

    /** Observe per-rail demand, including the initial merge prefetch. */
    public override doOnRequest(callback: (n: number) => void): ParallelFlux<T> {
        return this.perRail(rail => rail.doOnRequest(callback));
    }

    /** Overlap asynchronous work. By default each rail has one active inner. */
    public override flatMap<R>(
        mapper: (value: T) => PublisherInput<R>, concurrency = 1, prefetch = 32
    ): ParallelFlux<R> {
        positive(concurrency);
        positive(prefetch);
        return this.perRail(rail => rail.flatMap(mapper, concurrency, prefetch));
    }

    /** Preserve each rail's own order while allowing other rails to progress. */
    public override concatMap<R>(mapper: (value: T) => PublisherInput<R>): ParallelFlux<R> {
        return this.flatMap(mapper, 1);
    }
}

/** A single-use rail. The parent chooses among rails with outstanding demand. */
class Rail implements Subscription {
    /** Data consumer, detached at termination. */
    public actual: Subscriber<unknown> | undefined;
    /** Local demand independent of the other lanes. */
    public credit = 0;

    /** Only the merger creates subscribers to this input. */
    public constructor(private readonly split: Split) {}

    /** Wait for all rails before requesting the first value, even from a synchronous source. */
    public subscribe(actual: Subscriber<unknown>): void {
        this.actual = actual;
        actual.onSubscribe(this);
        this.split.ready();
    }

    /** Wake a stalled source when this rail becomes available. */
    public request(n: number): void {
        if (!this.actual) return;
        try {
            this.credit = addCap(this.credit, normalizeRequest(n));
        } catch (error) {
            this.split.onError(error);
            return;
        }
        this.split.refill();
    }

    /** Release the rail and propagate the last cancellation upstream. */
    public cancel(): void {
        if (!this.actual) return;
        this.actual = undefined;
        this.credit = 0;
        this.split.remove();
    }
}

/** Dispatches directly to available rails instead of maintaining an additional queue. */
class Split implements CoreSubscriber<unknown> {
    /** Active and cancelled rails in round-robin order. */
    private readonly rails: Rail[] = [];
    /** Cursor advances even if a callback replenishes credit synchronously. */
    private cursor = 0;
    /** Connected source until termination. */
    private upstream: Subscription | undefined;
    /** Number of rails that have not completed their onSubscribe handshake. */
    private waiting: number;
    /** Number of rails still connected. */
    private active: number;
    /** Total demand already reserved at the source. */
    private outstanding = 0;
    /** Serialize reentrant requests. */
    private requesting = false;

    /** All rails share their downstream's context. */
    public constructor(
        private source: Flux<unknown> | undefined, count: number,
        private readonly prefetch: number, private context: Context
    ) {
        this.active = this.waiting = count;
    }

    /** Register a new input before assembly of its operators. */
    public add(): Rail {
        const rail = new Rail(this);
        this.rails.push(rail);
        return rail;
    }

    /** Connect exactly once after all subscribers have registered. */
    public ready(): void {
        if (--this.waiting || !this.active) return;
        const source = this.source!;
        this.source = undefined;
        try {
            source.subscribe(this);
        } catch (error) {
            this.onError(error);
        }
    }

    /** Preserve context and discard hooks at the shared boundary. */
    public currentContext(): Context {
        return this.context;
    }

    /** Reject a late or duplicate connection. */
    public onSubscribe(subscription: Subscription): void {
        if (this.upstream || !this.active) {
            subscription.cancel();
            return;
        }
        this.upstream = subscription;
        this.refill();
    }

    /** Request at most one window and never more than the available rail credit. */
    public refill(): void {
        if (this.requesting || this.outstanding || !this.upstream) return;
        this.requesting = true;
        try {
            while (this.upstream && !this.outstanding) {
                let demand = 0;
                for (const rail of this.rails) {
                    demand += rail.credit;
                    if (demand >= this.prefetch) break;
                }
                if (!demand) break;
                this.outstanding = Math.min(demand, this.prefetch);
                this.upstream.request(this.outstanding);
            }
        } catch (error) {
            this.onError(error);
        } finally {
            this.requesting = false;
        }
    }

    /** Skip busy rails, so a slow request cannot block a different rail. */
    public onNext(value: unknown): void {
        if (!this.active) return;
        if (this.outstanding > 0) {
            for (let i = 0; i < this.rails.length; i++) {
                const rail = this.rails[this.cursor]!;
                this.cursor = (this.cursor + 1) % this.rails.length;
                if (!rail.credit || !rail.actual) continue;
                if (rail.credit !== UNBOUNDED_DEMAND) rail.credit--;
                rail.actual.onNext(value);
                if (--this.outstanding === 0) this.refill();
                return;
            }
        }
        this.onError(new RangeError("Parallel source emitted without demand"));
    }

    /** The last rail releases the shared upstream. */
    public remove(): void {
        if (--this.active === 0) {
            const upstream = this.upstream;
            this.source = this.upstream = undefined;
            this.context = Context.empty();
            this.rails.length = 0;
            upstream?.cancel();
        }
    }

    /** Terminate the entire group and cancel any remaining work on the first failure. */
    public onError(error: unknown): void {
        const upstream = this.upstream;
        this.source = this.upstream = undefined;
        upstream?.cancel();
        for (const rail of this.rails) {
            const actual = rail.actual;
            rail.cancel();
            actual?.onError(error);
        }
    }

    /** Complete each rail and let the bounded merger drain outstanding results. */
    public onComplete(): void {
        this.upstream = undefined;
        for (const rail of this.rails) {
            const actual = rail.actual;
            rail.cancel();
            actual?.onComplete();
        }
    }
}
