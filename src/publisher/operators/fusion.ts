/**
 * @packageDocumentation
 * Adjacent synchronous transformations share one subscriber or iterator.
 */
import {Context} from "@/context/context.js";
import {addCap, normalizeRequest, UNBOUNDED_DEMAND} from "@/core/demand.js";
import {throwIfNullish} from "@/errors/helpers.js";
import {type Discard, discardHook} from "@/internal/discard.js";
import {type AnyIterable, EMPTY_ITERABLE, isAsyncIterable} from "@/internal/iterable.js";
import {ITERATION_DEMAND_HINT, iterationDemandHint} from "@/internal/iteration-demand.js";
import {scheduleMicrotask} from "@/internal/microtask.js";
import {Flux} from "@/publisher/flux.js";
import {Mono} from "@/publisher/mono.js";
import type {CoreSubscriber} from "@/subscription/core-subscriber.js";
import {SCALAR_VALUE, type ScalarSource} from "@/subscription/scalar-subscription.js";
import type {Subscriber} from "@/subscription/subscriber.js";
import type {Subscription} from "@/subscription/subscription.js";

/** Both predicate codes have the low bit set, with the same dispatch after binding. */
const OP = {map: 0, filter: 1, peek: 2, localFilter: 3, mapNotNull: 4} as const;

/** A callback's input type is checked before the intermediate types are erased. */
type Run = (value: unknown) => unknown;

/** Ordinary callbacks are shared, subscription-local predicate factories are bound on use. */
type Kind = Exclude<keyof typeof OP, "localFilter">;

/** Compact, immutable instructions in source order. */
interface Program {
    /** Operation corresponding to each callback. */
    readonly ops: readonly number[];
    /** Callback table, copied only for stateful pipelines. */
    readonly calls: readonly Run[];
    /** Whether any stage requires subscriber-local state. */
    readonly local: boolean;
}

/** Private marker for an item rejected by a predicate. */
const DROP = Symbol("filtered");

/** Uncancellable terminal reductions have no external subscription or signal. */
const TERMINAL = {aborted: false};

/** Continuation applies to individual operator callbacks, never an upstream terminal error. */
export const CONTINUE_ON_ERROR = Symbol("onErrorContinue");

/** Receives the input of the failing stage, which can differ from the original source type. */
type Recovery = (error: unknown, input: unknown) => void;

/** Appends a transformation without mutating any previously assembled publisher. */
export function fuseFlux<T, R>(source: Flux<T>, kind: Kind, run: (value: T) => unknown): Flux<R> {
    return new FusedFlux<R>(new Pipeline(source, kind, run as Run));
}

/** Creates one predicate per subscription or iteration, never per value or globally. */
export function fuseLocalFilter<T>(source: Flux<T>, create: () => (value: T) => boolean): Flux<T> {
    return new FusedFlux<T>(new Pipeline(source, "localFilter", create));
}

/** Preserves the Mono API and its source's zero-or-one guarantee. */
export function fuseMono<T, R>(source: Mono<T>, kind: Kind, run: (value: T) => unknown): Mono<R> {
    return new FusedMono<R>(new Pipeline(source, kind, run as Run));
}

/**
 * Each append allocates one node. First use compiles a branch iteratively and
 * releases its prefix. Previously compiled prefixes remain safe to reuse.
 */
class Pipeline {
    /** First publisher outside this group of transformations. */
    public readonly source: Flux<unknown>;
    /** Previous steps until this branch has been compiled. */
    private previous: Pipeline | undefined;
    /** Number of callbacks in this branch. */
    private readonly length: number;
    /** Numeric instruction for the last callback. */
    private readonly op: number;
    /** Never contains bound state from a particular subscription. */
    private compiled: Program | undefined;

    /** Stores the callback inline without retaining a separate object per step. */
    public constructor(source: Flux<unknown>, kind: keyof typeof OP, private readonly run: Run) {
        throwIfNullish(run, kind);
        this.op = OP[kind];
        this.previous = source instanceof FusedFlux || source instanceof FusedMono ? source.pipeline : undefined;
        this.source = this.previous?.source ?? source;
        this.length = (this.previous?.length ?? 0) + 1;
    }

    /** Materializes the instruction and callback tables once per branch. */
    private compile(): Program {
        const ops = new Array<number>(this.length);
        const calls = new Array<Run>(this.length);
        let local = false;
        for (let node: Pipeline | undefined = this; node; node = node.previous) {
            if (node.compiled) {
                for (let i = 0; i < node.length; i++) {
                    ops[i] = node.compiled.ops[i]!;
                    calls[i] = node.compiled.calls[i]!;
                }
                local ||= node.compiled.local;
                break;
            }
            ops[node.length - 1] = node.op;
            calls[node.length - 1] = node.run;
            local ||= node.op === OP.localFilter;
        }
        this.previous = undefined;
        return {ops, calls, local};
    }

    /** Bind only the predicates that depend on the subscription's history. */
    private steps(): Program {
        const program = this.compiled ??= this.compile();
        if (!program.local) return program;
        const {ops} = program;
        const calls = program.calls.slice();
        for (let i = 0; i < ops.length; i++) {
            if (ops[i] === OP.localFilter) calls[i] = (calls[i] as () => Run)();
        }
        return {ops, calls, local: true};
    }

    /** Connects the upstream directly to preserve synchronous demand and context. */
    public subscribe(subscriber: Subscriber<unknown>): void {
        this.source.subscribe(new PipelineSubscriber(subscriber, this.steps()));
    }

    /** Bypass handshake allocation only for known pure sources with no intervening boundary. */
    public scalar<T>(array: true): Promise<T[]> | undefined;
    /** Preserve thenable assimilation for a single-value terminal. */
    public scalar<T>(array: false): Promise<T | undefined> | undefined;
    /** Empty and filtered values differ from an explicit undefined returned by a mapper. */
    public scalar<T>(array: boolean): Promise<T[] | T | undefined> | undefined {
        if (!(SCALAR_VALUE in this.source)) return;
        const input = (this.source as ScalarSource<unknown>)[SCALAR_VALUE];
        try {
            const result = input === undefined ? DROP : evaluate(this.steps(), input, TERMINAL);
            if (array) return Promise.resolve(result === DROP ? [] : [result as T]);
            return Promise.resolve(result === DROP ? undefined : result as T);
        } catch (error) {
            return Promise.reject(error);
        }
    }

    /** Uses one generator for the entire group, preserving synchronous sources. */
    public iterate<T>(signal: AbortSignal, context: Context): AnyIterable<T> {
        const input = this.source.iterate(signal, context);
        if (input === EMPTY_ITERABLE) return EMPTY_ITERABLE;
        const steps = this.steps();
        const discard = discardHook(context);
        const recover = context.getOrDefault<Recovery | undefined>(CONTINUE_ON_ERROR, undefined);
        if (isAsyncIterable(input)) {
            return (async function* () {
                for await (const item of input) {
                    if (signal.aborted) return;
                    const value = evaluate(steps, item, signal, discard, recover);
                    if (signal.aborted) return;
                    if (value !== DROP) yield value as T;
                }
            })();
        }
        return (function* () {
            for (const item of input) {
                if (signal.aborted) return;
                const value = evaluate(steps, item, signal, discard, recover);
                if (signal.aborted) return;
                if (value !== DROP) yield value as T;
            }
        })();
    }
}

/** Runs in source order without allocating per-item wrappers or changing callback arity. */
function evaluate({ops, calls}: Program, value: unknown, state: {readonly aborted: boolean}, discard?: Discard, recover?: Recovery): unknown {
    let i = 0;
    try {
        for (; i < calls.length; i++) {
            const kind = ops[i]!;
            const run = calls[i]!;
            // Separate call sites let the browser specialize each kind of callback.
            if (kind === OP.map) {
                value = run(value);
                // Dispatch an adjacent stateless predicate with its mapper. Advance the
                // stage index before calling it so recovery sees the mapped input.
                if (i + 1 < calls.length && ops[i + 1] === OP.filter) {
                    if (state.aborted) return DROP;
                    const predicate = calls[++i]!;
                    if (!predicate(value)) {
                        discard?.(value);
                        return DROP;
                    }
                }
            } else if (kind === OP.peek) {
                run(value);
            } else if (kind & OP.filter) {
                if (!run(value)) {
                    discard?.(value);
                    return DROP;
                }
            } else {
                const result = run(value);
                if (result === null || result === undefined) {
                    discard?.(value);
                    return DROP;
                }
                value = result;
            }
            // A callback can synchronously cancel or terminate the subscription.
            if (state.aborted) return DROP;
        }
        return value;
    } catch (error) {
        if (!recover || state.aborted || ops[i] === OP.localFilter) throw error;
        recover(error, value);
        return DROP;
    }
}

/** Flux with a direct subscriber path and an equivalent iterable path. */
class FusedFlux<T> extends Flux<T> {
    /** Adapts the shared pipeline to Flux. */
    public constructor(public readonly pipeline: Pipeline) {
        super((signal, context) => pipeline.iterate<T>(signal, context));
    }

    /** Connects the downstream without traversing the original wrappers. */
    protected override subscribeActual(subscriber: Subscriber<T>): void {
        this.pipeline.subscribe(subscriber);
    }

    /** Evaluate trusted scalar sources lazily and once per terminal invocation. */
    public override toPromise(): Promise<T | undefined> {
        return this.pipeline.scalar<T>(false) ?? super.toPromise();
    }

    /** Collect a known scalar without allocating a subscription. */
    public override toArray(): Promise<T[]> {
        return this.pipeline.scalar<T>(true) ?? super.toArray();
    }
}

/** Mono variant that retains the zero-or-one API. */
class FusedMono<T> extends Mono<T> {
    /** Adapts the shared pipeline to Mono. */
    public constructor(public readonly pipeline: Pipeline) {
        super((signal, context) => pipeline.iterate<T>(signal, context));
    }

    /** Subscribes directly to the original Mono, which already enforces cardinality. */
    protected override subscribeActual(subscriber: Subscriber<T>): void {
        this.pipeline.subscribe(subscriber);
    }

    /** Evaluate trusted scalar sources lazily and once per terminal invocation. */
    public override toPromise(): Promise<T | undefined> {
        return this.pipeline.scalar<T>(false) ?? super.toPromise();
    }

    /** Keep an explicit undefined separate from an empty result. */
    public override toArray(): Promise<T[]> {
        return this.pipeline.scalar<T>(true) ?? super.toArray();
    }
}

/** One request loop per subscription, including synchronous filter compensation. */
class PipelineSubscriber implements CoreSubscriber<unknown>, Subscription {
    /** Optional downstream cleanup, shared by every filtering step. */
    private discard: Discard | undefined;
    /** Downstream continuation, scoped to the current subscription. */
    private recover: Recovery | undefined;
    /** Active upstream until cancellation or a terminal signal. */
    private upstream: Subscription | undefined;
    /** Prevents any later stage from running after cancellation or termination. */
    public aborted = false;
    /** No replacement requests are needed after unbounded demand. */
    private unbounded = false;
    /** Keeps reentrant demand on the current stack frame. */
    private requesting = false;
    /** Invalid demand from onNext cannot signal onError until that callback returns. */
    private delivering = false;
    /** Coalesced reentrant requests and replacement demand. */
    private pending = 0;

    /** Keeps only the current downstream and the shared immutable steps. */
    public constructor(private actual: Subscriber<unknown> | undefined, private steps: Program | undefined) {}

    /** Exposes one subscription to the downstream. */
    public onSubscribe(subscription: Subscription): void {
        if (this.upstream || this.aborted) {
            subscription.cancel();
            return;
        }
        this.upstream = subscription;
        try {
            const context = this.currentContext();
            this.discard = discardHook(context);
            this.recover = context.getOrDefault<Recovery | undefined>(CONTINUE_ON_ERROR, undefined);
            this.actual!.onSubscribe(this);
        } catch (error) {
            this.cancel();
            throw error;
        }
    }

    /** Maps or skips one value, replacing exactly one credit on a finite drop. */
    public onNext(value: unknown): void {
        if (this.aborted) return;
        let result: unknown;
        try {
            const steps = this.steps!;
            if (steps.calls.length === 1 && steps.ops[0] === OP.map && !this.recover) {
                const mapper = steps.calls[0]!;
                result = mapper(value);
            } else {
                result = evaluate(steps, value, this, this.discard, this.recover);
            }
        } catch (error) {
            this.fail(error);
            return;
        }
        if (this.aborted) return;
        if (result === DROP) {
            if (!this.unbounded) this.request(1);
            return;
        }
        this.delivering = true;
        try {
            this.actual!.onNext(result);
        } finally {
            this.delivering = false;
        }
    }

    /** Signals a local failure after synchronously detaching from the upstream. */
    private fail(error: unknown): void {
        const actual = this.actual;
        try {
            this.cancel();
        } finally {
            if (this.delivering) scheduleMicrotask(() => actual?.onError(error));
            else actual?.onError(error);
        }
    }

    /** Releases both sides before invoking user callbacks. */
    private detach(): Subscriber<unknown> | undefined {
        const actual = this.actual;
        this.aborted = true;
        this.actual = this.steps = this.upstream = this.discard = this.recover = undefined;
        return actual;
    }

    /** Forwards an upstream error once. */
    public onError(error: unknown): void {
        this.detach()?.onError(error);
    }

    /** Completes once. */
    public onComplete(): void {
        this.detach()?.onComplete();
    }

    /** Iteratively drains requests even when a synchronous source rejects thousands of rows. */
    public request(n: number): void {
        if (this.aborted) return;
        try {
            normalizeRequest(n);
        } catch (error) {
            this.fail(error);
            return;
        }
        if (n === UNBOUNDED_DEMAND) this.unbounded = true;
        if (this.requesting) {
            this.pending = addCap(this.pending, n);
            return;
        }
        this.requesting = true;
        try {
            do {
                this.pending = 0;
                this.upstream!.request(n);
                n = this.pending;
            } while (!this.aborted && n > 0);
        } finally {
            this.requesting = false;
        }
    }

    /** Cancels at most once, even when called from a callback. */
    public cancel(): void {
        const upstream = this.upstream;
        this.detach();
        upstream?.cancel();
    }

    /** Propagates downstream context through the whole chain. */
    public currentContext(): Context {
        return (this.actual as CoreSubscriber<unknown> | undefined)?.currentContext?.() ?? Context.empty();
    }

    /** Preserves the terminal's batching hint without requesting on its behalf. */
    public [ITERATION_DEMAND_HINT](): number | undefined {
        return iterationDemandHint(this.actual);
    }
}
