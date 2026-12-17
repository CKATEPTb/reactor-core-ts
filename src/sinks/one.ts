/**
 * @packageDocumentation
 * Single-result sinks sharing the demand and cancellation path of replay sinks.
 */
import type {Context} from "@/context/context.js";
import type {AnyIterable} from "@/internal/iterable.js";
import type {Flux} from "@/publisher/flux.js";
import {Mono} from "@/publisher/mono.js";
import {DefaultManySink} from "@/sinks/many.js";
import {type EmitFailureHandler, EmitFailureHandlers, emitOrThrow, EmitResult, type OneSink} from "@/sinks/types.js";
import {SignalType} from "@/signal/signal-type.js";
import type {Subscriber} from "@/subscription/subscriber.js";

/** Default replaying implementation for Sinks.one() and Sinks.empty(). */
export class DefaultOneSink<T> implements OneSink<T> {
    /** One accepted value immediately terminates the underlying publisher. */
    private readonly sink = new DefaultManySink<T>({mode: "replay", replayLimit: 1});

    /** Returns the Mono view of this sink. */
    public asMono(): Mono<T> {
        return new SinkMono(this.sink.asFlux());
    }

    /** Attempts to emit a value and complete this sink. */
    public tryEmitValue(value: T): EmitResult {
        if (value === null) return this.tryEmitEmpty();
        const result = this.sink.tryEmitNext(value);
        if (result === EmitResult.OK) this.sink.tryEmitComplete();
        return result;
    }

    /** Attempts to complete this sink without a value. */
    public tryEmitEmpty(): EmitResult {
        return this.sink.tryEmitComplete();
    }

    /** Attempts to fail this sink. */
    public tryEmitError(error: unknown): EmitResult {
        return this.sink.tryEmitError(error);
    }

    /** Emits one value; later terminal signals are ignored. */
    public emitValue(value: T, handler: EmitFailureHandler = EmitFailureHandlers.FAIL_FAST): void {
        emitOrThrow(SignalType.NEXT, () => this.tryEmitValue(value), handler);
    }

    /** Completes this sink or delegates failure handling to the provided handler. */
    public emitEmpty(handler: EmitFailureHandler = EmitFailureHandlers.FAIL_FAST): void {
        this.sink.emitComplete(handler);
    }

    /** Fails this sink or delegates failure handling to the provided handler. */
    public emitError(error: unknown, handler: EmitFailureHandler = EmitFailureHandlers.FAIL_FAST): void {
        this.sink.emitError(error, handler);
    }

    /** Returns the current number of active subscribers. */
    public currentSubscriberCount(): number {
        return this.sink.currentSubscriberCount();
    }

    /** Handles an emission failure and returns false to fail fast by default. */
    public onEmitFailure(_signalType: SignalType, _emitResult: EmitResult): boolean {
        return false;
    }
}

/** Preserves request and cancellation on a source already guaranteed to emit at most one value. */
class SinkMono<T> extends Mono<T> {
    /** Binds a single-result replay source. */
    public constructor(private readonly source: Flux<T>) {
        super((signal, context) => source.iterate(signal, context));
    }

    /** Also forwards return() before the first iterator pull. */
    public override iterate(signal: AbortSignal, context?: Context): AnyIterable<T> {
        return this.source.iterate(signal, context);
    }

    /** Subscribes without a generator, promise, or extra cancellation listener. */
    protected override subscribeActual(subscriber: Subscriber<T>): void {
        this.source.subscribe(subscriber);
    }
}
