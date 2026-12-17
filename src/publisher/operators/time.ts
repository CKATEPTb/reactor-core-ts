/**
 * @packageDocumentation
 * Flux, Mono and operator implementation modules.
 */
import {TimeoutError} from "@/errors/classes.js";
import {type AnyIterable, EMPTY_ITERABLE, isAsyncIterable, toAsyncIterator} from "@/internal/iterable.js";
import {inheritIterationDemand} from "@/internal/iteration-demand.js";
import {Flux} from "@/publisher/flux.js";
import {raceIteratorWithTimeout, scheduleDelay, TIMEOUT} from "@/publisher/helpers.js";
import {limitRateFlux} from "@/publisher/operators/limit-rate.js";
import type {PublisherInput} from "@/publisher/types.js";
import {Schedulers} from "@/schedulers/schedulers.js";
import {ScheduledTask} from "@/schedulers/scheduled-task.js";
import type {DurationInput, Scheduler} from "@/schedulers/types.js";

declare module "@/publisher/flux.js" {
    /** Time, scheduling and timeout operators added to Flux. */
    interface Flux<T> {
        /** Delays each source value on the provided scheduler before emitting it. */
        delayElements(delay: DurationInput, scheduler?: Scheduler): Flux<T>;

        /** Fails or switches to a fallback when the source does not signal in time. */
        timeout(timeout: DurationInput, fallback?: PublisherInput<T>, scheduler?: Scheduler): Flux<T>;

        /** Delivers at most prefetch values per task (default 256), yielding earlier on a cooperative scheduler. */
        publishOn(scheduler: Scheduler, prefetch?: number): Flux<T>;

        /** Schedules subscription work on the provided scheduler. */
        subscribeOn(scheduler: Scheduler): Flux<T>;

        /** Emits each value together with the scheduler timestamp. */
        timestamp(scheduler?: Scheduler): Flux<readonly [number, T]>;

        /** Emits each value together with elapsed scheduler time since the previous value. */
        elapsed(scheduler?: Scheduler): Flux<readonly [number, T]>;
    }
}

Flux.prototype.delayElements = function delayElements<T>(
    this: Flux<T>,
    delay: DurationInput,
    scheduler: Scheduler = Schedulers.timeout()
): Flux<T> {
    const source = this;
    return new Flux(async function* (signal, context) {
        for await (const value of source.iterate(signal, context)) {
            await scheduleDelay(scheduler, delay, signal);
            yield value;
        }
    });
};

Flux.prototype.timeout = function timeout<T>(
    this: Flux<T>,
    timeout: DurationInput,
    fallback?: PublisherInput<T>,
    scheduler: Scheduler = Schedulers.timeout()
): Flux<T> {
    const source = this;
    return new Flux(async function* (signal, context) {
        const controller = new AbortController();
        inheritIterationDemand(signal, controller.signal);
        const abort = () => controller.abort();
        signal.addEventListener("abort", abort, {once: true});
        const iterator = toAsyncIterator(source.iterate(controller.signal, context));
        try {
            while (!signal.aborted) {
                const result = await raceIteratorWithTimeout(iterator, timeout, scheduler, signal);
                if (result === TIMEOUT) {
                    controller.abort();
                    if (fallback) {
                        for await (const value of Flux.from(fallback).iterate(signal, context)) {
                            yield value;
                        }
                        return;
                    }
                    throw new TimeoutError();
                }
                if (result.done) {
                    return;
                }
                yield result.value;
            }
        } finally {
            signal.removeEventListener("abort", abort);
            controller.abort();
            void iterator.return?.();
        }
    });
};

Flux.prototype.publishOn = function publishOn<T>(this: Flux<T>, scheduler: Scheduler, prefetch = 256): Flux<T> {
    return limitRateFlux(this, prefetch, prefetch, scheduler === Schedulers.immediate() ? undefined : scheduler);
};

Flux.prototype.subscribeOn = function subscribeOn<T>(this: Flux<T>, scheduler: Scheduler): Flux<T> {
    if (scheduler === Schedulers.immediate()) {
        return this;
    }
    const source = this;
    return new Flux((signal, context) => {
        if (signal.aborted) {
            return EMPTY_ITERABLE;
        }
        // Schedule only source assembly. A background drain would buffer the whole
        // sequence even when a browser consumer requests one item at a time.
        let activate!: () => void;
        const ready = new Promise<void>(resolve => { activate = resolve; });
        let prepared: AnyIterable<T> | undefined;
        const cancel = () => {
            disposable.dispose();
            activate();
        };
        const disposable = scheduler.schedule(() => {
            signal.removeEventListener("abort", cancel);
            try {
                const input = signal.aborted ? EMPTY_ITERABLE : source.iterate(signal, context);
                if (isAsyncIterable<T>(input)) {
                    // Publisher adapters subscribe when their iterator is created.
                    const iterator = input[Symbol.asyncIterator]();
                    prepared = {[Symbol.asyncIterator]: () => iterator};
                } else {
                    prepared = input;
                }
            } catch (error) {
                prepared = Flux.error<T>(() => error).iterate(signal, context);
            }
            activate();
        });
        async function* readScheduled() {
            await ready;
            if (prepared && !signal.aborted) {
                yield* prepared;
            }
        }
        if (prepared) {
            return prepared;
        }
        if (disposable.isDisposed()) {
            throw new Error("subscribeOn scheduler rejected the task");
        }
        if (disposable instanceof ScheduledTask) disposable.onCancel(() => {
            signal.removeEventListener("abort", cancel);
            if (!signal.aborted) {
                prepared = Flux.error<T>(new Error("subscribeOn scheduler was disposed")).iterate(signal, context);
            }
            activate();
        });
        signal.addEventListener("abort", cancel, {once: true});
        return readScheduled();
    });
};

Flux.prototype.timestamp = function timestamp<T>(
    this: Flux<T>,
    scheduler: Scheduler = Schedulers.timeout()
): Flux<readonly [number, T]> {
    return this.map(value => [scheduler.now(), value] as const);
};

Flux.prototype.elapsed = function elapsed<T>(
    this: Flux<T>,
    scheduler: Scheduler = Schedulers.timeout()
): Flux<readonly [number, T]> {
    const source = this;
    return new Flux(async function* (signal, context) {
        let last = scheduler.now();
        for await (const value of source.iterate(signal, context)) {
            const now = scheduler.now();
            yield [now - last, value] as const;
            last = now;
        }
    });
};
