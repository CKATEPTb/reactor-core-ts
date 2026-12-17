/**
 * @packageDocumentation
 * Flux, Mono and operator implementation modules.
 */
import {flatten} from "@/publisher/operators/flat-map.js";
import {switchLatest} from "@/publisher/operators/switch-map.js";
import {Flux} from "@/publisher/flux.js";
import type {PublisherInput} from "@/publisher/types.js";

declare module "@/publisher/flux.js" {
    /** Flattening and source-combining operators added to Flux. */
    interface Flux<T> {
        /** Merges up to 256 active publishers by default, requesting up to 32 items per inner. */
        flatMap<R>(mapper: (value: T) => PublisherInput<R>, concurrency?: number, prefetch?: number): Flux<R>;

        /** Maps each value to a publisher and subscribes to inner publishers one at a time. */
        concatMap<R>(mapper: (value: T) => PublisherInput<R>): Flux<R>;

        /** Maps each value to a publisher and relays only the latest active inner publisher. */
        switchMap<R>(mapper: (value: T) => PublisherInput<R>): Flux<R>;

        /** Merges this Flux with additional publishers. */
        mergeWith(...others: readonly PublisherInput<T>[]): Flux<T>;

        /** Concatenates this Flux with additional publishers in order. */
        concatWith(...others: readonly PublisherInput<T>[]): Flux<T>;

        /** Prepends literal values before this Flux. */
        startWith(...values: readonly T[]): Flux<T>;
    }
}

Flux.prototype.flatMap = function flatMap<T, R>(
    this: Flux<T>,
    mapper: (value: T) => PublisherInput<R>,
    concurrency?: number,
    prefetch?: number
): Flux<R> {
    return flatten(this, mapper, false, concurrency, prefetch);
};

Flux.prototype.concatMap = function concatMap<T, R>(
    this: Flux<T>,
    mapper: (value: T) => PublisherInput<R>
): Flux<R> {
    const source = this;
    return new Flux(async function* (signal, context) {
        for await (const value of source.iterate(signal, context)) {
            for await (const inner of Flux.from(mapper(value)).iterate(signal, context)) {
                yield inner;
            }
        }
    });
};

Flux.prototype.switchMap = function switchMap<T, R>(
    this: Flux<T>,
    mapper: (value: T) => PublisherInput<R>
): Flux<R> {
    return switchLatest(this, mapper);
};

Flux.prototype.mergeWith = function mergeWith<T>(this: Flux<T>, ...others: readonly PublisherInput<T>[]): Flux<T> {
    return Flux.merge(this, ...others);
};

Flux.prototype.concatWith = function concatWith<T>(this: Flux<T>, ...others: readonly PublisherInput<T>[]): Flux<T> {
    return Flux.concat(this, ...others);
};

Flux.prototype.startWith = function startWith<T>(this: Flux<T>, ...values: readonly T[]): Flux<T> {
    return Flux.concat(Flux.just(...values), this);
};
