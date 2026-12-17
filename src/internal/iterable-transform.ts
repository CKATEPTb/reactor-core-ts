/**
 * @packageDocumentation
 * Internal iterable transformation helpers.
 */
import {type AnyIterable, isAsyncIterable} from "@/internal/iterable.js";

/** Maps an iterable, preserving synchronous iteration when possible. */
export function mapIterable<T, R>(source: AnyIterable<T>, mapper: (value: T) => R): AnyIterable<R> {
    if (isAsyncIterable<T>(source)) {
        return (async function* () {
            for await (const value of source) {
                yield mapper(value);
            }
        })();
    }
    return (function* () {
        for (const value of source) {
            yield mapper(value);
        }
    })();
}

/** Takes values while a predicate returns true, preserving synchronous iteration when possible. */
export function takeWhileIterable<T>(source: AnyIterable<T>, predicate: (value: T) => boolean): AnyIterable<T> {
    if (isAsyncIterable<T>(source)) {
        return (async function* () {
            for await (const value of source) {
                if (!predicate(value)) {
                    return;
                }
                yield value;
            }
        })();
    }
    return (function* () {
        for (const value of source) {
            if (!predicate(value)) {
                return;
            }
            yield value;
        }
    })();
}

/** Takes values until a predicate returns true, preserving synchronous iteration when possible. */
export function takeUntilIterable<T>(source: AnyIterable<T>, predicate: (value: T) => boolean): AnyIterable<T> {
    if (isAsyncIterable<T>(source)) {
        return (async function* () {
            for await (const value of source) {
                yield value;
                if (predicate(value)) {
                    return;
                }
            }
        })();
    }
    return (function* () {
        for (const value of source) {
            yield value;
            if (predicate(value)) {
                return;
            }
        }
    })();
}

/** Emits a fallback value when the source is empty. */
export function defaultIfEmptyIterable<T>(source: AnyIterable<T>, defaultValue: T): AnyIterable<T> {
    if (isAsyncIterable<T>(source)) {
        return (async function* () {
            let empty = true;
            for await (const value of source) {
                empty = false;
                yield value;
            }
            if (empty) {
                yield defaultValue;
            }
        })();
    }
    return (function* () {
        let empty = true;
        for (const value of source) {
            empty = false;
            yield value;
        }
        if (empty) {
            yield defaultValue;
        }
    })();
}
