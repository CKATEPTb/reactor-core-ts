/**
 * @packageDocumentation
 * Internal async iteration and cancellation utilities.
 */
import {CancelledError} from "@/errors/classes.js";
import {closeAsyncIterator} from "@/internal/iterable.js";

/** Races a promise against an abort signal and rejects with cancellation on abort. */
export function raceWithAbort<T>(promise: Promise<T>, signal?: AbortSignal): Promise<T> {
    if (!signal) {
        return promise;
    }
    if (signal.aborted) {
        // The input has already started and can still fail after cancellation.
        void promise.catch(() => undefined);
        return Promise.reject(new CancelledError());
    }
    return new Promise((resolve, reject) => {
        // An external promise can remain pending indefinitely. Its reactions must
        // release the cancelled subscriber's signal and promise capabilities.
        let success: typeof resolve | undefined = resolve;
        let failure: typeof reject | undefined = reject;
        const onAbort = () => {
            failure?.(new CancelledError());
            signal = success = failure = undefined;
        };
        signal!.addEventListener("abort", onAbort, {once: true});
        promise.then(
            value => {
                signal?.removeEventListener("abort", onAbort);
                success?.(value);
            },
            error => {
                signal?.removeEventListener("abort", onAbort);
                failure?.(error);
            }
        );
    });
}

/** Resolves the first emitted value from an async iterable source. */
export async function firstValueFrom<T>(iterable: AsyncIterable<T>, signal?: AbortSignal): Promise<T | undefined> {
    if (signal?.aborted) {
        throw new CancelledError();
    }
    const iterator = iterable[Symbol.asyncIterator]();
    try {
        const result = await raceWithAbort(iterator.next(), signal);
        return result.done ? undefined : result.value;
    } finally {
        if (signal?.aborted) {
            // Async generators can queue return() behind an uninterruptible next().
            void closeAsyncIterator(iterator);
        } else {
            await iterator.return?.();
        }
    }
}
