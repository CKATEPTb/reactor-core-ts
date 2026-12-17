/**
 * @packageDocumentation
 * Typed cleanup hooks carried upstream in the immutable subscriber context.
 */
import type {Context} from "@/context/context.js";

/** Internal, collision-free context key. */
const DISCARD = Symbol("discard");

/** A local discard hook that cannot affect terminal signals. */
export type Discard = (value: unknown) => void;

/** Lookup is once per subscription, outside the per-element loop. */
export function discardHook(context: Context): Discard | undefined {
    return context.getOrDefault<Discard | undefined>(DISCARD, undefined);
}

/** Preserves assembly order, including when a previous cleanup callback throws. */
export function withDiscard<R>(context: Context, type: new (...args: never[]) => R, callback: (value: R) => void): Context {
    const next = discardHook(context);
    return context.put(DISCARD, (value: unknown) => {
        try {
            if (value instanceof type) callback(value);
        } catch {
            // Cleanup is best effort. A later hook must still see the discarded value.
        }
        next?.(value);
    });
}
