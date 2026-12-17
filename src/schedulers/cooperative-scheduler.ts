/**
 * @packageDocumentation
 * Cancellable browser tasks for cooperative delivery of CPU-bound streams.
 */
import type {Disposable} from "@/core/types.js";
import {BaseScheduler} from "@/schedulers/base-scheduler.js";
import {toMillis} from "@/schedulers/duration.js";
import type {DurationInput} from "@/schedulers/types.js";

/** The part of the browser scheduling API needed for one cancellable task. */
type BrowserScheduler = {
    postTask: (run: () => void, options: {signal: AbortSignal}) => Promise<void>;
};

/** Yields to the event loop between publishOn slices. One synchronous callback cannot be preempted. */
export class CooperativeScheduler extends BaseScheduler {
    /** Sets the target duration of each publishOn slice in milliseconds. */
    public constructor(public readonly budgetMs: number) {
        super("cooperative");
        if (!Number.isFinite(budgetMs) || budgetMs <= 0) {
            throw new RangeError("budgetMs must be a positive finite duration");
        }
    }

    /** Posts an independent browser task, falling back to a cancellable timer if posting is unavailable. */
    public schedule(task: () => void, delay?: DurationInput): Disposable {
        const disposed = this.disposedIfNeeded();
        if (disposed) return disposed;
        const delayMs = toMillis(delay);
        const host = (globalThis as {scheduler?: BrowserScheduler}).scheduler;
        if (delayMs > 0 || typeof host?.postTask !== "function") {
            return this.scheduleTimeout(task, delayMs);
        }

        const pending = this.track(task);
        const controller = new AbortController();
        let timer: ReturnType<typeof setTimeout> | undefined;
        pending.setCancellation(() => {
            if (timer !== undefined) clearTimeout(timer);
            else controller.abort();
        });
        const fallback = (error: unknown) => {
            if (controller.signal.aborted) return;
            // A callback that already ran and threw must never be submitted twice.
            if (pending.isDisposed()) throw error;
            timer = setTimeout(pending.run, 0);
        };
        try {
            void host.postTask(pending.run, {signal: controller.signal}).catch(fallback);
        } catch (error) {
            fallback(error);
        }
        return pending;
    }
}

/** Reads the monotonic browser clock without changing the wall-clock semantics of Scheduler.now. */
export function sliceTime(): number {
    return globalThis.performance?.now() ?? Date.now();
}
