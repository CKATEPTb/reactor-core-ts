/**
 * @packageDocumentation
 * Shared ownership of pending browser tasks by a scheduler and an optional worker.
 */
import type {CompositeDisposable} from "@/core/composite-disposable.js";
import type {Disposable} from "@/core/types.js";

/** One cancellable job, detached from both owners when cancelled or finished. */
export class ScheduledTask implements Disposable {
    /** User code, cleared even if a browser or external executor keeps the queued job. */
    private callback: (() => void) | undefined;
    /** Scheduler's outstanding jobs. */
    private owner: CompositeDisposable | undefined;
    /** Optional worker's outstanding jobs. */
    private worker: CompositeDisposable | undefined;
    /** Cancellation for the currently pending timer or animation frame. */
    private cancelNative: (() => void) | undefined;

    /** Registers a pending task with its scheduler. */
    public constructor(callback: () => void, owner: CompositeDisposable) {
        this.callback = callback;
        this.owner = owner;
        owner.add(this);
    }

    /** Registers the same task handle with the worker that scheduled it. */
    public attachWorker(worker: CompositeDisposable): void {
        this.worker = worker;
        worker.add(this);
    }

    /** Updates the cancellation handle when a delayed job enters its next phase. */
    public setCancellation(cancel: (() => void) | undefined): void {
        if (this.callback) {
            this.cancelNative = cancel;
        } else {
            cancel?.();
        }
    }

    /** Ensures resource cleanup runs even if the scheduler revokes a pending task. */
    public onCancel(cleanup: () => void): void {
        const cancel = this.cancelNative;
        this.setCancellation(() => {
            try {
                cancel?.();
            } finally {
                cleanup();
            }
        });
    }

    /** Runs a one-shot task after detaching it from the scheduler and worker. */
    public readonly run = (): void => {
        const callback = this.callback;
        this.cancelNative = undefined;
        this.dispose();
        callback?.();
    };

    /** Runs one periodic tick, terminating the timer if the callback fails. */
    public tick(): void {
        const callback = this.callback;
        try {
            callback?.();
        } catch (error) {
            this.dispose();
            throw error;
        }
    }

    /** Discards the callback and cancels any pending native work exactly once. */
    public dispose(): void {
        if (!this.callback) {
            return;
        }
        this.callback = undefined;
        this.owner?.remove(this);
        this.worker?.remove(this);
        this.owner = this.worker = undefined;
        const cancel = this.cancelNative;
        this.cancelNative = undefined;
        cancel?.();
    }

    /** Returns true after cancellation or one-shot execution. */
    public isDisposed(): boolean {
        return !this.callback;
    }
}
