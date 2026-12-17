/**
 * @packageDocumentation
 * Browser scheduler implementations and contracts.
 */
import type {Disposable} from "@/core/types.js";
import {BaseScheduler} from "@/schedulers/base-scheduler.js";
import type {DurationInput, Executor} from "@/schedulers/types.js";
import {toMillis} from "@/schedulers/duration.js";

/** Scheduler backed by a caller-provided task executor. */
export class ExecutorScheduler extends BaseScheduler {
    /** Executor callback used for immediate task scheduling. */
    private readonly executor: Executor;

    /** Creates a scheduler backed by a user-provided executor. */
    public constructor(name: string, executor: Executor) {
        super(name);
        this.executor = executor;
    }

    /** Schedules a task through the executor. */
    public schedule(task: () => void, delay?: DurationInput): Disposable {
        const disposedDisposable = this.disposedIfNeeded();
        if (disposedDisposable) {
            return disposedDisposable;
        }
        const delayMs = toMillis(delay);
        const pending = this.track(task);
        const submit = () => {
            pending.setCancellation(undefined);
            try {
                this.executor(pending.run);
            } catch (error) {
                pending.dispose();
                throw error;
            }
        };
        if (delayMs > 0) {
            const id = setTimeout(submit, delayMs);
            pending.setCancellation(() => clearTimeout(id));
        } else {
            submit();
        }
        return pending;
    }
}
