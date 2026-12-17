/**
 * @packageDocumentation
 * Browser scheduler implementations and contracts.
 */
import {CompositeDisposable} from "@/core/composite-disposable.js";
import type {Disposable} from "@/core/types.js";
import {BasicWorker} from "@/schedulers/basic-worker.js";
import {disposed} from "@/schedulers/disposed.js";
import {toMillis} from "@/schedulers/duration.js";
import {ScheduledTask} from "@/schedulers/scheduled-task.js";
import type {DurationInput, Scheduler, SchedulerWorker} from "@/schedulers/types.js";

/** Base implementation for browser schedulers that share lifecycle behavior. */
export abstract class BaseScheduler implements Scheduler {
    /** Human-readable scheduler name. */
    public readonly name: string;
    /** Tracks whether this scheduler has been disposed. */
    private disposed = false;
    /** Pending work, allocated only when the first asynchronous task is scheduled. */
    private tasks: CompositeDisposable | undefined;

    /** Creates a scheduler base with the provided name. */
    public constructor(name: string) {
        this.name = name;
    }

    /** Returns the current wall-clock time in milliseconds. */
    public now(): number {
        return Date.now();
    }

    /** Schedules a single task, optionally after a delay. */
    public abstract schedule(task: () => void, delay?: DurationInput): Disposable;

    /** Schedules a periodic task using this scheduler for the first execution. */
    public schedulePeriodically(task: () => void, initialDelay?: DurationInput, period?: DurationInput): Disposable {
        if (this.disposed) {
            return disposed();
        }
        const periodMs = Math.max(1, toMillis(period));
        const periodic = this.track(task);
        try {
            const start = this.schedule(() => {
                periodic.tick();
                if (!periodic.isDisposed()) {
                    const id = setInterval(() => periodic.tick(), periodMs);
                    periodic.setCancellation(() => clearInterval(id));
                }
            }, initialDelay);
            // An immediate executor can already have installed the interval.
            if (!start.isDisposed()) {
                periodic.setCancellation(() => start.dispose());
            }
            return periodic;
        } catch (error) {
            periodic.dispose();
            throw error;
        }
    }

    /** Creates a worker that tracks tasks for grouped disposal. */
    public createWorker(): SchedulerWorker {
        return new BasicWorker(this);
    }

    /** Cancels all outstanding work and rejects future scheduling. */
    public dispose(): void {
        this.disposed = true;
        this.tasks?.dispose();
        this.tasks = undefined;
    }

    /** Returns true when this scheduler is disposed. */
    public isDisposed(): boolean {
        return this.disposed;
    }

    /** Returns an already-disposed disposable when this scheduler is disposed. */
    protected disposedIfNeeded(): Disposable | undefined {
        return this.disposed ? disposed() : undefined;
    }

    /** Registers a pending task so disposal cancels the underlying browser resource. */
    protected track(task: () => void): ScheduledTask {
        return new ScheduledTask(task, this.tasks ??= new CompositeDisposable());
    }

    /** Schedules a timeout-backed task with disposal and disposed-state checks. */
    protected scheduleTimeout(task: () => void, delayMs = 0): Disposable {
        if (this.disposed) {
            return disposed();
        }
        const pending = this.track(task);
        const id = setTimeout(pending.run, delayMs);
        pending.setCancellation(() => clearTimeout(id));
        return pending;
    }
}
