/**
 * @packageDocumentation
 * Internal async iteration and cancellation utilities.
 */
import {CancelledError} from "@/errors/classes.js";
import {doneResult, resolvedDoneResult} from "@/internal/iterable.js";

/** FIFO with amortized constant-time reads and immediate release of consumed references. */
export class Fifo<T> {
    /** Storage is allocated only after the first write. */
    private entries: Array<T | undefined> | undefined;
    /** Index of the first unread entry. */
    private head = 0;

    /** Number of unread entries, including explicitly queued undefined values. */
    public get size(): number {
        return (this.entries?.length ?? 0) - this.head;
    }

    /** Appends one entry. */
    public push(value: T): void {
        (this.entries ??= []).push(value);
    }

    /** Returns the next entry of a nonempty queue without consuming it. */
    public peek(): T {
        return this.entries![this.head] as T;
    }

    /** Reads one entry from a nonempty queue. */
    public poll(): T {
        const entries = this.entries!;
        const index = this.head++;
        const value = entries[index] as T;
        if (this.head === entries.length) {
            entries.length = 0;
            this.head = 0;
        } else if (this.head >= 1024 && this.head * 2 >= entries.length) {
            // Drop the oversized backing store once at least half the queue has drained.
            this.entries = entries.slice(this.head);
            this.head = 0;
        } else {
            entries[index] = undefined;
        }
        return value;
    }

    /** Releases all entries, including the backing array. */
    public clear(): void {
        this.entries = undefined;
        this.head = 0;
    }
}

/** Iterable queue used to bridge push-based producers to async iteration. */
export class AsyncQueue<T> implements AsyncIterable<T> {
    /** Buffered values waiting for an async iterator consumer. */
    private readonly values = new Fifo<T>();
    /** Pending iterator requests waiting for a value or terminal signal. */
    private readonly waiters = new Fifo<{
        /** Resolves the pending iterator request. */
        resolve: (result: IteratorResult<T>) => void;
        /** Rejects the pending iterator request. */
        reject: (error: unknown) => void;
    }>();
    /** Tracks whether the queue has already reached a terminal state. */
    private closed = false;
    /** Tracks whether the queue has failed, including undefined failures. */
    private failed = false;
    /** Terminal failure delivered to current and future consumers. */
    private failure: unknown;
    /** Abort signal watched by this queue, when cancellation is enabled. */
    private abortSignal: AbortSignal | undefined;
    /** Listener registered on the abort signal. */
    private abortListener: (() => void) | undefined;

    /** Creates a queue that is optionally cancelled by an abort signal. */
    public constructor(signal?: AbortSignal) {
        this.abortSignal = signal;
        if (signal) {
            if (signal.aborted) {
                this.failed = true;
                this.failure = new CancelledError();
                this.abortSignal = undefined;
                return;
            }
            this.abortListener = () => {
                this.values.clear();
                this.error(new CancelledError());
            };
            signal.addEventListener("abort", this.abortListener, {once: true});
        }
    }

    /** Pushes a value to the queue or a pending consumer. */
    public push(value: T): boolean {
        if (this.closed || this.failed) {
            return false;
        }
        if (this.waiters.size) {
            this.waiters.poll().resolve({done: false, value});
        } else {
            this.values.push(value);
        }
        return true;
    }

    /** Completes the queue and wakes pending consumers. */
    public complete(): void {
        if (this.closed || this.failed) {
            return;
        }
        this.closed = true;
        this.clearAbortListener();
        const done = doneResult<T>();
        while (this.waiters.size) {
            this.waiters.poll().resolve(done);
        }
    }

    /** Fails the queue and wakes pending consumers. */
    public error(error: unknown): void {
        if (this.closed || this.failed) {
            return;
        }
        this.failed = true;
        this.failure = error;
        this.clearAbortListener();
        while (this.waiters.size) {
            this.waiters.poll().reject(this.failure);
        }
    }

    /** Returns the number of buffered values. */
    public size(): number {
        return this.values.size;
    }

    /** Returns this queue as an async iterator. */
    public [Symbol.asyncIterator](): AsyncIterator<T> {
        return this;
    }

    /** Reads the next value or terminal signal. */
    public next(): Promise<IteratorResult<T>> {
        if (this.values.size) {
            return Promise.resolve({done: false, value: this.values.poll()});
        }
        if (this.failed) {
            return Promise.reject(this.failure);
        }
        if (this.closed) {
            return resolvedDoneResult<T>();
        }
        return new Promise((resolve, reject) => {
            this.waiters.push({resolve, reject});
        });
    }

    /** Completes the queue from an async iterator return call. */
    public return(): Promise<IteratorResult<T>> {
        this.values.clear();
        this.complete();
        return resolvedDoneResult<T>();
    }

    /** Removes the abort listener once the queue no longer needs cancellation. */
    private clearAbortListener(): void {
        if (this.abortSignal && this.abortListener) {
            this.abortSignal.removeEventListener("abort", this.abortListener);
        }
        this.abortSignal = undefined;
        this.abortListener = undefined;
    }
}
