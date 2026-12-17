/**
 * Repeatable CPU and allocation workloads. Run after building the package.
 * This module also runs in a browser with the built ESM entry point.
 */
const increment = value => value + 1;
const keep = value => value % 7 !== 0;
const observe = () => {};

function chain(source, length) {
    for (let i = 0; i < length; i++) {
        source = source.map(increment).filter(value => value >= 0).doOnNext(observe);
    }
    return source;
}

/** Keep only the assembled publishers or handles to measure retained heap after GC. */
export function retain({Flux}, kind, count = 1000) {
    const handles = [];
    for (let i = 0; i < count; i++) {
        const pipeline = chain(Flux.just(i), 12);
        handles.push(kind === "assembled" ? pipeline : pipeline.subscribe(observe));
    }
    return handles;
}

/** Returns elapsed medians. Checksums prevent accidentally benchmarking a dropped signal. */
export async function benchmark({Flux, Mono, Sinks}, rounds = 7) {
    const results = {};
    async function measure(name, task, expected) {
        const samples = [];
        for (let i = -2; i < rounds; i++) {
            const start = performance.now();
            const sum = await task();
            if (sum !== expected) throw new Error(`${name}: received ${sum}, expected ${expected}`);
            if (i >= 0) samples.push(performance.now() - start);
        }
        samples.sort((a, b) => a - b);
        results[name] = Number(samples[Math.floor(rounds / 2)].toFixed(2));
    }

    const size = 100000;
    const source = Flux.range(0, size);
    // Measure the fused operators independently of range's direct delivery path.
    const iterable = new Flux(function* () {
        for (let i = 0; i < size; i++) yield i;
    });
    for (const [name, pipeline, count] of [
        ["oneMap", source.map(increment), 1],
        ["mixed36", chain(source, 12), 12],
        ["iterableMap", iterable.map(increment), 1],
        ["iterable36", chain(iterable, 12), 12]
    ]) {
        await measure(name, () => {
            let sum = 0;
            pipeline.subscribe(value => {sum += value});
            return sum;
        }, size * ((size - 1) / 2 + count));
    }
    const mono = chain(Mono.just(1), 12);
    await measure("mono500", async () => {
        let sum = 0;
        for (let i = 0; i < 500; i++) sum += await mono.block();
        return sum;
    }, 500 * 13);
    const asyncSource = new Flux(async function* () {
        for (let i = 0; i < 1400; i++) yield i;
    });
    const pipeline = chain(asyncSource.filter(keep), 6);
    await measure("asyncIterator", async () => {
        let sum = 0;
        for await (const value of pipeline) sum += value;
        return sum;
    }, 1400 * 1399 / 2 - 7 * 200 * 199 / 2 + 1200 * 6);
    await measure("sinkBurst", () => new Promise((resolve, reject) => {
        const sink = Sinks.many().multicast().directBestEffort();
        let sum = 0;
        sink.asFlux().map(increment).filter(keep)
            .subscribe(value => {sum += value}, reject, () => resolve(sum));
        for (let i = 0; i < 7000; i++) sink.emitNext(i);
        sink.emitComplete();
    }), 7000 * 7001 / 2 - 7 * 1000 * 1001 / 2);
    return results;
}

if (typeof window === "undefined") {
    const runtime = await import("../dist/index.js");
    console.log("Median milliseconds", await benchmark(runtime));
    if (typeof globalThis.gc === "function") {
        for (const kind of ["assembled", "completed"]) {
            globalThis.gc();
            const start = process.memoryUsage().heapUsed;
            const retained = retain(runtime, kind);
            globalThis.gc();
            console.log(kind, "bytes per handle", Math.round((process.memoryUsage().heapUsed - start) / retained.length));
            retained.length = 0;
        }
    }
}
