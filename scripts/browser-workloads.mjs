/**
 * Browser-only work. The runner imports the exact same module against both
 * builds. Each CPU sample has a fixed amount of work and a checked result.
 */
const increment = n => n + 1;
const keep = n => n >= 0;
const noop = () => {};

function chain(source) {
    for (let i = 0; i < 12; i++) source = source.map(increment).filter(keep).doOnNext(noop);
    return source;
}

export function prepare({Flux, Mono, Schedulers}) {
    const n = 100_000;
    const values = Array.from({length: n}, (_, i) => i);
    const mixed = chain(Flux.range(0, n));
    const array = Flux.fromArray(values).map(increment);
    const selected = Flux.fromArray(values).skip(4).skipWhile(v => v < 8)
        .map(v => v >> 1).distinctUntilChanged().filter(v => !(v % 2)).map(increment);
    const scalar = Mono.just(1).map(increment).filter(keep);
    const flattened = Flux.range(0, 20_000).flatMap(v => Mono.just(v + 1));
    const promises = Flux.range(0, 5000).flatMap(v => Promise.resolve(v + 1), 8);

    function consume(source, repeats, expected) {
        for (let i = 0; i < repeats; i++) {
            let sum = 0;
            source.subscribe(v => {sum += v});
            if (sum !== expected) throw Error(`Unexpected synchronous sum ${sum}, expected ${expected}`);
        }
    }

    const tasks = {
        arrayMap: () => consume(array, 20, n * (n + 1) / 2),
        mixed36: () => consume(mixed, 3, n * ((n - 1) / 2 + 12)),
        selection: () => consume(selected, 10, 25_000 ** 2 - 4),
        async scalar() {
            let sum = 0;
            for (let i = 0; i < 10_000; i++) sum += await scalar.block();
            if (sum !== 20_000) throw Error("Incorrect scalar result");
        },
        async flatMap() {
            const result = await flattened.toArray();
            if (result.length !== 20_000 || result.reduce((a, b) => a + b, 0) !== 200_010_000) {
                throw Error("Incorrect flatMap result");
            }
        },
        async promises() {
            const result = await promises.toArray();
            if (result.length !== 5000 || result.reduce((a, b) => a + b, 0) !== 12_502_500) {
                throw Error("Incorrect promise merge");
            }
        }
    };

    let held;
    return {
        names: Object.keys(tasks),
        async run(name) {
            const start = performance.now();
            await tasks[name]();
            return performance.now() - start;
        },
        holdChains(count) {
            held = Array.from({length: count}, (_, i) => chain(Flux.just(i)));
        },
        compileChains() {
            let sum = 0;
            const collect = value => {sum += value};
            for (const pipeline of held) pipeline.subscribe(collect);
            if (sum !== held.length * ((held.length - 1) / 2 + 12)) throw Error("Incorrect retained chains");
        },
        async stall() {
            let mapped = 0;
            Flux.range(0, 20_000).flatMap(i => {
                mapped++;
                return Mono.just({id: i, payload: [i, i + 1, i + 2, i + 3]});
            }).subscribe({
                onSubscribe(s) { held = s; },
                onNext() {throw Error("Emitted without demand")},
                onComplete() {throw Error("Completed with pending values")},
                onError(error) {throw error}
            });
            // Let both builds drain all available microtasks with zero downstream demand.
            await new Promise(resolve => setTimeout(resolve, 0));
            return mapped;
        },
        release() {
            held?.cancel?.();
            held = undefined;
        },
        async frames(cooperative) {
            const frame = () => new Promise(resolve => requestAnimationFrame(() => resolve(performance.now())));
            const size = 40_000;
            const source = Flux.range(1, size);
            const scheduler = cooperative ? Schedulers.cooperative(5) : undefined;
            const input = scheduler ? source.publishOn(scheduler, 4096) : source;
            let sum = 0, count = 0, gap = 0, frames = 0;
            const hash = n => {
                let x = n;
                for (let i = 0; i < 1200; i++) x = Math.imul(x ^ (x >>> 13), 0x5bd1e995) + i | 0;
                return x;
            };
            await frame();
            const start = await frame();
            let last = start, done = false;
            const watch = (async () => {
                do {
                    const now = await frame();
                    gap = Math.max(gap, now - last);
                    last = now;
                    if (!done) frames++;
                } while (!done);
            })();
            let elapsed;
            try {
                await new Promise((resolve, reject) => {
                    input.map(hash).subscribe(x => {sum += x; count++}, reject, resolve);
                });
                if (count !== size) throw Error("Incomplete frame workload");
                elapsed = performance.now() - start;
            } finally {
                done = true;
                scheduler?.dispose();
                await watch;
            }
            return {elapsed, maxFrameGap: gap, frames, sum};
        }
    };
}
