/**
 * Run with a saved dist directory as the first argument. Playwright is a
 * developer-side driver only. The package runtime has no Node dependencies.
 */
import {createServer} from "node:http";
import {readFile} from "node:fs/promises";
import {resolve, sep} from "node:path";
import {fileURLToPath, pathToFileURL} from "node:url";

const [baseline, count = "5"] = process.argv.slice(2);
const pairs = Number(count);
if (!baseline || !Number.isInteger(pairs) || pairs < 1) {
    throw Error("Usage: node scripts/benchmark-browser.mjs path/to/previous/dist [pairs]");
}
const {chromium} = await import(process.env.PLAYWRIGHT_CORE
    ? pathToFileURL(process.env.PLAYWRIGHT_CORE).href : "playwright-core");
const dirs = {before: resolve(baseline), after: fileURLToPath(new URL("../dist", import.meta.url))};
const server = createServer(async (req, res) => {
    if (req.url === "/") {
        res.writeHead(200, {"Content-Type": "text/html"});
        res.end("<!doctype html><title>Pipeline benchmark</title>");
        return;
    }
    try {
        let path;
        if (req.url === "/workloads.mjs") {
            path = new URL("./browser-workloads.mjs", import.meta.url);
        } else {
            const [, build, ...rest] = req.url.split("/");
            if (build !== "before" && build !== "after") throw Error();
            const base = dirs[build];
            path = resolve(base, ...rest);
            if (!path.startsWith(base + sep) || !path.endsWith(".js")) throw Error();
        }
        const data = await readFile(path);
        res.writeHead(200, {"Content-Type": "text/javascript"});
        res.end(data);
    } catch {
        res.writeHead(404);
        res.end();
    }
});

const median = values => {
    const sorted = values.slice().sort((a, b) => a - b);
    const mid = Math.floor(sorted.length / 2);
    return +((sorted[mid] + sorted[sorted.length - mid - 1]) / 2).toFixed(2);
};

let browser;
const results = {before: [], after: []};
let expectedHash;
try {
    await new Promise(resolve => server.listen(0, "127.0.0.1", resolve));
    browser = await chromium.launch({executablePath: process.env.BROWSER_PATH, headless: true});
    console.log("Browser", browser.version());
    const info = await browser.newBrowserCDPSession();
    // Includes JS, JIT, background GC and other renderer threads. Only one page
    // is open. Do not equate elapsed time or the CDP TaskDuration with CPU time.
    const cpu = async () => {
        const {processInfo} = await info.send("SystemInfo.getProcessInfo");
        return new Map(processInfo.filter(p => p.type === "renderer").map(p => [p.id, p.cpuTime]));
    };
    for (let pair = 0; pair < pairs; pair++) {
        for (const build of pair % 2 ? ["after", "before"] : ["before", "after"]) {
            const page = await browser.newPage();
            const cdp = await page.context().newCDPSession(page);
            const heap = async () => {
                await cdp.send("HeapProfiler.collectGarbage");
                return (await cdp.send("Runtime.getHeapUsage")).usedSize;
            };
            await page.goto("http://127.0.0.1:" + server.address().port);
            const names = await page.evaluate(async version => {
                const runtime = await import("/" + version + "/index.js");
                const {prepare} = await import("/workloads.mjs");
                window.work = prepare(runtime);
                return work.names;
            }, build);
            const row = {};
            for (const name of names) {
                await page.evaluate(async n => {await work.run(n); await work.run(n)}, name);
                await heap();
                const start = await cpu();
                row[name + "WallMs"] = await page.evaluate(n => work.run(n), name);
                const finish = await cpu();
                let delta = 0;
                for (const [id, seconds] of start) {
                    if (!finish.has(id)) throw Error("Renderer changed during CPU measurement");
                    delta += finish.get(id) - seconds;
                }
                row[name + "CpuMs"] = +(delta * 1000).toFixed(2);
            }
            await page.evaluate(() => {work.holdChains(100); work.compileChains(); work.release()});
            const base = await heap();
            await page.evaluate(() => work.holdChains(2000));
            row.bytesPerChain = Math.round(((await heap()) - base) / 2000);
            await page.evaluate(() => work.compileChains());
            row.bytesPerCompiledChain = Math.round(((await heap()) - base) / 2000);
            await page.evaluate(() => work.release());
            const idle = await heap();
            row.stalledMapped = await page.evaluate(() => work.stall());
            row.stalledHeapBytes = (await heap()) - idle;
            await page.evaluate(() => work.release());
            await heap();
            const frame = await page.evaluate(async cooperative => {
                await work.frames(cooperative);
                return await work.frames(cooperative);
            }, build === "after");
            expectedHash ??= frame.sum;
            if (frame.sum !== expectedHash) throw Error("Frame workloads differ");
            row.uiElapsedMs = frame.elapsed;
            row.maxFrameGapMs = frame.maxFrameGap;
            row.framesDuringWork = frame.frames;
            console.log(build, JSON.stringify(row));
            results[build].push(row);
            await page.close();
        }
    }
    for (const [version, rows] of Object.entries(results)) {
        const summary = Object.fromEntries(Object.keys(rows[0]).map(k => [k, median(rows.map(r => r[k]))]));
        console.log("median", version, JSON.stringify(summary));
    }
} finally {
    await browser?.close();
    server.close();
}
