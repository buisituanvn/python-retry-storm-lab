/**
 * Cooperative task chunking utility & event-loop responsiveness benchmark
 * (companion proof-of-concept for the Smashing Magazine INP/Main-Thread pitch).
 *
 * Works in Node.js 20+ and modern browsers with zero Node-only imports
 * (uses `globalThis.performance` and `scheduler.yield()` when present,
 * falling back to `setImmediate` / `setTimeout(0)` macrotask yielding).
 */

const perf = globalThis.performance;

export function yieldToMainThread() {
  if (typeof globalThis.scheduler?.yield === "function") {
    return globalThis.scheduler.yield();
  }
  if (typeof setImmediate === "function") {
    return new Promise((resolve) => setImmediate(resolve));
  }
  return new Promise((resolve) => setTimeout(resolve, 0));
}

/**
 * Process an array synchronously in a single blocking task.
 */
export function processSynchronous(items, transformFn) {
  const out = new Array(items.length);
  for (let i = 0; i < items.length; i += 1) {
    out[i] = transformFn(items[i], i);
  }
  return out;
}

/**
 * Process an array cooperatively, yielding whenever elapsed chunk time exceeds
 * `frameBudgetMs` (default 8ms, leaving room inside a 16.6ms 60fps frame).
 */
export async function processChunked(
  items,
  transformFn,
  { frameBudgetMs = 8, checkEvery = 256 } = {}
) {
  if (!Array.isArray(items)) {
    throw new TypeError("items must be an Array");
  }
  if (typeof transformFn !== "function") {
    throw new TypeError("transformFn must be a function");
  }
  if (!Number.isFinite(frameBudgetMs) || frameBudgetMs <= 0) {
    throw new RangeError("frameBudgetMs must be a finite number > 0");
  }
  if (!Number.isInteger(checkEvery) || checkEvery < 1) {
    throw new RangeError("checkEvery must be an integer >= 1");
  }

  const out = new Array(items.length);
  let sliceStart = perf.now();
  let yieldCount = 0;

  for (let i = 0; i < items.length; i += 1) {
    out[i] = transformFn(items[i], i);
    if ((i + 1) % checkEvery === 0 && perf.now() - sliceStart >= frameBudgetMs) {
      yieldCount += 1;
      await yieldToMainThread();
      sliceStart = perf.now();
    }
  }
  return { results: out, yieldCount };
}

/**
 * Measures worst-case timer/interaction delay (proxy for main-thread blocking)
 * while running `workFn`.
 */
export async function measureMaxEventLoopLag(workFn, probeIntervalMs = 5) {
  let maxLagMs = 0;
  let lastTick = perf.now();
  let probeCount = 0;

  const timer = setInterval(() => {
    const now = perf.now();
    const lag = Math.max(0, now - lastTick - probeIntervalMs);
    if (lag > maxLagMs) maxLagMs = lag;
    lastTick = now;
    probeCount += 1;
  }, probeIntervalMs);

  const started = perf.now();
  try {
    const output = await workFn();
    const totalMs = perf.now() - started;
    // Allow one pending timer tick to observe any synchronous blocking delay
    await new Promise((resolve) => setTimeout(resolve, probeIntervalMs * 2));
    return {
      totalMs: Number(totalMs.toFixed(1)),
      maxEventLoopLagMs: Number(maxLagMs.toFixed(1)),
      probeCount,
      output,
    };
  } finally {
    clearInterval(timer);
  }
}

export function deterministicTransform(x) {
  let acc = (x * 2654435761) >>> 0;
  for (let r = 0; r < 160; r += 1) {
    acc = ((acc ^ (acc >>> 13)) * 1274126177) >>> 0;
  }
  return acc;
}

async function runCli() {
  const count = 120_000;
  const dataset = Array.from({ length: count }, (_, i) => i + 1);

  const syncStats = await measureMaxEventLoopLag(async () => {
    const results = processSynchronous(dataset, deterministicTransform);
    return { length: results.length, checksum: results[count - 1], yieldCount: 0 };
  });

  const chunkedStats = await measureMaxEventLoopLag(async () => {
    const { results, yieldCount } = await processChunked(
      dataset,
      deterministicTransform,
      { frameBudgetMs: 8, checkEvery: 256 }
    );
    return { length: results.length, checksum: results[count - 1], yieldCount };
  });

  console.log(
    JSON.stringify(
      {
        runtime: `Node.js ${process.version}`,
        items: count,
        frameBudgetMs: 8,
        synchronous: syncStats,
        chunked: chunkedStats,
      },
      null,
      2
    )
  );
}

function isDirectNodeCliExecution() {
  if (typeof process === "undefined" || !Array.isArray(process.argv) || !process.argv[1]) {
    return false;
  }
  const normalizedArg = process.argv[1].replace(/\\/g, "/");
  const normalizedMeta = decodeURIComponent(new URL(import.meta.url).pathname);
  return normalizedMeta.endsWith(normalizedArg);
}

if (isDirectNodeCliExecution()) {
  runCli();
}
