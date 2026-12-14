import assert from "node:assert/strict";
import test from "node:test";
import {
  deterministicTransform,
  measureMaxEventLoopLag,
  processChunked,
  processSynchronous,
} from "../src/event_loop_chunker.mjs";

test("processChunked matches processSynchronous output identically", async () => {
  const items = Array.from({ length: 2000 }, (_, i) => i + 1);
  const expected = processSynchronous(items, deterministicTransform);
  const { results } = await processChunked(items, deterministicTransform, {
    frameBudgetMs: 1,
    checkEvery: 64,
  });
  assert.deepEqual(results, expected);
});

test("processChunked handles empty input cleanly", async () => {
  const { results, yieldCount } = await processChunked([], deterministicTransform);
  assert.deepEqual(results, []);
  assert.equal(yieldCount, 0);
});

test("processChunked rejects invalid configuration", async () => {
  await assert.rejects(
    () => processChunked([1, 2], deterministicTransform, { frameBudgetMs: 0 }),
    RangeError
  );
  await assert.rejects(
    () => processChunked([1, 2], deterministicTransform, { frameBudgetMs: Number.NaN }),
    RangeError
  );
  await assert.rejects(
    () => processChunked([1, 2], deterministicTransform, { checkEvery: 0 }),
    RangeError
  );
  await assert.rejects(
    () => processChunked([1, 2], deterministicTransform, { checkEvery: 1.5 }),
    RangeError
  );
  await assert.rejects(
    () => processChunked(null, deterministicTransform),
    TypeError
  );
  await assert.rejects(
    () => processChunked([1, 2], "not-a-fn"),
    TypeError
  );
});

test("chunked processing cuts max event loop lag compared to synchronous batch", async () => {
  const items = Array.from({ length: 100_000 }, (_, i) => i + 1);
  const syncRun = await measureMaxEventLoopLag(async () =>
    processSynchronous(items, deterministicTransform)
  );
  const chunkedRun = await measureMaxEventLoopLag(async () =>
    processChunked(items, deterministicTransform, { frameBudgetMs: 8, checkEvery: 256 })
  );
  assert.ok(chunkedRun.output.yieldCount >= 3, `expected >= 3 yields, got ${chunkedRun.output.yieldCount}`);
  assert.ok(
    chunkedRun.maxEventLoopLagMs < syncRun.maxEventLoopLagMs,
    `expected chunked lag (${chunkedRun.maxEventLoopLagMs}ms) < sync lag (${syncRun.maxEventLoopLagMs}ms)`
  );
});
