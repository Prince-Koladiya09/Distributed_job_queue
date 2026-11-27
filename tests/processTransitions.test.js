import { beforeEach, describe, expect, it, vi } from 'vitest';

const { handler } = vi.hoisted(() => ({ handler: vi.fn() }));
vi.mock('../packages/worker/src/handlers/index.js', () => ({ getHandler: () => handler }));

const { processJob } = await import('../packages/worker/src/process.js');

describe('processJob guarded activation', () => {
  beforeEach(() => vi.clearAllMocks());

  it('does not run a job cancelled after claim but before activation', async () => {
    const pool = { query: vi.fn().mockResolvedValue({ rowCount: 0 }) };
    const redis = { hdel: vi.fn(), lrem: vi.fn(), publish: vi.fn() };
    const outcome = await processJob({
      redis,
      pool,
      workerId: 'worker-1',
      claimed: { id: 'job-1', priority: 'high', envelope: { type: 'noop', payload: {}, attempt: 0, maxRetries: 3 } },
      config: { heartbeatIntervalMs: 1000 },
      logger: { warn: vi.fn() },
    });
    expect(outcome.outcome).toBe('not-queued');
    expect(handler).not.toHaveBeenCalled();
    expect(pool.query).toHaveBeenCalledTimes(1);
    expect(pool.query.mock.calls[0][0]).toContain("status IN ('queued','delayed')");
  });
});
