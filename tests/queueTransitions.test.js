import { beforeEach, describe, expect, it, vi } from 'vitest';

const { query, redis } = vi.hoisted(() => ({
  query: vi.fn(),
  redis: {
    hset: vi.fn(), lpush: vi.fn(), zadd: vi.fn(), lrem: vi.fn(), zrem: vi.fn(), hdel: vi.fn(),
    publish: vi.fn(), zrangebyscore: vi.fn(), eval: vi.fn(), smembers: vi.fn(),
  },
}));

vi.mock('../packages/server/src/db.js', () => ({ pool: { query } }));
vi.mock('../packages/server/src/redis.js', () => ({ redis }));
vi.mock('../packages/server/src/config.js', () => ({ config: { maxRetriesDefault: 3 } }));

const { enqueueJob, retryJob, cancelJob, promoteDueDelayedJobs } = await import('../packages/server/src/lib/queue.js');

describe('queue state transitions', () => {
  beforeEach(() => {
    vi.clearAllMocks();
  });

  it('deduplicates with a database conflict check scoped to the API key and no expiring Redis key', async () => {
    query.mockResolvedValueOnce({ rows: [] }).mockResolvedValueOnce({ rows: [{ id: 'existing' }] });
    const result = await enqueueJob({ type: 'noop', idempotencyKey: 'same', idempotencyScope: 'api-key-hash' });
    expect(result).toEqual({ job: { id: 'existing' }, deduped: true });
    expect(query.mock.calls[0][0]).toContain('ON CONFLICT (idempotency_scope, idempotency_key)');
    expect(query.mock.calls[1][1]).toEqual(['api-key-hash', 'same']);
    expect(redis.set).toBeUndefined();
  });

  it('resets attempts and only retries rows that remain dead or failed', async () => {
    query.mockResolvedValueOnce({ rows: [{ id: 'job-1', status: 'dead' }] })
      .mockResolvedValueOnce({ rows: [{ id: 'job-1', status: 'queued', priority: 'normal', attempt: 0, max_retries: 3 }] })
      .mockResolvedValueOnce({ rows: [] });
    const job = await retryJob('job-1');
    expect(job.status).toBe('queued');
    expect(query.mock.calls[1][0]).toContain('attempt = 0');
    expect(query.mock.calls[1][0]).toContain("status IN ('dead','failed')");
  });

  it('rejects a retry when another request already changed the state', async () => {
    query.mockResolvedValueOnce({ rows: [{ id: 'job-1', status: 'dead' }] })
      .mockResolvedValueOnce({ rows: [], rowCount: 0 })
      .mockResolvedValueOnce({ rows: [{ id: 'job-1', status: 'queued' }] });
    await expect(retryJob('job-1')).rejects.toMatchObject({ code: 'INVALID_STATE' });
  });

  it('cancels only queued or delayed rows and records a cancelled status', async () => {
    query.mockResolvedValueOnce({ rows: [{ id: 'job-2', status: 'queued', priority: 'normal' }] })
      .mockResolvedValueOnce({ rows: [{ id: 'job-2', status: 'cancelled' }] })
      .mockResolvedValue({ rows: [] });
    const job = await cancelJob('job-2');
    expect(job.status).toBe('cancelled');
    expect(query.mock.calls[1][0]).toContain("status IN ('queued','delayed')");
    expect(query.mock.calls[2][1]).toEqual(['job-2', 'cancelled', 'Cancelled by operator']);
  });

  it('does not overwrite a worker status after atomically moving a due Redis entry', async () => {
    redis.zrangebyscore.mockResolvedValue(['job-3']);
    redis.eval.mockResolvedValue(1);
    query.mockResolvedValueOnce({ rows: [], rowCount: 0 });
    expect(await promoteDueDelayedJobs()).toBe(0);
    expect(query.mock.calls[0][0]).toContain("WHERE id = $1 AND status = 'delayed'");
    expect(query).toHaveBeenCalledTimes(1);
  });
});
