import { v4 as uuidv4 } from 'uuid';
import {
  queueKey,
  DELAYED_KEY,
  JOB_DATA_KEY,
  EVENTS_CHANNEL,
  WORKERS_SET_KEY,
  processingKey,
} from '@jobqueue/shared';
import { redis } from '../redis.js';
import { pool } from '../db.js';
import { config } from '../config.js';

/**
 * FR-1 / FR-2: validate, dedupe, persist (queued) to Postgres BEFORE
 * pushing a reference onto the Redis queue, then push.
 *
 * Postgres is the source of truth for history (2.5); Redis is the
 * source of truth for live queue state. We write Postgres first so
 * that even if the Redis push fails, the job is not lost -- it is
 * recoverable, though for v1 recovery of that narrow gap is a manual
 * "requeue" operator action. See README "Known gaps".
 */
export async function enqueueJob({
  type,
  payload = {},
  priority = 'normal',
  delay = 0,
  maxRetries,
  idempotencyKey,
  idempotencyScope = 'default',
}) {
  maxRetries = maxRetries ?? config.maxRetriesDefault;

  const id = uuidv4();
  const now = new Date();
  const scheduledFor = delay > 0 ? new Date(now.getTime() + delay) : null;
  const status = scheduledFor ? 'delayed' : 'queued';

  const { rows } = await pool.query(
    `INSERT INTO jobs (id, type, payload, priority, status, attempt, max_retries,
                        idempotency_key, idempotency_scope, scheduled_for, created_at, updated_at)
     VALUES ($1,$2,$3,$4,$5,0,$6,$7,$8,$9,$10,$10)
     ON CONFLICT (idempotency_scope, idempotency_key) WHERE idempotency_key IS NOT NULL DO NOTHING
     RETURNING *`,
    [id, type, payload, priority, status, maxRetries, idempotencyKey || null, idempotencyScope, scheduledFor, now]
  );
  if (rows.length === 0) {
    const existing = await pool.query(
      'SELECT * FROM jobs WHERE idempotency_scope = $1 AND idempotency_key = $2',
      [idempotencyScope, idempotencyKey]
    );
    if (existing.rows[0]) return { job: existing.rows[0], deduped: true };
    throw new Error('Idempotency conflict occurred but the existing job could not be read');
  }
  const job = rows[0];

  await logEvent(id, status, 'Job created');

  const envelope = toEnvelope(job);
  await redis.hset(JOB_DATA_KEY, id, JSON.stringify(envelope));

  if (scheduledFor) {
    // FR-2.2 delayed jobs: sorted set scored by execution timestamp.
    await redis.zadd(DELAYED_KEY, scheduledFor.getTime(), id);
  } else {
    // FR-2.1: 3 priority levels, distinct Redis lists.
    await redis.lpush(queueKey(priority), id);
  }

  await publishEvent({ jobId: id, status, message: 'Job created' });

  return { job, deduped: false };
}

export function toEnvelope(job) {
  return {
    id: job.id,
    type: job.type,
    payload: job.payload,
    priority: job.priority,
    attempt: job.attempt,
    maxRetries: job.max_retries,
  };
}

export async function getJobById(id) {
  const { rows } = await pool.query('SELECT * FROM jobs WHERE id = $1', [id]);
  return rows[0] || null;
}

export async function getJobEvents(id) {
  const { rows } = await pool.query(
    'SELECT * FROM job_events WHERE job_id = $1 ORDER BY created_at ASC',
    [id]
  );
  return rows;
}

export async function listJobs({ status, type, page = 1, pageSize = 25 }) {
  const conditions = [];
  const params = [];
  if (status) {
    params.push(status);
    conditions.push(`status = $${params.length}`);
  }
  if (type) {
    params.push(type);
    conditions.push(`type = $${params.length}`);
  }
  const where = conditions.length ? `WHERE ${conditions.join(' AND ')}` : '';
  const offset = (Math.max(1, page) - 1) * pageSize;

  params.push(pageSize, offset);
  const { rows } = await pool.query(
    `SELECT * FROM jobs ${where} ORDER BY created_at DESC LIMIT $${params.length - 1} OFFSET $${params.length}`,
    params
  );
  const countParams = params.slice(0, params.length - 2);
  const { rows: countRows } = await pool.query(
    `SELECT COUNT(*)::int AS count FROM jobs ${where}`,
    countParams
  );
  return { jobs: rows, total: countRows[0].count, page, pageSize };
}

/** FR-4.3: manually re-queue a DLQ/failed job. */
export async function retryJob(id) {
  const job = await getJobById(id);
  if (!job) return null;
  if (!['dead', 'failed'].includes(job.status)) {
    const err = new Error(`Job ${id} is not in a retryable state (status=${job.status})`);
    err.code = 'INVALID_STATE';
    throw err;
  }

  const { rows } = await pool.query(
    `UPDATE jobs SET status = 'queued', attempt = 0, error = NULL, worker_id = NULL,
                     completed_at = NULL, scheduled_for = NULL
     WHERE id = $1 AND status IN ('dead','failed') RETURNING *`,
    [id]
  );
  const updated = rows[0];
  if (!updated) {
    const current = await getJobById(id);
    const err = new Error(`Job ${id} is not in a retryable state (status=${current?.status || 'missing'})`);
    err.code = 'INVALID_STATE';
    throw err;
  }
  await logEvent(id, 'queued', 'Manually re-queued by operator');

  const envelope = toEnvelope(updated);
  await redis.hset(JOB_DATA_KEY, id, JSON.stringify(envelope));
  await redis.lpush(queueKey(updated.priority), id);
  await publishEvent({ jobId: id, status: 'queued', message: 'Manually re-queued by operator' });

  return updated;
}

/** DELETE /jobs/:id -- cancel a queued (not-yet-started) job. */
export async function cancelJob(id) {
  const job = await getJobById(id);
  if (!job) return null;
  if (!['queued', 'delayed'].includes(job.status)) {
    const err = new Error(`Job ${id} cannot be cancelled from status=${job.status}`);
    err.code = 'INVALID_STATE';
    throw err;
  }

  const { rows } = await pool.query(
    `UPDATE jobs SET status = 'cancelled', error = 'Cancelled by operator'
     WHERE id = $1 AND status IN ('queued','delayed') RETURNING *`,
    [id]
  );
  if (!rows[0]) {
    const current = await getJobById(id);
    const err = new Error(`Job ${id} cannot be cancelled from status=${current?.status || 'missing'}`);
    err.code = 'INVALID_STATE';
    throw err;
  }
  await redis.lrem(queueKey(job.priority), 0, id);
  await redis.zrem(DELAYED_KEY, id);
  await redis.hdel(JOB_DATA_KEY, id);
  await logEvent(id, 'cancelled', 'Cancelled by operator');
  await publishEvent({ jobId: id, status: 'cancelled', message: 'Cancelled by operator' });
  return rows[0];
}

export async function logEvent(jobId, status, message) {
  await pool.query(
    'INSERT INTO job_events (job_id, status, message) VALUES ($1,$2,$3)',
    [jobId, status, message || null]
  );
}

export async function publishEvent(event) {
  await redis.publish(EVENTS_CHANNEL, JSON.stringify({ ...event, ts: new Date().toISOString() }));
}

/**
 * FR-2.2 promotion: atomically move each Redis reference and only
 * advance a still-delayed database row, avoiding active-state regression.
 */
export async function promoteDueDelayedJobs(limit = 100) {
  const now = Date.now();
  const dueIds = await redis.zrangebyscore(DELAYED_KEY, 0, now, 'LIMIT', 0, limit);
  let promoted = 0;
  for (const id of dueIds) {
    const moved = await redis.eval(
      `local raw = redis.call('HGET', KEYS[2], ARGV[1])
       if not raw then return 0 end
       local removed = redis.call('ZREM', KEYS[1], ARGV[1])
       if removed == 0 then return 0 end
       local envelope = cjson.decode(raw)
       redis.call('LPUSH', ARGV[2] .. envelope.priority, ARGV[1])
       return 1`,
      2, DELAYED_KEY, JOB_DATA_KEY, id, 'queue:'
    );
    if (!moved) continue;
    const changed = await pool.query(
      `UPDATE jobs SET status = 'queued' WHERE id = $1 AND status = 'delayed'`, [id]
    );
    if (changed.rowCount === 0) continue;
    await logEvent(id, 'queued', 'Delayed job promoted to active queue');
    await publishEvent({ jobId: id, status: 'queued', message: 'Delayed job promoted' });
    promoted += 1;
  }
  return promoted;
}

/** Restore queued/delayed Redis state after a process dies between Postgres and Redis writes. */
export async function reconcileLiveJobs() {
  const { rows } = await pool.query(
    `SELECT * FROM jobs
     WHERE status IN ('queued','delayed') AND updated_at < now() - interval '10 seconds'
     ORDER BY updated_at ASC`
  );
  const workers = await redis.smembers(WORKERS_SET_KEY);
  let repaired = 0;
  for (const job of rows) {
    const current = await pool.query(
      'SELECT status, updated_at FROM jobs WHERE id = $1', [job.id]
    );
    if (current.rows[0]?.status !== job.status || new Date(current.rows[0].updated_at).getTime() !== new Date(job.updated_at).getTime()) {
      continue;
    }
    const envelope = JSON.stringify(toEnvelope(job));
    let result;
    if (job.status === 'queued') {
      const queueKeys = ['high', 'normal', 'low'].map(queueKey);
      const workerKeys = workers.map(processingKey);
      const keys = [...queueKeys, ...workerKeys];
      result = await redis.eval(
        `redis.call('HSET', KEYS[1], ARGV[1], ARGV[2])
         for i = 2, #KEYS do
           if redis.call('LPOS', KEYS[i], ARGV[1]) then return 0 end
         end
         local queue = KEYS[2]
         if ARGV[3] == 'normal' then queue = KEYS[3]
         elseif ARGV[3] == 'low' then queue = KEYS[4] end
         redis.call('LPUSH', queue, ARGV[1])
         return 1`,
        1 + keys.length, JOB_DATA_KEY, ...keys, job.id, envelope, job.priority
      );
    } else {
      result = await redis.eval(
        `redis.call('HSET', KEYS[1], ARGV[1], ARGV[2])
         if redis.call('ZSCORE', KEYS[2], ARGV[1]) then return 0 end
         local score = ARGV[3]
         if not score then score = tostring(redis.call('TIME')[1] * 1000) end
         redis.call('ZADD', KEYS[2], score, ARGV[1])
         return 1`,
        2, JOB_DATA_KEY, DELAYED_KEY, job.id, envelope,
        job.scheduled_for ? new Date(job.scheduled_for).getTime() : Date.now()
      );
    }
    repaired += Number(result || 0);
  }
  return repaired;
}

/** FR-6.4 / GET /queues/stats support. */
export async function getQueueStats() {
  const [high, normal, low, delayed] = await Promise.all([
    redis.llen(queueKey('high')),
    redis.llen(queueKey('normal')),
    redis.llen(queueKey('low')),
    redis.zcard(DELAYED_KEY),
  ]);

  const { rows: statusCounts } = await pool.query(
    `SELECT status, COUNT(*)::int AS count FROM jobs GROUP BY status`
  );
  const byStatus = Object.fromEntries(statusCounts.map((r) => [r.status, r.count]));

  const { rows: throughputRows } = await pool.query(
    `SELECT COUNT(*)::int AS count FROM jobs
     WHERE status = 'completed' AND completed_at > now() - interval '1 minute'`
  );

  const { rows: failRows } = await pool.query(
    `SELECT
        COUNT(*) FILTER (WHERE status IN ('failed','dead'))::int AS failed,
        COUNT(*)::int AS total
     FROM jobs WHERE created_at > now() - interval '1 hour'`
  );
  const failureRate = failRows[0].total > 0 ? failRows[0].failed / failRows[0].total : 0;

  return {
    queueDepth: { high, normal, low, delayed },
    byStatus,
    throughputPerMin: throughputRows[0].count,
    failureRateLastHour: Number(failureRate.toFixed(4)),
    dlqCount: byStatus.dead || 0,
  };
}
