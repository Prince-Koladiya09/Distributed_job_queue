import { queueKey, processingKey, JOB_DATA_KEY, HEARTBEATS_KEY, PRIORITIES } from '@jobqueue/shared';

/**
 * FR-3.1: Workers shall atomically claim a job such that no two
 * workers process the same job, using an atomic primitive (LMOVE).
 *
 * We poll high -> normal -> low (section 5.3) using a short blocking
 * BLMOVE on each list in turn so a worker doesn't busy-loop when all
 * queues are empty, while still respecting priority ordering (a
 * single BLMOVE across multiple keys isn't atomic-safe for priority
 * ordering in Redis, so we do bounded-timeout attempts per priority).
 */
export async function claimNextJob(redis, workerId, { blockSeconds = 1 } = {}) {
  for (const priority of PRIORITIES) {
    // Claim and initial heartbeat share one Redis script, closing the
    // LMOVE-to-HSET window in which the reaper could mistake a live job for orphaned.
    const id = await redis.eval(
      `local id = redis.call('RPOP', KEYS[1])
       if not id then return nil end
       redis.call('LPUSH', KEYS[2], id)
       redis.call('HSET', KEYS[3], id, ARGV[1])
       return id`,
      3, queueKey(priority), processingKey(workerId), HEARTBEATS_KEY, Date.now()
    );
    if (id) {
      const raw = await redis.hget(JOB_DATA_KEY, id);
      const envelope = raw ? JSON.parse(raw) : { id };
      return { id, priority, envelope };
    }
  }
  if (blockSeconds > 0) await new Promise((resolve) => setTimeout(resolve, blockSeconds * 1000));
  return null;
}

/** Remove a job from the worker's processing list once it's finished. */
export async function releaseJob(redis, workerId, jobId) {
  await redis.lrem(processingKey(workerId), 0, jobId);
  await redis.hdel(HEARTBEATS_KEY, jobId);
}

/** Refresh the heartbeat while a job is still executing (used by process.js). */
export async function heartbeat(redis, jobId) {
  await redis.hset(HEARTBEATS_KEY, jobId, Date.now());
}
