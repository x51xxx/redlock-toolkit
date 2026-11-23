/**
 * RedlockToolkit - Advanced Features Example
 *
 * Demonstrates: contention errors, TTL management, metrics collection,
 * force release, lock status, lock instance methods, and the exact
 * multi-node semaphore (`mode: 'slots'`).
 *
 * Requires a running Redis (localhost:6379 by default; override with
 * REDIS_HOST / REDIS_PORT). Writes keys under the `myapp:` prefix in DBs 0-2.
 *
 * Usage:
 *   npx tsx examples/advanced-features.ts
 */

import Redis from 'ioredis';
import RedlockToolkit, {
  ConsensusError,
  LockTimeoutError,
  ResourceLockedError,
  holderFingerprint,
  isResourceLocked,
} from '../src/index';

const REDIS_HOST = process.env.REDIS_HOST ?? 'localhost';
const REDIS_PORT = Number(process.env.REDIS_PORT ?? 6379);

async function main() {
  console.log('RedlockToolkit - Advanced Features\n');

  // Three DBs on one server keep the demo self-contained. In production each
  // client must point at an independent Redis node.
  const clients = [0, 1, 2].map(
    (db) => new Redis({ host: REDIS_HOST, port: REDIS_PORT, db }),
  );

  const redlock = new RedlockToolkit({
    clients,
    defaultLockOptions: {
      ttl: 5000,
      retryCount: 3,
      retryDelay: 200,
      retryJitter: 50,
      driftFactor: 0.01,
      autoExtendThreshold: 1000,
    },
    circuitBreaker: {
      failureThreshold: 5,
      resetTimeout: 30000,
      maxRetries: 3,
    },
    enableMetrics: true,
    keyPrefix: 'myapp',
  });

  // Listen for circuit breaker state changes
  redlock.on('circuit:stateChanged', (newState) => {
    console.log(`  [event] Circuit breaker state: ${newState}`);
  });

  try {
    // --- 1. Contention Errors ---
    console.log('1. Contention Errors\n');

    const lock1 = await redlock.acquire('resource:error-test');
    console.log(`  First lock acquired (fingerprint ${holderFingerprint(lock1.identifier)})`);

    // Without retries: a held resource throws ResourceLockedError (kind 'busy').
    // It extends ConsensusError, so older catch blocks keep working.
    try {
      await redlock.acquire('resource:error-test', { retryCount: 0 });
    } catch (error) {
      if (error instanceof ResourceLockedError) {
        console.log(`  ResourceLockedError, kind=${error.kind}, holder=${error.holderFingerprint}`);
        console.log(`  Held by our first lock: ${error.holderFingerprint === holderFingerprint(lock1.identifier)}`);
        console.log(`  Per-node outcomes: ${error.nodes?.map((n) => n.outcome).join(', ')}`);
      } else if (error instanceof ConsensusError) {
        // 'split': simultaneous contenders split the votes, nobody holds it.
        // 'unavailable': Redis errors decided the round, not contention.
        console.log(`  ConsensusError, kind=${error.kind}`);
      } else {
        throw error;
      }
    }

    // With retries: LockTimeoutError keeps the last attempt's error as `cause`.
    try {
      await redlock.acquire('resource:error-test', { retryCount: 2, retryDelay: 100 });
    } catch (error) {
      if (error instanceof LockTimeoutError) {
        console.log(`  LockTimeoutError after ${error.attemptsCount} attempts, lastFailure=${error.lastFailure}`);
        console.log(`  isResourceLocked(error): ${isResourceLocked(error)}`);
      } else {
        throw error;
      }
    }

    await lock1.release();
    console.log('  Lock released.\n');

    // --- 2. TTL Management ---
    console.log('2. TTL Management\n');

    const lock2 = await redlock.acquire('resource:ttl-test', { ttl: 3000 });
    console.log(`  Acquired with TTL: ${lock2.timeToExpiration}ms`);

    await new Promise(resolve => setTimeout(resolve, 1000));
    console.log(`  After 1s, remaining: ${lock2.timeToExpiration}ms`);

    await lock2.release();
    console.log('  Released before expiration.\n');

    // --- 3. Metrics Collection ---
    console.log('3. Metrics\n');

    for (let i = 0; i < 5; i++) {
      const lock = await redlock.acquire(`unique:metric:test:${i}:${Date.now()}`);
      await new Promise(resolve => setTimeout(resolve, Math.random() * 100));
      await lock.release();
    }

    const metrics = redlock.getMetrics();
    console.log('  Metrics summary:');
    console.log(`    Locks acquired:      ${metrics.locksAcquired}`);
    console.log(`    Locks released:      ${metrics.locksReleased}`);
    console.log(`    Failed acquisitions: ${metrics.failedAcquisitions}`);
    console.log(`    Active locks:        ${metrics.activeLocks}`);
    console.log(`    Avg lock duration:   ${metrics.averageLockDuration.toFixed(2)}ms\n`);

    // Prometheus export
    const prometheusText = redlock.exportMetrics();
    console.log('  Prometheus export (first 3 lines):');
    prometheusText.split('\n').slice(0, 3).forEach(line => {
      console.log(`    ${line}`);
    });
    console.log();

    // --- 4. Force Release (Admin Operation) ---
    console.log('4. Administrative Operations\n');

    await redlock.acquire('admin:stuck-resource'); // never released by its holder
    console.log('  Created a stuck lock');

    const releaseResult = await redlock.forceRelease(['admin:stuck-resource']);
    console.log(`  Force released: ${releaseResult.releasedCount} locks`);

    const newLock = await redlock.acquire('admin:stuck-resource');
    console.log('  Successfully acquired previously stuck resource');
    await newLock.release();
    console.log();

    // --- 5. Lock Status Check ---
    console.log('5. Lock Status\n');

    const statusLock = await redlock.acquire('status:check-test', { ttl: 10000 });

    const statuses = await redlock.getStatus(['status:check-test', 'status:nonexistent']);
    for (const s of statuses) {
      if (s.locked) {
        console.log(`  ${s.resource}: locked by ${s.holder?.slice(0, 8)}... (TTL: ${s.ttl}ms)`);
      } else {
        console.log(`  ${s.resource}: not locked`);
      }
    }

    await statusLock.release();
    console.log();

    // --- 6. Lock Instance Methods ---
    console.log('6. Lock Instance Methods\n');

    const lock6 = await redlock.acquire('instance:test');
    const info = lock6.getInfo();
    console.log(`  Acquired at: ${new Date(info.acquisitionTime).toISOString()}`);
    console.log(`  Duration:    ${lock6.duration}ms`);
    console.log(`  TTL left:    ${lock6.timeToExpiration}ms`);
    console.log(`  isValid:     ${lock6.isValid}`);
    console.log(`  isExpired:   ${lock6.isExpired}`);

    await lock6.extend(10000);
    console.log(`  Extended (count: ${lock6.extensions}), new TTL: ${lock6.timeToExpiration}ms`);

    // JSON representation
    const json = lock6.toJSON();
    console.log(`  toJSON keys: ${Object.keys(json).join(', ')}`);

    await lock6.release();
    console.log();

    // --- 7. Performance Summary ---
    console.log('7. Performance Summary\n');

    const summary = redlock.getPerformanceSummary();
    console.log(`  Success rate:        ${(summary.successRate * 100).toFixed(1)}%`);
    console.log(`  Avg acquire latency: ${summary.averageAcquisitionLatency.toFixed(2)}ms`);
    console.log(`  Retry rate:          ${(summary.retryRate * 100).toFixed(1)}%`);
    console.log(`  Circuit breaker:     ${summary.circuitBreakerHealth.overallState}\n`);

    // --- 8. Exact Semaphore Across Nodes ---
    console.log('8. Semaphore, slots mode\n');

    // The default 'counter' mode counts permits per node, so on several nodes
    // it can admit more than maxPermits holders. 'slots' takes one of K mutex
    // slots on a quorum and never admits more than K. Every client of one
    // semaphore must use the same mode: the two modes use different keys.
    const semaphoreOptions = { maxPermits: 2, mode: 'slots' as const, ttl: 5000, retryCount: 0 };
    const permitA = await redlock.acquireSemaphore('gpu-pool', semaphoreOptions);
    const permitB = await redlock.acquireSemaphore('gpu-pool', semaphoreOptions);
    console.log('  Two permits acquired');

    try {
      await redlock.acquireSemaphore('gpu-pool', semaphoreOptions);
      console.log('  Unexpected: a third permit was granted');
    } catch (error) {
      console.log(`  Third permit refused: ${(error as Error).constructor.name}`);
    }

    const status = await redlock.getSemaphoreStatus('gpu-pool', 2, { mode: 'slots' });
    console.log(`  Status: ${JSON.stringify(status)}`);

    await permitA.release();
    await permitB.release();
    console.log();

    console.log('All advanced examples completed.');

  } catch (error) {
    console.error('Error:', error);
  } finally {
    await redlock.shutdown();
    for (const client of clients) {
      client.disconnect();
    }
  }
}

main().catch(console.error);
