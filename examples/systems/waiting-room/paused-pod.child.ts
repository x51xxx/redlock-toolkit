/**
 * Test-only: one admitter pod in its own OS process, so the test can freeze it with SIGSTOP (a real process pause:
 * its timers, its lease extension and its loop all stop) and resume it with SIGCONT.
 * Prints one JSON line per event to stdout. Config via env: WR_PORT, WR_PREFIX, WR_SECRET.
 */
import Redis from 'ioredis';
import RedlockToolkit from '../../../src/index';
import { AdmitterPod } from './admitter';
import { DEFAULT_AIMD } from './aimd';
import { MutableHealth, RecordingPublisher } from './fakes';
import { WaitingRoom } from './waiting-room';

const port = Number(process.env.WR_PORT);
const conn = (): Redis => {
  const c = new Redis({ port, host: '127.0.0.1', maxRetriesPerRequest: 0, retryStrategy: () => null });
  c.on('error', () => undefined);
  return c;
};
const say = (o: Record<string, unknown>): void => {
  process.stdout.write(`${JSON.stringify({ ...o, t: Date.now() })}\n`);
};

const toolkit = new RedlockToolkit({ clients: [conn()], keyPrefix: process.env.WR_PREFIX, logger: false, enableMetrics: false });
toolkit.on('error', () => undefined);
const room = new WaitingRoom(conn(), { eventId: 'E1', prefix: process.env.WR_PREFIX, secret: String(process.env.WR_SECRET) });
const pod = new AdmitterPod(
  toolkit,
  room,
  { health: new MutableHealth(), publisher: new RecordingPublisher() },
  {
    ttl: 1_500,
    autoExtendThreshold: 600,
    tickMs: 250,
    retryEveryMs: 100,
    initialRate: 100,
    aimd: { ...DEFAULT_AIMD, increase: 0, minRate: 100 },
    onLease: (l) => {
      say({ ev: l ? 'lease' : 'lease-end' });
      l?.addEventListener('abort', () => say({ ev: 'abort' }));
    },
    onTick: ({ next, leaseAborted }) => say({ ev: 'tick', next, leaseAborted }),
  },
).start();

process.on('SIGTERM', () => {
  void pod
    .stop()
    .then(() => toolkit.shutdown())
    .finally(() => process.exit(0));
});
