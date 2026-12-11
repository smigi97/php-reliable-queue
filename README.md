# php-reliable-queue

[![CI](https://github.com/smigi97/php-reliable-queue/actions/workflows/ci.yml/badge.svg)](https://github.com/smigi97/php-reliable-queue/actions/workflows/ci.yml)

> **Personal portfolio project.** A small job queue on Redis, written to show how
> background-job guarantees work under the hood, things a framework queue normally hides.
> It is not used in production. For a real Laravel app, use Laravel's queue; this
> repo is about the mechanics.

What it gives you:

- **At-least-once delivery.** A job is leased to one worker. If that worker dies, the
  lease expires and another worker picks the job up.
- **Retries with exponential backoff and full jitter**, then a **dead-letter queue** that
  keeps the payload, attempt count and last error for inspection.
- **Fencing tokens.** A worker whose lease expired cannot ack, retry or bury a job that
  another worker now holds.
- **Poison-job protection.** Attempts are counted when a job is reserved, not when it
  throws, so a job that crashes the whole PHP process still ends up dead-lettered.
- **Delayed jobs and deduplication keys** (`push(..., uniqueKey: 'sync:tenant-7')`).
- **Graceful shutdown** on SIGTERM/SIGINT: the current job finishes first.

Every state change is a single Lua script, so a job is always in exactly one place:
ready, delayed, leased or dead. That holds even if PHP dies halfway through a call.

## Use it

```php
$redis = new Redis();
$redis->connect('127.0.0.1');
$queue = new ReliableQueue\RedisQueue($redis, 'emails');

$queue->push('welcome-email', ['user_id' => 42]);
$queue->push('digest', ['user_id' => 42], delaySeconds: 3600, uniqueKey: 'digest:42');

$worker = new ReliableQueue\Worker($queue, maxAttempts: 5, leaseSeconds: 60);
$worker->on('welcome-email', function (ReliableQueue\Job $job) {
    // Must be idempotent: at-least-once means it can run twice.
    // Throw PermanentFailure for errors a retry cannot fix (e.g. user deleted).
});
$worker->listenForSignals();
$worker->run(maxJobs: 1000); // then let your supervisor restart it, to cap memory growth
```

## Run the demo

```bash
docker compose up --build -d          # Redis + 2 competing workers
docker compose run --rm dispatch 50   # queue 50 jobs (some fail at random, some permanently)
docker compose logs -f worker         # JSON log lines: job.done / job.retry / job.dead
docker compose run --rm inspect       # counts + the dead-letter queue
```

Without Docker: run `redis-server`, `composer install`, then `php examples/worker.php` in
two terminals and `php examples/dispatch.php 50` in a third.

## Tests

```bash
composer install
vendor/bin/phpunit     # needs Redis on 127.0.0.1:6379 (uses DB 15 and flushes it)
```

The tests run against real Redis, because the guarantees live in the Lua scripts. Time is
injected (`FrozenClock`), so lease expiry, delayed jobs and backoff are tested
deterministically without sleeping. CI runs them on PHP 8.3 and 8.4, then runs the
compose demo end to end.

## Design decision: leases in a sorted set, plus a fencing token

The common Redis pattern is `BLMOVE ready → processing:<worker>`, with one processing list
per worker. Crash recovery then needs to know which workers are dead, which means
heartbeats and a registry of worker ids.

Here, a reservation just writes `job id → lease expiry` into one sorted set. Any worker
can recover crashed jobs with a single `ZRANGEBYSCORE leases -inf now`, and nothing needs
to know which workers exist. The cost: workers poll (`LPOP` plus a short sleep) instead
of blocking on `BLMOVE`, so an idle queue makes a few cheap requests per second, and a
job can wait up to `idleSleepSeconds` before pickup.

Leases bring their own problem, and a test in this repo caught it in my first version. A
worker that stalls past its lease can come back and ack a job that has already been handed
to someone else, and that ack would delete the job while the second worker is still
running it. So each reservation gets a random token, and ack, release and bury only
succeed if the caller's token is still the current one. The late worker gets `false` and
logs `job.lease_lost` instead.

Choosing `leaseSeconds` is the real trade-off. Too short, and slow jobs get run twice. Too
long, and a crashed worker's job sits idle until the lease runs out. Lease renewal for
long-running jobs would be the next feature.

## Stack

PHP 8.3/8.4 · phpredis · Redis Lua scripting · pcntl · PHPUnit 11 · Docker Compose ·
GitHub Actions

## Licence

MIT
