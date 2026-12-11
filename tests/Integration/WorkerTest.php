<?php

declare(strict_types=1);

namespace ReliableQueue\Tests\Integration;

use ReliableQueue\Backoff;
use ReliableQueue\Job;
use ReliableQueue\PermanentFailure;
use ReliableQueue\Worker;
use RuntimeException;

final class WorkerTest extends RedisTestCase
{
    /** @var list<array{string, array<string, mixed>}> */
    private array $events = [];

    private function worker(int $maxAttempts = 3): Worker
    {
        return new Worker(
            $this->queue,
            maxAttempts: $maxAttempts,
            leaseSeconds: 30,
            backoff: new Backoff(10.0, 60.0, static fn (float $min, float $max) => $max),
            log: function (string $event, array $context): void {
                $this->events[] = [$event, $context];
            },
            sleep: static fn () => null,
        );
    }

    /** @return list<string> */
    private function eventNames(): array
    {
        return array_column($this->events, 0);
    }

    public function testSuccessfulJobIsAcked(): void
    {
        $seen = [];
        $this->queue->push('greet', ['name' => 'Ana']);

        $processed = $this->worker()->on('greet', function (Job $job) use (&$seen): void {
            $seen[] = $job->payload['name'];
        })->run(stopWhenEmpty: true);

        self::assertSame(1, $processed);
        self::assertSame(['Ana'], $seen);
        self::assertSame(['job.done'], $this->eventNames());
        self::assertSame(['ready' => 0, 'delayed' => 0, 'leased' => 0, 'dead' => 0], $this->queue->stats());
    }

    public function testFailingJobIsRetriedWithBackoffThenSucceeds(): void
    {
        $calls = 0;
        $worker = $this->worker()->on('flaky', function () use (&$calls): void {
            if (++$calls < 3) {
                throw new RuntimeException('upstream timeout');
            }
        });
        $this->queue->push('flaky');

        $worker->run(stopWhenEmpty: true);
        self::assertSame(['delayed' => 1], array_intersect_key($this->queue->stats(), ['delayed' => 0]));
        self::assertSame(10.0, $this->events[0][1]['delay']);

        $this->clock->advance(10);
        $worker->run(stopWhenEmpty: true);
        self::assertSame(20.0, $this->events[1][1]['delay']);

        $this->clock->advance(20);
        $worker->run(stopWhenEmpty: true);

        self::assertSame(3, $calls);
        self::assertSame(['job.retry', 'job.retry', 'job.done'], $this->eventNames());
    }

    public function testJobGoesToDeadLetterAfterMaxAttempts(): void
    {
        $worker = $this->worker(maxAttempts: 2)->on('broken', static function (): void {
            throw new RuntimeException('always fails');
        });
        $this->queue->push('broken', ['id' => 1]);

        $worker->run(stopWhenEmpty: true);
        $this->clock->advance(60);
        $worker->run(stopWhenEmpty: true);

        self::assertSame(['job.retry', 'job.dead'], $this->eventNames());
        self::assertSame(1, $this->queue->stats()['dead']);
        self::assertSame('RuntimeException: always fails', $this->queue->deadJobs()[0]['error']);
    }

    public function testPermanentFailureSkipsRetries(): void
    {
        $this->queue->push('charge', ['order' => 'missing']);

        $this->worker()->on('charge', static function (): void {
            throw new PermanentFailure('Order no longer exists');
        })->run(stopWhenEmpty: true);

        self::assertSame(['job.dead'], $this->eventNames());
        self::assertSame('permanent_failure', $this->events[0][1]['reason']);
    }

    public function testUnknownJobTypeIsDeadLettered(): void
    {
        $this->queue->push('nobody-handles-this');

        $this->worker()->run(stopWhenEmpty: true);

        self::assertSame('no_handler', $this->events[0][1]['reason']);
        self::assertSame(1, $this->queue->stats()['dead']);
    }

    public function testPoisonJobThatCrashesTheWorkerEventuallyDies(): void
    {
        // Simulate a job that kills the process: reserve it, never ack, let the lease expire.
        $this->queue->push('segfaults');
        for ($i = 0; $i < 3; $i++) {
            self::assertNotNull($this->queue->reserve(30));
            $this->clock->advance(31);
            $this->queue->reclaimExpired();
        }

        $ran = false;
        $this->worker(maxAttempts: 3)->on('segfaults', static function () use (&$ran): void {
            $ran = true;
        })->run(stopWhenEmpty: true);

        self::assertFalse($ran, 'a job past max attempts must not run again');
        self::assertSame('lease_expired_too_often', $this->events[0][1]['reason']);
    }

    public function testMaxJobsAndStop(): void
    {
        foreach (range(1, 5) as $i) {
            $this->queue->push('n', ['i' => $i]);
        }
        $worker = $this->worker();
        $worker->on('n', static function (Job $job) use ($worker): void {
            if ($job->payload['i'] === 4) {
                $worker->stop();
            }
        });

        self::assertSame(2, $worker->run(maxJobs: 2));
        self::assertSame(2, $worker->run(), 'stop() after job 4 ends the run once that job is done');
        self::assertSame(1, $this->queue->stats()['ready']);
    }
}
