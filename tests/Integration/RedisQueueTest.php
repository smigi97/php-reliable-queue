<?php

declare(strict_types=1);

namespace ReliableQueue\Tests\Integration;

final class RedisQueueTest extends RedisTestCase
{
    public function testFifoReserveAndAck(): void
    {
        $first = $this->queue->push('email', ['to' => 'a@example.test']);
        $this->queue->push('email', ['to' => 'b@example.test']);

        $job = $this->queue->reserve(30);
        self::assertNotNull($job);
        self::assertSame($first, $job->id);
        self::assertSame(['to' => 'a@example.test'], $job->payload);
        self::assertSame(1, $job->attempts);
        self::assertSame(['ready' => 1, 'delayed' => 0, 'leased' => 1, 'dead' => 0], $this->queue->stats());

        self::assertTrue($this->queue->ack($job));
        self::assertSame(['ready' => 1, 'delayed' => 0, 'leased' => 0, 'dead' => 0], $this->queue->stats());
        self::assertFalse($this->redis->hExists('{test}:jobs', $job->id));
    }

    public function testEmptyQueueReturnsNull(): void
    {
        self::assertNull($this->queue->reserve(30));
    }

    public function testDelayedJobBecomesReadyOnlyWhenDue(): void
    {
        $this->queue->push('report', [], delaySeconds: 60);

        self::assertSame(0, $this->queue->promoteDue());
        self::assertNull($this->queue->reserve(30));

        $this->clock->advance(60);
        self::assertSame(1, $this->queue->promoteDue());
        self::assertNotNull($this->queue->reserve(30));
    }

    public function testExpiredLeaseIsReclaimedAndAttemptsKeepCounting(): void
    {
        $this->queue->push('import');
        $crashed = $this->queue->reserve(30);
        self::assertNotNull($crashed);

        $this->clock->advance(29);
        self::assertSame(0, $this->queue->reclaimExpired());

        $this->clock->advance(2);
        self::assertSame(1, $this->queue->reclaimExpired());

        $retry = $this->queue->reserve(30);
        self::assertSame($crashed->id, $retry?->id);
        self::assertSame(2, $retry->attempts);
    }

    public function testLateAckFromWorkerThatLostItsLeaseIsRejected(): void
    {
        $this->queue->push('import');
        $slow = $this->queue->reserve(10);
        $this->clock->advance(11);
        $this->queue->reclaimExpired();
        $fast = $this->queue->reserve(10);

        self::assertFalse($this->queue->ack($slow), 'lease was taken over; slow worker must find out');
        self::assertFalse($this->queue->release($slow, 0));
        self::assertFalse($this->queue->bury($slow, 'late'));
        self::assertTrue($this->queue->ack($fast));
        self::assertSame(['ready' => 0, 'delayed' => 0, 'leased' => 0, 'dead' => 0], $this->queue->stats());
    }

    public function testReleaseSchedulesRetry(): void
    {
        $this->queue->push('webhook');
        $job = $this->queue->reserve(30);

        self::assertTrue($this->queue->release($job, 5));
        self::assertSame(['ready' => 0, 'delayed' => 1, 'leased' => 0, 'dead' => 0], $this->queue->stats());

        $this->clock->advance(5);
        $this->queue->promoteDue();
        self::assertSame(2, $this->queue->reserve(30)?->attempts);
    }

    public function testBuryMovesJobToDeadLetterWithError(): void
    {
        $this->queue->push('charge', ['order' => 42]);
        $job = $this->queue->reserve(30);

        self::assertTrue($this->queue->bury($job, 'card declined'));

        self::assertSame(['ready' => 0, 'delayed' => 0, 'leased' => 0, 'dead' => 1], $this->queue->stats());
        $dead = $this->queue->deadJobs();
        self::assertSame($job->id, $dead[0]['id']);
        self::assertSame('card declined', $dead[0]['error']);
        self::assertSame(['order' => 42], $dead[0]['payload']);
    }

    public function testUniqueKeyDeduplicatesUntilItExpires(): void
    {
        self::assertNotNull($this->queue->push('sync-tenant', ['id' => 7], uniqueKey: 'sync:7', uniqueTtlSeconds: 1));
        self::assertNull($this->queue->push('sync-tenant', ['id' => 7], uniqueKey: 'sync:7'));
        self::assertNotNull($this->queue->push('sync-tenant', ['id' => 8], uniqueKey: 'sync:8'));
        self::assertSame(2, $this->queue->stats()['ready']);
    }

    public function testQueuesAreIsolatedByName(): void
    {
        $this->queue->push('a');
        $other = new \ReliableQueue\RedisQueue($this->redis, 'other', $this->clock);

        self::assertNull($other->reserve(30));
    }
}
