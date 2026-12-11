<?php

declare(strict_types=1);

namespace ReliableQueue\Tests\Integration;

use PHPUnit\Framework\TestCase;
use Redis;
use RedisException;
use ReliableQueue\Clock\FrozenClock;
use ReliableQueue\RedisQueue;

/**
 * Integration tests use a real Redis (REDIS_HOST/REDIS_PORT, default 127.0.0.1:6379)
 * and database 15, which is flushed before each test.
 */
abstract class RedisTestCase extends TestCase
{
    protected Redis $redis;
    protected FrozenClock $clock;
    protected RedisQueue $queue;

    protected function setUp(): void
    {
        $this->redis = new Redis();
        try {
            $this->redis->connect(getenv('REDIS_HOST') ?: '127.0.0.1', (int) (getenv('REDIS_PORT') ?: 6379), 1.0);
        } catch (RedisException $e) {
            self::markTestSkipped('Redis not reachable: ' . $e->getMessage());
        }
        $this->redis->select(15);
        $this->redis->flushDB();

        $this->clock = new FrozenClock();
        $this->queue = new RedisQueue($this->redis, 'test', $this->clock);
    }
}
