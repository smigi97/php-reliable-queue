<?php

declare(strict_types=1);

namespace ReliableQueue;

use JsonException;
use Redis;
use ReliableQueue\Clock\Clock;
use ReliableQueue\Clock\SystemClock;
use RuntimeException;

/**
 * At-least-once job queue on plain Redis data structures.
 *
 * Keys (all share the {name} hash tag, so the Lua scripts also work on Redis Cluster):
 *   {name}:ready     LIST  job ids waiting to run, FIFO
 *   {name}:delayed   ZSET  job id => unix time it becomes ready (retries, delayed jobs)
 *   {name}:leases    ZSET  job id => unix time its current lease expires
 *   {name}:jobs      HASH  job id => JSON body
 *   {name}:attempts  HASH  job id => times reserved
 *   {name}:tokens    HASH  job id => token of the current lease (fencing token)
 *   {name}:dead      LIST  ids of jobs that gave up (body kept in {name}:failed)
 *   {name}:failed    HASH  job id => JSON body + last error
 *   {name}:unique:*  STRING dedup keys
 *
 * Every state change is a Lua script, so a job is always in exactly one of
 * ready / delayed / leased / dead, even if the PHP process dies mid-call.
 */
final class RedisQueue
{
    private const PUSH = <<<'LUA'
        -- KEYS: jobs, ready, delayed, uniqueKey|''   ARGV: id, body, availableAt, now, uniqueTtl
        if KEYS[4] ~= '' then
            if not redis.call('SET', KEYS[4], ARGV[1], 'NX', 'EX', ARGV[5]) then
                return 0
            end
        end
        redis.call('HSET', KEYS[1], ARGV[1], ARGV[2])
        if tonumber(ARGV[3]) > tonumber(ARGV[4]) then
            redis.call('ZADD', KEYS[3], ARGV[3], ARGV[1])
        else
            redis.call('RPUSH', KEYS[2], ARGV[1])
        end
        return 1
        LUA;

    private const RESERVE = <<<'LUA'
        -- KEYS: ready, leases, jobs, attempts, tokens   ARGV: leaseUntil, token
        local id = redis.call('LPOP', KEYS[1])
        if not id then return false end
        redis.call('ZADD', KEYS[2], ARGV[1], id)
        redis.call('HSET', KEYS[5], id, ARGV[2])
        local attempts = redis.call('HINCRBY', KEYS[4], id, 1)
        return {id, redis.call('HGET', KEYS[3], id), attempts}
        LUA;

    private const ACK = <<<'LUA'
        -- KEYS: leases, jobs, attempts, tokens   ARGV: id, token
        if redis.call('HGET', KEYS[4], ARGV[1]) ~= ARGV[2] then return 0 end
        if redis.call('ZREM', KEYS[1], ARGV[1]) == 0 then return 0 end
        redis.call('HDEL', KEYS[2], ARGV[1])
        redis.call('HDEL', KEYS[3], ARGV[1])
        redis.call('HDEL', KEYS[4], ARGV[1])
        return 1
        LUA;

    private const RELEASE = <<<'LUA'
        -- KEYS: leases, delayed, tokens   ARGV: id, availableAt, token
        if redis.call('HGET', KEYS[3], ARGV[1]) ~= ARGV[3] then return 0 end
        if redis.call('ZREM', KEYS[1], ARGV[1]) == 0 then return 0 end
        redis.call('HDEL', KEYS[3], ARGV[1])
        redis.call('ZADD', KEYS[2], ARGV[2], ARGV[1])
        return 1
        LUA;

    private const BURY = <<<'LUA'
        -- KEYS: leases, jobs, attempts, dead, failed, tokens   ARGV: id, failedBody, token
        if redis.call('HGET', KEYS[6], ARGV[1]) ~= ARGV[3] then return 0 end
        if redis.call('ZREM', KEYS[1], ARGV[1]) == 0 then return 0 end
        redis.call('HDEL', KEYS[2], ARGV[1])
        redis.call('HDEL', KEYS[3], ARGV[1])
        redis.call('HDEL', KEYS[6], ARGV[1])
        redis.call('HSET', KEYS[5], ARGV[1], ARGV[2])
        redis.call('LPUSH', KEYS[4], ARGV[1])
        return 1
        LUA;

    /** Move up to ARGV[2] members of a ZSET whose score is <= now onto the ready list. */
    private const MOVE_DUE = <<<'LUA'
        -- KEYS: zset, ready   ARGV: now, limit
        local ids = redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', ARGV[1], 'LIMIT', 0, ARGV[2])
        for _, id in ipairs(ids) do
            redis.call('ZREM', KEYS[1], id)
            redis.call('RPUSH', KEYS[2], id)
        end
        return #ids
        LUA;

    private readonly Clock $clock;

    public function __construct(
        private readonly Redis $redis,
        private readonly string $name = 'default',
        ?Clock $clock = null,
    ) {
        $this->clock = $clock ?? new SystemClock();
    }

    /**
     * @param array<string, mixed> $payload
     * @param string|null $uniqueKey jobs with the same key are dropped while the key lives
     * @return string|null job id, or null if deduplicated
     */
    public function push(string $type, array $payload = [], float $delaySeconds = 0.0, ?string $uniqueKey = null, int $uniqueTtlSeconds = 3600): ?string
    {
        $now = $this->clock->now();
        $id = bin2hex(random_bytes(16));
        $body = json_encode(['type' => $type, 'payload' => $payload, 'created_at' => $now], JSON_THROW_ON_ERROR);

        $pushed = $this->eval(self::PUSH, [
            $this->key('jobs'),
            $this->key('ready'),
            $this->key('delayed'),
            $uniqueKey === null ? '' : $this->key('unique:' . $uniqueKey),
        ], [$id, $body, (string) ($now + $delaySeconds), (string) $now, (string) $uniqueTtlSeconds]);

        return $pushed === 1 ? $id : null;
    }

    /** Take the next ready job and lease it for $leaseSeconds. */
    public function reserve(float $leaseSeconds): ?Job
    {
        $result = $this->eval(self::RESERVE, [
            $this->key('ready'),
            $this->key('leases'),
            $this->key('jobs'),
            $this->key('attempts'),
            $this->key('tokens'),
        ], [(string) ($this->clock->now() + $leaseSeconds), $token = bin2hex(random_bytes(8))]);

        if ($result === false || $result === null) {
            return null;
        }

        [$id, $body, $attempts] = $result;
        try {
            $data = json_decode((string) $body, true, 512, JSON_THROW_ON_ERROR);
        } catch (JsonException) {
            $data = ['type' => '__corrupt__', 'payload' => ['raw' => $body], 'created_at' => 0];
        }

        return new Job((string) $id, (string) $data['type'], (array) $data['payload'], (int) $attempts, (float) $data['created_at'], $token);
    }

    /**
     * Only the holder of the current lease can ack, release or bury. A worker whose lease
     * expired (it was slow, or paused) gets false back instead of silently finishing a
     * job that another worker is now running.
     *
     * @return bool false if the lease had already expired and the job was handed to someone else
     */
    public function ack(Job $job): bool
    {
        return $this->eval(self::ACK, [$this->key('leases'), $this->key('jobs'), $this->key('attempts'), $this->key('tokens')], [$job->id, $job->leaseToken]) === 1;
    }

    public function release(Job $job, float $delaySeconds): bool
    {
        return $this->eval(self::RELEASE, [$this->key('leases'), $this->key('delayed'), $this->key('tokens')], [
            $job->id,
            (string) ($this->clock->now() + $delaySeconds),
            $job->leaseToken,
        ]) === 1;
    }

    public function bury(Job $job, string $error): bool
    {
        $body = json_encode([
            'type' => $job->type,
            'payload' => $job->payload,
            'attempts' => $job->attempts,
            'error' => $error,
            'failed_at' => $this->clock->now(),
        ], JSON_THROW_ON_ERROR | JSON_INVALID_UTF8_SUBSTITUTE);

        return $this->eval(self::BURY, [
            $this->key('leases'),
            $this->key('jobs'),
            $this->key('attempts'),
            $this->key('dead'),
            $this->key('failed'),
            $this->key('tokens'),
        ], [$job->id, $body, $job->leaseToken]) === 1;
    }

    /** Move delayed jobs whose time has come onto the ready list. */
    public function promoteDue(int $limit = 100): int
    {
        return (int) $this->eval(self::MOVE_DUE, [$this->key('delayed'), $this->key('ready')], [(string) $this->clock->now(), (string) $limit]);
    }

    /** Put jobs whose worker died (lease expired without ack) back on the ready list. */
    public function reclaimExpired(int $limit = 100): int
    {
        return (int) $this->eval(self::MOVE_DUE, [$this->key('leases'), $this->key('ready')], [(string) $this->clock->now(), (string) $limit]);
    }

    /** @return array{ready: int, delayed: int, leased: int, dead: int} */
    public function stats(): array
    {
        return [
            'ready' => (int) $this->redis->lLen($this->key('ready')),
            'delayed' => (int) $this->redis->zCard($this->key('delayed')),
            'leased' => (int) $this->redis->zCard($this->key('leases')),
            'dead' => (int) $this->redis->lLen($this->key('dead')),
        ];
    }

    /** @return list<array<string, mixed>> most recent first */
    public function deadJobs(int $limit = 20): array
    {
        $ids = $this->redis->lRange($this->key('dead'), 0, $limit - 1) ?: [];
        if ($ids === []) {
            return [];
        }
        $bodies = $this->redis->hMGet($this->key('failed'), $ids) ?: [];

        $jobs = [];
        foreach ($ids as $id) {
            if (isset($bodies[$id]) && is_string($bodies[$id])) {
                $jobs[] = ['id' => $id] + json_decode($bodies[$id], true, 512, JSON_THROW_ON_ERROR);
            }
        }

        return $jobs;
    }

    private function key(string $suffix): string
    {
        return '{' . $this->name . '}:' . $suffix;
    }

    /**
     * @param list<string> $keys
     * @param list<string> $args
     */
    private function eval(string $script, array $keys, array $args): mixed
    {
        $result = $this->redis->eval($script, [...$keys, ...$args], count($keys));
        $error = $this->redis->getLastError();
        if ($error !== null) {
            $this->redis->clearLastError();
            throw new RuntimeException("Redis script failed: {$error}");
        }

        return $result;
    }
}
