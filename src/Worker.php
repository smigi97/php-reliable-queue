<?php

declare(strict_types=1);

namespace ReliableQueue;

use Closure;
use Throwable;

/**
 * Runs jobs from a RedisQueue. Delivery is at-least-once, so handlers must be idempotent.
 */
final class Worker
{
    /** @var array<string, Closure(Job): void> */
    private array $handlers = [];

    private bool $stopping = false;

    /** @var Closure(string, array<string, mixed>): void */
    private Closure $log;

    /** @var Closure(float): void */
    private Closure $sleep;

    /**
     * @param (Closure(string $event, array<string, mixed> $context): void)|null $log
     * @param (Closure(float $seconds): void)|null $sleep
     */
    public function __construct(
        private readonly RedisQueue $queue,
        private readonly int $maxAttempts = 5,
        private readonly float $leaseSeconds = 60.0,
        private readonly Backoff $backoff = new Backoff(),
        private readonly float $idleSleepSeconds = 1.0,
        ?Closure $log = null,
        ?Closure $sleep = null,
    ) {
        $this->log = $log ?? static function (): void {};
        $this->sleep = $sleep ?? static fn (float $s) => usleep((int) ($s * 1_000_000));
    }

    /** @param Closure(Job): void $handler */
    public function on(string $type, Closure $handler): self
    {
        $this->handlers[$type] = $handler;

        return $this;
    }

    /** Finish the current job, then return from run(). Safe to call from a signal handler. */
    public function stop(): void
    {
        $this->stopping = true;
    }

    public function listenForSignals(): void
    {
        if (!function_exists('pcntl_async_signals')) {
            return;
        }
        pcntl_async_signals(true);
        foreach ([SIGTERM, SIGINT] as $signal) {
            pcntl_signal($signal, function () use ($signal): void {
                ($this->log)('worker.stopping', ['signal' => $signal]);
                $this->stop();
            });
        }
    }

    /**
     * @param int|null $maxJobs stop after this many jobs (lets a supervisor recycle the process)
     * @param bool $stopWhenEmpty return as soon as no job is ready (tests, cron-style runs)
     * @return int number of jobs processed
     */
    public function run(?int $maxJobs = null, bool $stopWhenEmpty = false): int
    {
        $processed = 0;
        $this->stopping = false;

        while (!$this->stopping && ($maxJobs === null || $processed < $maxJobs)) {
            $this->queue->promoteDue();
            $this->queue->reclaimExpired();

            $job = $this->queue->reserve($this->leaseSeconds);
            if ($job === null) {
                if ($stopWhenEmpty) {
                    break;
                }
                ($this->sleep)($this->idleSleepSeconds);
                continue;
            }

            $this->process($job);
            $processed++;
        }

        return $processed;
    }

    public function process(Job $job): void
    {
        $context = ['id' => $job->id, 'type' => $job->type, 'attempt' => $job->attempts];

        // A job that keeps killing its worker never reaches the catch below; its lease just
        // expires. Counting reservations rather than caught exceptions stops that loop too.
        if ($job->attempts > $this->maxAttempts) {
            $this->queue->bury($job, "Gave up after {$this->maxAttempts} attempts (lease expired without ack)");
            ($this->log)('job.dead', $context + ['reason' => 'lease_expired_too_often']);

            return;
        }

        $handler = $this->handlers[$job->type] ?? null;
        if ($handler === null) {
            $this->queue->bury($job, "No handler registered for job type '{$job->type}'");
            ($this->log)('job.dead', $context + ['reason' => 'no_handler']);

            return;
        }

        try {
            $handler($job);
        } catch (PermanentFailure $e) {
            $this->queue->bury($job, $e->getMessage());
            ($this->log)('job.dead', $context + ['reason' => 'permanent_failure', 'error' => $e->getMessage()]);

            return;
        } catch (Throwable $e) {
            $error = $e::class . ': ' . $e->getMessage();
            if ($job->attempts >= $this->maxAttempts) {
                $this->queue->bury($job, $error);
                ($this->log)('job.dead', $context + ['reason' => 'max_attempts', 'error' => $error]);
            } else {
                $delay = $this->backoff->delayFor($job->attempts);
                $released = $this->queue->release($job, $delay);
                ($this->log)($released ? 'job.retry' : 'job.lease_lost', $context + ['error' => $error, 'delay' => round($delay, 3)]);
            }

            return;
        }

        $acked = $this->queue->ack($job);
        ($this->log)($acked ? 'job.done' : 'job.lease_lost', $context);
    }
}
