<?php

declare(strict_types=1);

namespace ReliableQueue;

final readonly class Job
{
    /** @param array<string, mixed> $payload */
    public function __construct(
        public string $id,
        public string $type,
        public array $payload,
        /** How many times this job has been reserved, including the current one. */
        public int $attempts,
        public float $createdAt,
        /** Identifies this particular reservation; a reclaimed job gets a new one. */
        public string $leaseToken = '',
    ) {
    }
}
