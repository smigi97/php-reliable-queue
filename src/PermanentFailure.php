<?php

declare(strict_types=1);

namespace ReliableQueue;

use RuntimeException;

/**
 * Throw from a handler when retrying cannot help (invalid payload, record deleted).
 * The job goes straight to the dead-letter queue instead of burning its retries.
 */
final class PermanentFailure extends RuntimeException
{
}
