<?php

declare(strict_types=1);

namespace Keboola\SnowflakeDbAdapter\Tests;

/**
 * Records the backoff sleeps of Connection, so tests can count connect retries.
 * See sleep-recorder.php for the namespaced sleep() that feeds it.
 */
class SleepRecorder
{
    /** @var int[] */
    public static array $calls = [];
}
