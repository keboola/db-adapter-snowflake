<?php

declare(strict_types=1);

// Connection calls sleep() unqualified, so this function shadows the global one in its namespace.
// It still sleeps; it only records the call. Loaded from bootstrap.php, before any test runs.
namespace Keboola\SnowflakeDbAdapter;

use Keboola\SnowflakeDbAdapter\Tests\SleepRecorder;

function sleep(int $seconds): int
{
    SleepRecorder::$calls[] = $seconds;
    // phpcs:ignore SlevomatCodingStandard.Namespaces.FullyQualifiedGlobalFunctions,SlevomatCodingStandard.Namespaces.ReferenceUsedNamesOnly -- unqualified would call this function again
    return \sleep($seconds);
}
