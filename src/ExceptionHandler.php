<?php

declare(strict_types=1);

namespace Keboola\SnowflakeDbAdapter;

use Keboola\SnowflakeDbAdapter\Exception\CannotAccessObjectException;
use Keboola\SnowflakeDbAdapter\Exception\ExceptionInterface;
use Keboola\SnowflakeDbAdapter\Exception\RuntimeException;
use Keboola\SnowflakeDbAdapter\Exception\SnowflakeDbAdapterException;
use Keboola\SnowflakeDbAdapter\Exception\StringTooLongException;
use Keboola\SnowflakeDbAdapter\Exception\WarehouseTimeoutReached;
use Throwable;

class ExceptionHandler
{
    // ODBC 4.x prefixes every diagnostic with the vendor and component.
    private const DRIVER_PREFIX_PATTERN = '/\[Snowflake\]\[Snowflake ODBC Driver\](?:\[Snowflake\])?\s?/';

    public function handleException(Throwable $e, ?string $sql = null): void
    {
        $message = (string) preg_replace(self::DRIVER_PREFIX_PATTERN, '', $e->getMessage());

        $pattern = "/String \'([^\']*)\' is too long .* SQL state 22000/";
        $matches = null;
        if (preg_match($pattern, $message, $matches)) {
            array_shift($matches); // remove the whole string from matches
            throw new StringTooLongException(vsprintf(
                "String '%s' cannot be inserted because it's bigger than column size",
                $matches,
            ));
        }

        $pattern = '/Statement reached its statement or warehouse timeout of ([0-9]+) second.* SQL state 57014/';
        $matches = null;
        if (preg_match($pattern, $message, $matches)) {
            array_shift($matches); // remove the whole string from matches
            throw new WarehouseTimeoutReached(vsprintf(
                'Query reached its timeout %d second(s)',
                $matches,
            ));
        }

        if ($sql && strpos($message, 'Object does not exist')) {
            throw new CannotAccessObjectException(
                sprintf('Cannot access object or it does not exist. Executing query "%s"', $sql),
            );
        }

        if ($sql) {
            throw new RuntimeException(
                sprintf('Error "%s" while executing query "%s"', $message, $sql),
                $e->getCode(),
                $e,
            );
        }
        if ($e instanceof ExceptionInterface) {
            throw $e;
        }
        throw new SnowflakeDbAdapterException($message, $e->getCode(), $e);
    }
}
