<?php

declare(strict_types=1);

namespace Keboola\SnowflakeDbAdapter;

use Keboola\SnowflakeDbAdapter\Builder\DSNBuilder;
use Keboola\SnowflakeDbAdapter\Exception\RuntimeException;
use Keboola\SnowflakeDbAdapter\Exception\SnowflakeDbAdapterException;
use Throwable;

class Connection
{
    /**
     * @var resource odbc handle
     */
    private $connection;

    private QueryBuilder $queryBuilder;

    /**
     * The connection constructor accepts the following options:
     * - host (string, required) - hostname
     * - port (int, optional) - port - default 443
     * - user (string, required) - username
     * - password (string, required) - password
     * - warehouse (string) - default warehouse to use
     * - database (string) - default database to use
     * - tracing (int) - the level of detail to be logged in the driver trace files
     * - loginTimeout (int) - Specifies how long to wait for a response when
     * connecting to the Snowflake service before returning a login failure
     * error.
     * - networkTimeout (int) - Specifies how long to wait for a response when
     * interacting with the Snowflake service before returning an error. Zero
     * (0) indicates no network timeout is set.
     * - queryTimeout (int) - Specifies how long to wait for a query to complete
     * before returning an error. Zero (0) indicates to wait indefinitely.
     * - clientSessionKeepAlive (bool) - Parameter that indicates whether to force a user
     * to log in again after a period of inactivity in the session
     *
     */
    public function __construct(array $options)
    {
        $this->queryBuilder = new QueryBuilder();
        $dsn = DSNBuilder::build($options);

        $maxBackoffAttempts = isset($options['maxBackoffAttempts']) ? (int) $options['maxBackoffAttempts'] : 5;

        $attemptNumber = 0;
        do {
            if ($attemptNumber > 0) {
                sleep(pow(2, $attemptNumber));
            }
            try {
                $this->connection = odbc_connect($dsn, $options['user'], $options['password']);

                if (isset($options['runId'])) {
                    $queryTag = [
                        'runId' => $options['runId'],
                    ];
                    $this->query("ALTER SESSION SET QUERY_TAG='" . json_encode($queryTag) . "';");
                }
            } catch (Throwable $e) {
                // try again if it is a failed rest request
                if (ConnectErrorClassifier::isTransient($e->getMessage())) {
                    $attemptNumber++;
                    if ($attemptNumber > $maxBackoffAttempts) {
                        throw new SnowflakeDbAdapterException(
                            'Initializing Snowflake connection failed: ' . $e->getMessage(),
                            0,
                            $e,
                        );
                    }
                } else {
                    throw new SnowflakeDbAdapterException(
                        'Initializing Snowflake connection failed: ' . $e->getMessage(),
                        0,
                        $e,
                    );
                }
            }
        } while ($this->connection === null);
    }

    public function __destruct()
    {
        $this->disconnect();
    }

    /**
     * @deprecated use QueryBuilder::quoteIdentifier instead
     */
    // phpcs:ignore SlevomatCodingStandard.TypeHints.TypeHintDeclaration.UselessDocComment
    public function quoteIdentifier(string $value): string
    {
        return QueryBuilder::quoteIdentifier($value);
    }

    /**
     * Returns information about table:
     *  - name
     *  - bytes
     *  - rows
     */
    public function describeTable(string $schemaName, string $tableName): array
    {
        $tables = $this->fetchAll($this->queryBuilder->showTableInSchema($schemaName, $tableName));

        foreach ($tables as $table) {
            if ($table['name'] === $tableName) {
                return $table;
            }
        }

        throw new SnowflakeDbAdapterException("Table $tableName not found in schema $schemaName");
    }

    public function describeTableColumns(string $schemaName, string $tableName): array
    {
        return $this->fetchAll($this->queryBuilder->showColumns($schemaName, $tableName));
    }

    public function getTableColumns(string $schemaName, string $tableName): array
    {
        return array_map(function ($column) {
            return $column['column_name'];
        }, $this->describeTableColumns($schemaName, $tableName));
    }

    public function getTablePrimaryKey(string $schemaName, string $tableName): array
    {
        $cols = $this->fetchAll($this->queryBuilder->describeTable($schemaName, $tableName));
        $pkCols = [];
        foreach ($cols as $col) {
            if ($col['primary key'] !== 'Y') {
                continue;
            }
            $pkCols[] = $col['name'];
        }

        return $pkCols;
    }

    public function query(string $sql, array $bind = []): void
    {
        try {
            $stmt = $this->executeStatement($sql, $bind);
            odbc_free_result($stmt);
        } catch (Throwable $e) {
            (new ExceptionHandler())->handleException($e, $sql);
        }
    }

    public function fetchAll(string $sql, array $bind = []): array
    {
        $rows = [];
        try {
            $stmt = $this->executeStatement($sql, $bind);
            while ($row = odbc_fetch_array($stmt)) {
                $rows[] = $row;
            }
            odbc_free_result($stmt);
        } catch (Throwable $e) {
            (new ExceptionHandler())->handleException($e, $sql);
        }
        return $rows;
    }

    public function fetch(string $sql, array $bind, callable $callback): void
    {
        try {
            $stmt = $this->executeStatement($sql, $bind);
            while ($row = odbc_fetch_array($stmt)) {
                $callback($row);
            }
            odbc_free_result($stmt);
        } catch (Throwable $e) {
            (new ExceptionHandler())->handleException($e, $sql);
        }
    }

    /**
     * @return resource
     */
    private function executeStatement(string $sql, array $bind = [])
    {
        if ($bind === []) {
            // Without bound parameters the statement goes through SQLExecDirect. The ODBC 4 driver
            // describes the result set at SQLPrepare time differently from the one it returns after
            // SQLExecute (DESC TABLE: 16 columns vs 13), and PHP's odbc extension keeps the
            // prepare-time description, so fields are read at shifted positions.
            // https://github.com/snowflakedb/drivers/issues/1409
            $stmt = odbc_exec($this->connection, $sql);
            if ($stmt === false) {
                throw new RuntimeException(
                    odbc_errormsg($this->connection) ?: 'ODBC execute failed',
                );
            }
            return $stmt;
        }

        $stmt = odbc_prepare($this->connection, $sql);
        if ($stmt === false) {
            throw new RuntimeException(
                odbc_errormsg($this->connection) ?: 'ODBC prepare failed',
            );
        }
        $result = odbc_execute($stmt, $this->repairBinding($bind));
        if ($result === false) {
            $errorMessage = odbc_errormsg($this->connection);
            $errorCode = odbc_error($this->connection);
            odbc_free_result($stmt);
            throw new RuntimeException(
                $errorMessage ?: sprintf('ODBC execute failed with code %s', $errorCode ?: 'unknown'),
            );
        }
        return $stmt;
    }

    /**
     * Avoid odbc file open http://php.net/manual/en/function.odbc-execute.php
     */
    private function repairBinding(array $bind): array
    {
        return array_map(function ($value) {
            if (preg_match("/^'.*'$/", $value)) {
                return " {$value} ";
            } else {
                return $value;
            }
        }, $bind);
    }

    public function disconnect(): void
    {
        if (is_resource($this->connection)) {
            odbc_close($this->connection);
        }
    }
}
