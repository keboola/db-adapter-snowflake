<?php

declare(strict_types=1);

namespace Keboola\SnowflakeDbAdapter;

/**
 * Decides whether a failed odbc_connect() is worth retrying.
 */
class ConnectErrorClassifier
{
    // ODBC 3.x reports a failed REST request at login as SQL state S1000.
    private const ODBC3_TRANSIENT = 'S1000';

    // ODBC 4.x reports a transport failure at login (DNS, connection reset, no response) as
    // "Failed to login: HTTP request failed after retries: login request, SQL state 28000".
    // The same SQL state 28000 also covers genuine login errors returned by the server
    // ("Login error: Incorrect username or password was specified ... code: 390100",
    // "Login error: JWT token is invalid ... code: 390144"), which must not be retried.
    private const ODBC4_SQL_STATE = 'SQL state 28000';
    private const ODBC4_TRANSPORT_FAILURE = 'HTTP request failed';

    // ODBC 4.x reports a login that did not finish within Login_timeout (host refuses or does not
    // answer) as "Failed to login: login timed out after 8s, SQL state S1T00". ODBC 3.x reported
    // the same situation as S1000 and retried it.
    private const ODBC4_LOGIN_TIMEOUT = 'SQL state S1T00';

    public static function isTransient(string $message): bool
    {
        if (stripos($message, self::ODBC3_TRANSIENT) !== false) {
            return true;
        }

        if (str_contains($message, self::ODBC4_LOGIN_TIMEOUT)) {
            return true;
        }

        return str_contains($message, self::ODBC4_SQL_STATE)
            && str_contains($message, self::ODBC4_TRANSPORT_FAILURE);
    }
}
