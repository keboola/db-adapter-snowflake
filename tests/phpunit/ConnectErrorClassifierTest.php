<?php

declare(strict_types=1);

namespace Keboola\SnowflakeDbAdapter\Tests;

use Keboola\SnowflakeDbAdapter\ConnectErrorClassifier;
use PHPUnit\Framework\TestCase;

class ConnectErrorClassifierTest extends TestCase
{
    // Messages below are the real odbc_connect() warnings of driver 4.4.0 and 3.x.
    private const ODBC4_PREFIX = 'odbc_connect(): SQL error: [Snowflake][Snowflake ODBC Driver][Snowflake]';

    /**
     * @dataProvider provideMessages
     */
    public function testIsTransient(string $message, bool $expected): void
    {
        self::assertSame($expected, ConnectErrorClassifier::isTransient($message));
    }

    /**
     * @return array<string, array{string, bool}>
     */
    public function provideMessages(): array
    {
        return [
            'ODBC 4 transport failure at login' => [
                self::ODBC4_PREFIX . 'Failed to login: HTTP request failed after retries: login request,'
                . ' SQL state 28000 in SQLConnect',
                true,
            ],
            'ODBC 4 login timeout (host refuses or does not answer)' => [
                self::ODBC4_PREFIX . 'Failed to login: login timed out after 8s, SQL state S1T00 in SQLConnect',
                true,
            ],
            'ODBC 3 failed REST request' => [
                'odbc_connect(): SQL error: Failed to connect to the server. HTTP response code: 503,'
                . ' SQL state S1000 in SQLConnect',
                true,
            ],
            'ODBC 4 wrong user or password' => [
                self::ODBC4_PREFIX . 'Failed to login: Login error: Incorrect username or password was specified.'
                . ' [f6387392-d568-45bf-a919-2649ac036ee0], code: 390100, SQL state 28000 in SQLConnect',
                false,
            ],
            'ODBC 4 wrong private key' => [
                self::ODBC4_PREFIX . 'Failed to login: Login error: JWT token is invalid.'
                . '  [e8197353-32ae-4200-ba82-0fc2e84c3284], code: 390144, SQL state 28000 in SQLConnect',
                false,
            ],
            'ODBC 4 MFA required' => [
                self::ODBC4_PREFIX . 'Failed to login: Login error: Multi-factor authentication is required for'
                . ' this account. Log in to Snowsight to enroll., code: 390197, SQL state 28000 in SQLConnect',
                false,
            ],
            'ODBC 4 unknown account' => [
                self::ODBC4_PREFIX . 'Failed to login: Invalid Snowflake response, SQL state 28000 in SQLConnect',
                false,
            ],
        ];
    }
}
