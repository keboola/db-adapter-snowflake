FROM php:8.1-cli

ARG COMPOSER_FLAGS="--prefer-dist --no-interaction"
ARG DEBIAN_FRONTEND=noninteractive
# Snowflake ODBC 4.x ships from a GitHub release (signed by the same key as 3.x).
ARG SNOWFLAKE_ODBC_VERSION=4.4.0
ARG SNOWFLAKE_ODBC_SHA256=0e72714c9e0c15f3c77c968a141b1bb6176340e737f239dcd04e184263310e7d
ARG SNOWFLAKE_GPG_KEY=6C983AB7AFE2E5951C6C47B13C98F63C9292CE02

ENV COMPOSER_ALLOW_SUPERUSER 1
ENV COMPOSER_PROCESS_TIMEOUT 3600
ENV LANGUAGE=en_US.UTF-8
ENV LANG=en_US.UTF-8
ENV LC_ALL=en_US.UTF-8

WORKDIR /code/

COPY docker/php-prod.ini /usr/local/etc/php/php.ini
COPY docker/composer-install.sh /tmp/composer-install.sh

RUN apt-get update && apt-get install -y --no-install-recommends \
        git \
        gnupg \
        locales \
        unzip \
        unixodbc \
        unixodbc-dev \
        odbcinst \
        libpq-dev \
        debsig-verify \
        dirmngr \
	&& rm -r /var/lib/apt/lists/* \
	&& sed -i 's/^# *\(en_US.UTF-8\)/\1/' /etc/locale.gen \
	&& locale-gen \
	&& chmod +x /tmp/composer-install.sh \
	&& /tmp/composer-install.sh

# Snowflake ODBC
# https://github.com/docker-library/php/issues/103#issuecomment-353674490
RUN set -ex; \
    docker-php-source extract; \
    { \
        echo '# https://github.com/docker-library/php/issues/103#issuecomment-353674490'; \
        echo 'AC_DEFUN([PHP_ALWAYS_SHARED],[])dnl'; \
        echo; \
        cat /usr/src/php/ext/odbc/config.m4; \
    } > temp.m4; \
    mv temp.m4 /usr/src/php/ext/odbc/config.m4; \
    docker-php-ext-configure odbc --with-unixODBC=shared,/usr; \
    docker-php-ext-install odbc; \
    docker-php-source delete

## install snowflake drivers
ADD docker/snowflake/generic.pol /etc/debsig/policies/$SNOWFLAKE_GPG_KEY/generic.pol
# Driver settings for 4.x: read from the file named by $SF_ODBC_INI
ADD docker/snowflake/sf.odbc.ini /etc/snowflake/sf.odbc.ini
ENV SF_ODBC_INI=/etc/snowflake/sf.odbc.ini

# snowflake - charset settings
RUN mkdir -p ~/.gnupg \
    && chmod 700 ~/.gnupg \
    && echo "disable-ipv6" >> ~/.gnupg/dirmngr.conf \
    && mkdir -p /etc/gnupg \
    && echo "allow-weak-digest-algos" >> /etc/gnupg/gpg.conf \
    && mkdir /usr/share/debsig/keyrings/$SNOWFLAKE_GPG_KEY \
    && gpg --keyserver hkps://keyserver.ubuntu.com --keyserver-options timeout=30 --recv-keys $SNOWFLAKE_GPG_KEY \
    && gpg --fingerprint --with-colons $SNOWFLAKE_GPG_KEY | grep -q "^fpr:::::::::$SNOWFLAKE_GPG_KEY:" \
    && gpg --export $SNOWFLAKE_GPG_KEY > /usr/share/debsig/keyrings/$SNOWFLAKE_GPG_KEY/debsig.gpg \
    && curl -fSL https://github.com/snowflakedb/drivers/releases/download/snowflake-odbc/$SNOWFLAKE_ODBC_VERSION/snowflake-odbc-$SNOWFLAKE_ODBC_VERSION.x86_64.deb --output /tmp/snowflake-odbc.deb \
    && echo "$SNOWFLAKE_ODBC_SHA256  /tmp/snowflake-odbc.deb" | sha256sum -c - \
    && debsig-verify /tmp/snowflake-odbc.deb \
    && gpg --batch --delete-key --yes $SNOWFLAKE_GPG_KEY \
    && dpkg -i /tmp/snowflake-odbc.deb \
    && rm /tmp/snowflake-odbc.deb \
    && { ! ldd /usr/lib64/snowflake/odbc/lib/libsfodbc.so | grep "not found"; }

# Register the driver after the package (its postinst registers it as "Snowflake ODBC").
# DSNs reference it as SnowflakeDSIIDriver. DriverODBCVer is the ODBC API level.
ADD ./docker/snowflake/odbcinst.ini /etc/odbcinst.ini

## Composer - deps always cached unless changed
# First copy only composer files
COPY composer.* /code/
# Download dependencies, but don't run scripts or init autoloaders as the app is missing
RUN composer install $COMPOSER_FLAGS --no-scripts --no-autoloader
# copy rest of the app
COPY . /code/
# run normal composer - all deps are cached already
RUN composer install $COMPOSER_FLAGS

CMD ["php", "/code/src/run.php"]
