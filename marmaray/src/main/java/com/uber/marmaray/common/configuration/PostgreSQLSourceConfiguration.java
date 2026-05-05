/*
 * Copyright (c) 2018 Uber Technologies, Inc.
 * Permission is hereby granted, free of charge, to any person obtaining a copy of this software and associated
 * documentation files (the "Software"), to deal in the Software without restriction, including without limitation the
 * rights to use, copy, modify, merge, publish, distribute, sublicense, and/or sell copies of the Software, and to
 * permit persons to whom the Software is furnished to do so, subject to the following conditions:
 *
 * The above copyright notice and this permission notice shall be included in all copies or substantial portions
 * of the Software.
 *
 * THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR IMPLIED, INCLUDING BUT NOT LIMITED TO
 * THE WARRANTIES OF MERCHANTABILITY, FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
 * AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER LIABILITY, WHETHER IN AN ACTION OF CONTRACT,
 * TORT OR OTHERWISE, ARISING FROM, OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS
 * IN THE SOFTWARE.
 */
package com.uber.marmaray.common.configuration;

import com.google.common.base.Optional;
import com.uber.marmaray.common.exceptions.MissingPropertyException;
import lombok.Getter;
import lombok.NonNull;

/**
 * {@link PostgreSQLSourceConfiguration} defines configurations for the PostgreSQL source.
 *
 * All properties start with {@link #POSTGRESQL_PROPERTY_PREFIX}.
 * Incremental reads are driven by a monotonically increasing column (e.g. an auto-increment id or
 * a timestamp). The last processed value of that column is checkpointed after each successful run.
 */
public class PostgreSQLSourceConfiguration {

    public static final String POSTGRESQL_PROPERTY_PREFIX = Configuration.MARMARAY_PREFIX + "postgresql.source.";
    public static final String POSTGRESQL_HOST = POSTGRESQL_PROPERTY_PREFIX + "host";
    public static final String POSTGRESQL_PORT = POSTGRESQL_PROPERTY_PREFIX + "port";
    public static final int DEFAULT_POSTGRESQL_PORT = 5432;
    public static final String POSTGRESQL_DATABASE = POSTGRESQL_PROPERTY_PREFIX + "database";
    public static final String POSTGRESQL_TABLE = POSTGRESQL_PROPERTY_PREFIX + "table";
    public static final String POSTGRESQL_USERNAME = POSTGRESQL_PROPERTY_PREFIX + "username";
    public static final String POSTGRESQL_PASSWORD = POSTGRESQL_PROPERTY_PREFIX + "password";
    /** Column used to track incremental progress (e.g. "id" or "updated_at"). Must be monotonically increasing. */
    public static final String POSTGRESQL_INCREMENTAL_COLUMN = POSTGRESQL_PROPERTY_PREFIX + "incremental_column";
    /** Maximum number of rows to ingest per job run. */
    public static final String POSTGRESQL_BATCH_SIZE = POSTGRESQL_PROPERTY_PREFIX + "batch_size";
    public static final long DEFAULT_BATCH_SIZE = 100_000L;
    /** Number of Spark partitions used when reading from PostgreSQL via JDBC. */
    public static final String POSTGRESQL_READ_PARALLELISM = POSTGRESQL_PROPERTY_PREFIX + "read_parallelism";
    public static final int DEFAULT_READ_PARALLELISM = 4;
    /** Optional full JDBC URL override. When set, host/port/database are ignored for URL construction. */
    public static final String POSTGRESQL_JDBC_URL_OVERRIDE = POSTGRESQL_PROPERTY_PREFIX + "jdbc_url_override";

    @Getter
    private final Configuration conf;
    @Getter
    private final String host;
    @Getter
    private final int port;
    @Getter
    private final String database;
    @Getter
    private final String table;
    @Getter
    private final String username;
    @Getter
    private final String password;
    @Getter
    private final String incrementalColumn;

    public PostgreSQLSourceConfiguration(@NonNull final Configuration conf) {
        this.conf = conf;
        this.host = requireProperty(conf, POSTGRESQL_HOST);
        this.port = conf.getIntProperty(POSTGRESQL_PORT, DEFAULT_POSTGRESQL_PORT);
        this.database = requireProperty(conf, POSTGRESQL_DATABASE);
        this.table = requireProperty(conf, POSTGRESQL_TABLE);
        this.username = requireProperty(conf, POSTGRESQL_USERNAME);
        this.password = requireProperty(conf, POSTGRESQL_PASSWORD);
        this.incrementalColumn = requireProperty(conf, POSTGRESQL_INCREMENTAL_COLUMN);
    }

    public long getBatchSize() {
        return this.conf.getLongProperty(POSTGRESQL_BATCH_SIZE, DEFAULT_BATCH_SIZE);
    }

    public int getReadParallelism() {
        return Math.max(1, this.conf.getIntProperty(POSTGRESQL_READ_PARALLELISM, DEFAULT_READ_PARALLELISM));
    }

    public String getJdbcUrl() {
        final Optional<String> override = this.conf.getProperty(POSTGRESQL_JDBC_URL_OVERRIDE);
        return override.isPresent()
                ? override.get()
                : String.format("jdbc:postgresql://%s:%d/%s", this.host, this.port, this.database);
    }

    private static String requireProperty(@NonNull final Configuration conf, @NonNull final String key) {
        final Optional<String> value = conf.getProperty(key);
        if (!value.isPresent()) {
            throw new MissingPropertyException(String.format("property %s must be specified.", key));
        }
        return value.get();
    }
}
