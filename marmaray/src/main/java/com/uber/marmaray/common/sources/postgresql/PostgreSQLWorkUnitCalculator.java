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
package com.uber.marmaray.common.sources.postgresql;

import com.google.common.base.Optional;
import com.uber.marmaray.common.configuration.PostgreSQLSourceConfiguration;
import com.uber.marmaray.common.exceptions.JobRuntimeException;
import com.uber.marmaray.common.metadata.IMetadataManager;
import com.uber.marmaray.common.metadata.StringValue;
import com.uber.marmaray.common.metrics.DataFeedMetrics;
import com.uber.marmaray.common.metrics.IChargebackCalculator;
import com.uber.marmaray.common.metrics.JobMetrics;
import com.uber.marmaray.common.sources.IWorkUnitCalculator;
import lombok.Getter;
import lombok.NonNull;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Collections;
import java.util.Properties;

/**
 * {@link PostgreSQLWorkUnitCalculator} computes work units for the PostgreSQL source.
 *
 * On each run it:
 * 1. Loads the last processed offset from the {@link IMetadataManager} checkpoint.
 * 2. Queries {@code SELECT MAX(incrementalColumn) FROM table} to discover how far ahead the source is.
 * 3. Caps the read at {@code lastOffset + batchSize} to bound the amount of data per run.
 * 4. Returns a single {@link PostgreSQLWorkUnitCalculatorResult} covering [lastOffset, endOffset).
 *
 * The next run state (endOffset) is persisted only after the job succeeds, via
 * {@link #saveNextRunState(IMetadataManager, PostgreSQLRunState)}.
 */
@Slf4j
@RequiredArgsConstructor
public class PostgreSQLWorkUnitCalculator implements
        IWorkUnitCalculator<PostgreSQLWorkUnit, PostgreSQLRunState,
                PostgreSQLWorkUnitCalculatorResult, StringValue> {

    static final String CHECKPOINT_KEY = "postgresql_last_offset";

    @Getter
    private final PostgreSQLSourceConfiguration conf;

    private Optional<PostgreSQLRunState> previousRunState = Optional.absent();

    @Override
    public void setDataFeedMetrics(@NonNull final DataFeedMetrics dataFeedMetrics) {
        // ignored
    }

    @Override
    public void setJobMetrics(@NonNull final JobMetrics jobMetrics) {
        // ignored
    }

    @Override
    public void setChargebackCalculator(@NonNull final IChargebackCalculator calculator) {
        // ignored
    }

    @Override
    public void initPreviousRunState(@NonNull final IMetadataManager<StringValue> metadataManager) {
        final Optional<StringValue> checkpoint = metadataManager.get(CHECKPOINT_KEY);
        final long lastOffset = checkpoint.isPresent() ? Long.parseLong(checkpoint.get().getValue()) : 0L;
        log.info("Loaded PostgreSQL checkpoint for table {}: lastOffset={}", this.conf.getTable(), lastOffset);
        this.previousRunState = Optional.of(new PostgreSQLRunState(lastOffset));
    }

    @Override
    public void saveNextRunState(@NonNull final IMetadataManager<StringValue> metadataManager,
                                 @NonNull final PostgreSQLRunState nextRunState) {
        log.info("Saving PostgreSQL checkpoint for table {}: lastOffset={}",
                this.conf.getTable(), nextRunState.getLastProcessedOffset());
        metadataManager.set(CHECKPOINT_KEY, new StringValue(Long.toString(nextRunState.getLastProcessedOffset())));
    }

    @Override
    public PostgreSQLWorkUnitCalculatorResult computeWorkUnits() {
        if (!this.previousRunState.isPresent()) {
            throw new JobRuntimeException("Previous run state is not set. Call initPreviousRunState first.");
        }

        final long startOffset = this.previousRunState.get().getLastProcessedOffset();
        final long maxOffset = queryMaxOffset();
        log.info("PostgreSQL table={} startOffset={} maxOffset={}", this.conf.getTable(), startOffset, maxOffset);

        if (maxOffset <= startOffset) {
            log.info("No new rows available for table {}", this.conf.getTable());
            return new PostgreSQLWorkUnitCalculatorResult(
                    Collections.emptyList(), new PostgreSQLRunState(startOffset));
        }

        final long endOffset = Math.min(startOffset + this.conf.getBatchSize(), maxOffset + 1);
        final PostgreSQLWorkUnit workUnit = new PostgreSQLWorkUnit(startOffset, endOffset);
        log.info("Computed work unit for table {}: {}", this.conf.getTable(), workUnit);
        return new PostgreSQLWorkUnitCalculatorResult(
                Collections.singletonList(workUnit), new PostgreSQLRunState(endOffset));
    }

    private long queryMaxOffset() {
        final String query = String.format("SELECT MAX(%s) FROM %s",
                this.conf.getIncrementalColumn(), this.conf.getTable());
        final Properties jdbcProps = new Properties();
        jdbcProps.setProperty("user", this.conf.getUsername());
        jdbcProps.setProperty("password", this.conf.getPassword());

        try (Connection conn = DriverManager.getConnection(this.conf.getJdbcUrl(), jdbcProps);
             Statement stmt = conn.createStatement();
             ResultSet rs = stmt.executeQuery(query)) {
            if (rs.next() && rs.getObject(1) != null) {
                return rs.getLong(1);
            }
            return 0L;
        } catch (SQLException e) {
            throw new JobRuntimeException(
                    String.format("Failed to query max offset for table %s", this.conf.getTable()), e);
        }
    }
}
