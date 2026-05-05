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
import com.google.common.base.Preconditions;
import com.uber.marmaray.common.AvroPayload;
import com.uber.marmaray.common.configuration.PostgreSQLSourceConfiguration;
import com.uber.marmaray.common.converters.data.SparkSourceDataConverter;
import com.uber.marmaray.common.exceptions.JobRuntimeException;
import com.uber.marmaray.common.metrics.DataFeedMetricNames;
import com.uber.marmaray.common.metrics.DataFeedMetrics;
import com.uber.marmaray.common.metrics.ErrorCauseTagNames;
import com.uber.marmaray.common.metrics.JobMetrics;
import com.uber.marmaray.common.metrics.ModuleTagNames;
import com.uber.marmaray.common.sources.ISource;
import lombok.AllArgsConstructor;
import lombok.Getter;
import lombok.NonNull;
import lombok.extern.slf4j.Slf4j;
import org.apache.spark.api.java.JavaRDD;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SQLContext;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.List;
import java.util.Properties;

/**
 * {@link PostgreSQLSource} reads rows from a PostgreSQL table in a bounded, incremental fashion.
 *
 * Each run processes a single {@link PostgreSQLWorkUnit} (an [startOffset, endOffset) range of the
 * configured incremental column). Spark's built-in JDBC reader is used to distribute the read
 * across {@code read_parallelism} partitions via predicate pushdown.
 *
 * The resulting {@link Dataset<Row>} is converted to {@link JavaRDD<AvroPayload>} through a
 * {@link SparkSourceDataConverter} supplied at construction time.
 */
@Slf4j
@AllArgsConstructor
public class PostgreSQLSource implements ISource<PostgreSQLWorkUnitCalculatorResult, PostgreSQLRunState>,
        Serializable {

    @Getter
    private final PostgreSQLSourceConfiguration conf;
    private final SQLContext sqlContext;
    private final SparkSourceDataConverter converter;

    @Getter
    private Optional<DataFeedMetrics> dataFeedMetrics = Optional.absent();

    public PostgreSQLSource(@NonNull final PostgreSQLSourceConfiguration conf,
                            @NonNull final SQLContext sqlContext,
                            @NonNull final SparkSourceDataConverter converter) {
        this.conf = conf;
        this.sqlContext = sqlContext;
        this.converter = converter;
        this.dataFeedMetrics = Optional.absent();
    }

    @Override
    public void setDataFeedMetrics(@NonNull final DataFeedMetrics dataFeedMetrics) {
        this.converter.setDataFeedMetrics(dataFeedMetrics);
        this.dataFeedMetrics = Optional.of(dataFeedMetrics);
    }

    @Override
    public void setJobMetrics(@NonNull final JobMetrics jobMetrics) {
        // ignored
    }

    @Override
    public JavaRDD<AvroPayload> getData(@NonNull final PostgreSQLWorkUnitCalculatorResult workUnitCalcResult) {
        Preconditions.checkState(workUnitCalcResult.hasWorkUnits(),
                "No work to process for table: " + this.conf.getTable());

        // Single work unit per run — one contiguous range of the incremental column.
        final PostgreSQLWorkUnit workUnit = workUnitCalcResult.getWorkUnits().get(0);
        log.info("Reading from PostgreSQL table={} range=[{}, {})",
                this.conf.getTable(), workUnit.getStartOffset(), workUnit.getEndOffset());

        final Dataset<Row> data;
        try {
            data = readViaJdbc(workUnit);
        } catch (Exception e) {
            if (this.dataFeedMetrics.isPresent()) {
                this.dataFeedMetrics.get().createLongFailureMetric(DataFeedMetricNames.MARMARAY_JOB_ERROR, 1,
                        DataFeedMetricNames.getErrorModuleCauseTags(
                                ModuleTagNames.SOURCE, ErrorCauseTagNames.FILE_PATH));
            }
            log.error("Error reading from PostgreSQL table {}", this.conf.getTable(), e);
            throw new JobRuntimeException(e);
        }

        log.info("Read {} partitions from PostgreSQL table {}", data.rdd().getNumPartitions(), this.conf.getTable());
        return this.converter.map(data.javaRDD()).getData();
    }

    /**
     * Reads the work unit range from PostgreSQL using Spark JDBC with partition-level predicate pushdown.
     * Each Spark partition receives a non-overlapping WHERE clause so reads happen in parallel.
     */
    private Dataset<Row> readViaJdbc(@NonNull final PostgreSQLWorkUnit workUnit) {
        final Properties jdbcProps = new Properties();
        jdbcProps.setProperty("user", this.conf.getUsername());
        jdbcProps.setProperty("password", this.conf.getPassword());


        final String[] predicates = buildPredicates(workUnit, this.conf.getIncrementalColumn(), this.conf.getReadParallelism());
        log.info("Reading table {} with {} JDBC predicates", this.conf.getTable(), predicates.length);

        return this.sqlContext.read().jdbc(
                this.conf.getJdbcUrl(),
                this.conf.getTable(),
                predicates,
                jdbcProps);
    }

    /**
     * Splits the work unit range into {@code numPartitions} non-overlapping WHERE predicates
     * so Spark can read each slice in a separate task.
     *
     * Example for column "id", range [0, 100) with 4 partitions:
     *   "id >= 0 AND id < 25"
     *   "id >= 25 AND id < 50"
     *   "id >= 50 AND id < 75"
     *   "id >= 75 AND id < 100"
     */
    static String[] buildPredicates(@NonNull final PostgreSQLWorkUnit workUnit,
                                    @NonNull final String incrementalColumn,
                                    final int numPartitions) {
        final long rangeSize = workUnit.getEndOffset() - workUnit.getStartOffset();
        final int actualPartitions = (int) Math.min(numPartitions, rangeSize);
        final long sliceSize = (long) Math.ceil((double) rangeSize / actualPartitions);

        final List<String> predicates = new ArrayList<>(actualPartitions);
        long sliceStart = workUnit.getStartOffset();
        for (int i = 0; i < actualPartitions; i++) {
            final long sliceEnd = Math.min(sliceStart + sliceSize, workUnit.getEndOffset());
            if (i == actualPartitions - 1) {
                predicates.add(String.format("%s >= %d AND %s < %d",
                        incrementalColumn, sliceStart, incrementalColumn, workUnit.getEndOffset()));
            } else {
                predicates.add(String.format("%s >= %d AND %s < %d",
                        incrementalColumn, sliceStart, incrementalColumn, sliceEnd));
            }
            sliceStart = sliceEnd;
            if (sliceStart >= workUnit.getEndOffset()) {
                break;
            }
        }
        return predicates.toArray(new String[0]);
    }
}
