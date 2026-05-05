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

import com.google.common.collect.Sets;
import com.uber.marmaray.common.AvroPayload;
import com.uber.marmaray.common.configuration.Configuration;
import com.uber.marmaray.common.configuration.PostgreSQLSourceConfiguration;
import com.uber.marmaray.common.converters.data.SparkSourceDataConverter;
import com.uber.marmaray.common.converters.schema.DataFrameSchemaConverter;
import com.uber.marmaray.common.metadata.MemoryMetadataManager;
import com.uber.marmaray.common.metadata.StringValue;
import com.uber.marmaray.common.util.AbstractSparkTest;
import com.uber.marmaray.utilities.ErrorExtractor;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericRecord;
import org.apache.spark.api.java.JavaRDD;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructField;
import org.apache.spark.sql.types.StructType;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.Statement;
import java.util.List;

public class TestPostgreSQLSource extends AbstractSparkTest {

    private static final String H2_URL = "jdbc:h2:mem:pgtest;DB_CLOSE_DELAY=-1;DATABASE_TO_UPPER=false";
    private static final String TABLE = "events";
    private static final String ID_COL = "id";
    private static final String NAME_COL = "name";

    private Configuration conf;
    private PostgreSQLSourceConfiguration sourceConf;

    @Before
    @Override
    public void setupTest() {
        super.setupTest();
        this.conf = buildConf();
        this.sourceConf = new PostgreSQLSourceConfiguration(this.conf);
        createTestTable();
    }

    @After
    @Override
    public void teardownTest() {
        dropTestTable();
        super.teardownTest();
    }

    // --- buildPredicates unit tests (static, no DB needed) ---

    @Test
    public void testBuildPredicatesEvenSplit() {
        final PostgreSQLWorkUnit wu = new PostgreSQLWorkUnit(0L, 100L);
        final String[] predicates = PostgreSQLSource.buildPredicates(wu, ID_COL, 4);
        Assert.assertEquals(4, predicates.length);
        Assert.assertEquals("id >= 0 AND id < 25", predicates[0]);
        Assert.assertEquals("id >= 25 AND id < 50", predicates[1]);
        Assert.assertEquals("id >= 50 AND id < 75", predicates[2]);
        Assert.assertEquals("id >= 75 AND id < 100", predicates[3]);
    }

    @Test
    public void testBuildPredicatesUnevenSplit() {
        final PostgreSQLWorkUnit wu = new PostgreSQLWorkUnit(0L, 10L);
        final String[] predicates = PostgreSQLSource.buildPredicates(wu, ID_COL, 3);
        Assert.assertEquals(3, predicates.length);
        // All predicates must be non-overlapping and together cover [0, 10)
        Assert.assertTrue(predicates[0].contains("id >= 0"));
        Assert.assertEquals("id >= 8 AND id < 10", predicates[2]);
    }

    @Test
    public void testBuildPredicatesFewerRowsThanPartitions() {
        // Only 2 rows but 4 requested partitions — should cap at 2 predicates
        final PostgreSQLWorkUnit wu = new PostgreSQLWorkUnit(5L, 7L);
        final String[] predicates = PostgreSQLSource.buildPredicates(wu, ID_COL, 4);
        Assert.assertEquals(2, predicates.length);
        Assert.assertEquals("id >= 5 AND id < 6", predicates[0]);
        Assert.assertEquals("id >= 6 AND id < 7", predicates[1]);
    }

    @Test
    public void testBuildPredicatesSingleRow() {
        final PostgreSQLWorkUnit wu = new PostgreSQLWorkUnit(42L, 43L);
        final String[] predicates = PostgreSQLSource.buildPredicates(wu, ID_COL, 4);
        Assert.assertEquals(1, predicates.length);
        Assert.assertEquals("id >= 42 AND id < 43", predicates[0]);
    }

    @Test
    public void testBuildPredicatesNonZeroStart() {
        final PostgreSQLWorkUnit wu = new PostgreSQLWorkUnit(100L, 200L);
        final String[] predicates = PostgreSQLSource.buildPredicates(wu, ID_COL, 2);
        Assert.assertEquals(2, predicates.length);
        Assert.assertEquals("id >= 100 AND id < 150", predicates[0]);
        Assert.assertEquals("id >= 150 AND id < 200", predicates[1]);
    }

    // --- PostgreSQLWorkUnitCalculator state management tests (no DB needed) ---

    @Test
    public void testInitPreviousRunStateFirstRun() {
        final MemoryMetadataManager metadata = new MemoryMetadataManager();
        final PostgreSQLWorkUnitCalculator calc = new PostgreSQLWorkUnitCalculator(this.sourceConf);
        calc.initPreviousRunState(metadata);
        // No checkpoint → next computeWorkUnits starts from offset 0
        // Verify indirectly via saveNextRunState
        calc.saveNextRunState(metadata, new PostgreSQLRunState(50L));
        Assert.assertEquals("50", metadata.get(PostgreSQLWorkUnitCalculator.CHECKPOINT_KEY).get().getValue());
    }

    @Test
    public void testSaveAndReloadRunState() {
        final MemoryMetadataManager metadata = new MemoryMetadataManager();
        metadata.set(PostgreSQLWorkUnitCalculator.CHECKPOINT_KEY, new StringValue("200"));

        final PostgreSQLWorkUnitCalculator calc = new PostgreSQLWorkUnitCalculator(this.sourceConf);
        calc.initPreviousRunState(metadata);

        calc.saveNextRunState(metadata, new PostgreSQLRunState(350L));
        Assert.assertEquals("350", metadata.get(PostgreSQLWorkUnitCalculator.CHECKPOINT_KEY).get().getValue());
    }

    // --- End-to-end tests using H2 in-memory database ---

    @Test
    public void testComputeWorkUnitsFirstRun() throws Exception {
        insertRows(1L, "alpha");
        insertRows(2L, "beta");
        insertRows(3L, "gamma");

        final MemoryMetadataManager metadata = new MemoryMetadataManager();
        final PostgreSQLWorkUnitCalculator calc = new PostgreSQLWorkUnitCalculator(this.sourceConf);
        calc.initPreviousRunState(metadata);

        final PostgreSQLWorkUnitCalculatorResult result = calc.computeWorkUnits();

        Assert.assertTrue(result.hasWorkUnits());
        Assert.assertEquals(1, result.getWorkUnits().size());
        final PostgreSQLWorkUnit wu = result.getWorkUnits().get(0);
        Assert.assertEquals(0L, wu.getStartOffset());
        Assert.assertEquals(4L, wu.getEndOffset()); // MAX(id)=3, endOffset = min(0+batchSize, 3+1) = 4
        Assert.assertEquals(4L, result.getNextRunState().getLastProcessedOffset());
    }

    @Test
    public void testComputeWorkUnitsIncrementalRun() throws Exception {
        insertRows(1L, "alpha");
        insertRows(2L, "beta");
        insertRows(10L, "gamma");

        final MemoryMetadataManager metadata = new MemoryMetadataManager();
        metadata.set(PostgreSQLWorkUnitCalculator.CHECKPOINT_KEY, new StringValue("5"));

        final PostgreSQLWorkUnitCalculator calc = new PostgreSQLWorkUnitCalculator(this.sourceConf);
        calc.initPreviousRunState(metadata);
        final PostgreSQLWorkUnitCalculatorResult result = calc.computeWorkUnits();

        Assert.assertTrue(result.hasWorkUnits());
        final PostgreSQLWorkUnit wu = result.getWorkUnits().get(0);
        Assert.assertEquals(5L, wu.getStartOffset());  // from checkpoint
        Assert.assertEquals(11L, wu.getEndOffset());   // MAX(id)=10 → endOffset=11
    }

    @Test
    public void testComputeWorkUnitsNoNewRows() throws Exception {
        insertRows(3L, "alpha");

        final MemoryMetadataManager metadata = new MemoryMetadataManager();
        metadata.set(PostgreSQLWorkUnitCalculator.CHECKPOINT_KEY, new StringValue("5"));

        final PostgreSQLWorkUnitCalculator calc = new PostgreSQLWorkUnitCalculator(this.sourceConf);
        calc.initPreviousRunState(metadata);
        final PostgreSQLWorkUnitCalculatorResult result = calc.computeWorkUnits();

        Assert.assertFalse(result.hasWorkUnits());
        Assert.assertEquals(5L, result.getNextRunState().getLastProcessedOffset());
    }

    @Test
    public void testGetDataReadsCorrectRows() throws Exception {
        insertRows(1L, "alpha");
        insertRows(2L, "beta");
        insertRows(3L, "gamma");

        final StructType schema = DataTypes.createStructType(new StructField[]{
            DataTypes.createStructField(ID_COL, DataTypes.LongType, false),
            DataTypes.createStructField(NAME_COL, DataTypes.StringType, true)
        });
        final Schema avroSchema = new DataFrameSchemaConverter().convertToCommonSchema(schema);
        final SparkSourceDataConverter converter = new SparkSourceDataConverter(
            schema, avroSchema, this.conf, Sets.newHashSet(ID_COL), new ErrorExtractor());

        final PostgreSQLSource source = new PostgreSQLSource(this.sourceConf, this.sqlContext.get(), converter);

        // Work unit covers rows with id in [1, 4)
        final PostgreSQLWorkUnitCalculatorResult result =
            new PostgreSQLWorkUnitCalculatorResult(
                java.util.Collections.singletonList(new PostgreSQLWorkUnit(1L, 4L)),
                new PostgreSQLRunState(4L));

        final JavaRDD<AvroPayload> rdd = source.getData(result);
        final List<AvroPayload> rows = rdd.collect();

        Assert.assertEquals(3, rows.size());

        final java.util.Map<Long, String> byId = new java.util.HashMap<>();
        for (final AvroPayload payload : rows) {
            final GenericRecord rec = payload.getData();
            byId.put((Long) rec.get(ID_COL), rec.get(NAME_COL).toString());
        }
        Assert.assertEquals("alpha", byId.get(1L));
        Assert.assertEquals("beta", byId.get(2L));
        Assert.assertEquals("gamma", byId.get(3L));
    }

    @Test
    public void testGetDataEmptyRange() throws Exception {
        insertRows(1L, "alpha");

        final StructType schema = DataTypes.createStructType(new StructField[]{
            DataTypes.createStructField(ID_COL, DataTypes.LongType, false),
            DataTypes.createStructField(NAME_COL, DataTypes.StringType, true)
        });
        final Schema avroSchema = new DataFrameSchemaConverter().convertToCommonSchema(schema);
        final SparkSourceDataConverter converter = new SparkSourceDataConverter(
            schema, avroSchema, this.conf, Sets.newHashSet(ID_COL), new ErrorExtractor());

        final PostgreSQLSource source = new PostgreSQLSource(this.sourceConf, this.sqlContext.get(), converter);

        // Work unit range [10, 20) — no rows match
        final PostgreSQLWorkUnitCalculatorResult result =
            new PostgreSQLWorkUnitCalculatorResult(
                java.util.Collections.singletonList(new PostgreSQLWorkUnit(10L, 20L)),
                new PostgreSQLRunState(20L));

        final List<AvroPayload> rows = source.getData(result).collect();
        Assert.assertEquals(0, rows.size());
    }

    @Test(expected = IllegalStateException.class)
    public void testGetDataThrowsWhenNoWorkUnits() {
        final StructType schema = DataTypes.createStructType(new StructField[]{
            DataTypes.createStructField(ID_COL, DataTypes.LongType, false)
        });
        final Schema avroSchema = new DataFrameSchemaConverter().convertToCommonSchema(schema);
        final SparkSourceDataConverter converter = new SparkSourceDataConverter(
            schema, avroSchema, this.conf, Sets.newHashSet(), new ErrorExtractor());

        final PostgreSQLSource source = new PostgreSQLSource(this.sourceConf, this.sqlContext.get(), converter);

        final PostgreSQLWorkUnitCalculatorResult empty =
            new PostgreSQLWorkUnitCalculatorResult(
                java.util.Collections.emptyList(), new PostgreSQLRunState(0L));

        source.getData(empty);
    }

    // --- helpers ---

    private Configuration buildConf() {
        final Configuration c = new Configuration();
        c.setProperty(PostgreSQLSourceConfiguration.POSTGRESQL_HOST, "localhost");
        c.setProperty(PostgreSQLSourceConfiguration.POSTGRESQL_DATABASE, "pgtest");
        c.setProperty(PostgreSQLSourceConfiguration.POSTGRESQL_TABLE, TABLE);
        c.setProperty(PostgreSQLSourceConfiguration.POSTGRESQL_USERNAME, "sa");
        c.setProperty(PostgreSQLSourceConfiguration.POSTGRESQL_PASSWORD, "");
        c.setProperty(PostgreSQLSourceConfiguration.POSTGRESQL_INCREMENTAL_COLUMN, ID_COL);
        c.setProperty(PostgreSQLSourceConfiguration.POSTGRESQL_JDBC_URL_OVERRIDE, H2_URL);
        c.setProperty(PostgreSQLSourceConfiguration.POSTGRESQL_READ_PARALLELISM, "2");
        return c;
    }

    private void createTestTable() {
        try (Connection conn = DriverManager.getConnection(H2_URL, "sa", "");
             Statement stmt = conn.createStatement()) {
            stmt.execute(String.format(
                "CREATE TABLE IF NOT EXISTS %s (%s BIGINT PRIMARY KEY, %s VARCHAR(255))",
                TABLE, ID_COL, NAME_COL));
        } catch (Exception e) {
            throw new RuntimeException("Failed to create test table", e);
        }
    }

    private void dropTestTable() {
        try (Connection conn = DriverManager.getConnection(H2_URL, "sa", "");
             Statement stmt = conn.createStatement()) {
            stmt.execute("DROP TABLE IF EXISTS " + TABLE);
        } catch (Exception e) {
            throw new RuntimeException("Failed to drop test table", e);
        }
    }

    private void insertRows(final long id, final String name) {
        try (Connection conn = DriverManager.getConnection(H2_URL, "sa", "");
             Statement stmt = conn.createStatement()) {
            stmt.execute(String.format("INSERT INTO %s VALUES (%d, '%s')", TABLE, id, name));
        } catch (Exception e) {
            throw new RuntimeException("Failed to insert test row", e);
        }
    }
}
