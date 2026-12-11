/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package org.apache.druid.sql;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rel.type.RelDataTypeFactory;
import org.apache.calcite.sql.type.SqlTypeFactoryImpl;
import org.apache.calcite.sql.type.SqlTypeName;
import org.apache.druid.jackson.DefaultObjectMapper;
import org.apache.druid.java.util.common.DateTimes;
import org.apache.druid.java.util.common.ISE;
import org.apache.druid.java.util.common.StringUtils;
import org.apache.druid.sql.calcite.planner.DruidTypeSystem;
import org.apache.druid.sql.calcite.run.SqlResults;
import org.apache.druid.sql.http.ResultFormat;
import org.joda.time.DateTime;
import org.joda.time.DateTimeZone;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Level;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.Warmup;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.concurrent.TimeUnit;

/**
 * Benchmarks the path that SQL results take between the native query results and the HTTP response:
 * {@link SqlResults#coerce}, {@link SqlRowTransformer#transform} and the JSON result writers. The interesting columns
 * are TIMESTAMP columns, which are shifted into the session time zone and printed as ISO8601 strings. DATE columns
 * take a similar path, and are not covered here.
 *
 * This class lives in the "org.apache.druid.sql" package because the constructor of {@link SqlRowTransformer} is
 * package-private.
 */
@State(Scope.Benchmark)
@Fork(value = 1)
@Warmup(iterations = 3, time = 2)
@Measurement(iterations = 5, time = 2)
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.MILLISECONDS)
public class SqlResultTimestampBenchmark
{
  private static final int NUM_OTHER_COLUMNS = 3;
  // 2015-01-01T00:00:00Z
  private static final long MIN_TIMESTAMP = 1420070400000L;
  // Ten years.
  private static final long TIMESTAMP_RANGE = 10L * 365 * 86400 * 1000;

  @Param({"100000"})
  private int numRows;

  /**
   * Number of TIMESTAMP columns. There are always three additional columns: VARCHAR, BIGINT and DOUBLE. Zero is the
   * control case.
   */
  @Param({"0", "1", "4"})
  private int numTimeColumns;

  @Param({"UTC", "America/Los_Angeles"})
  private String timeZone;

  @Param({"ARRAY", "OBJECT"})
  private ResultFormat resultFormat;

  private final ObjectMapper jsonMapper = new DefaultObjectMapper();

  private DateTimeZone sessionTimeZone;
  private RelDataType rowType;
  private SqlTypeName[] sqlTypeNames;
  private String[] fieldNames;
  private SqlResults.Context coerceContext;
  private Object[][] nativeRows;

  @Setup(Level.Trial)
  public void setup() throws IOException
  {
    sessionTimeZone = DateTimes.inferTzFromString(timeZone);
    coerceContext = new SqlResults.Context(sessionTimeZone, false);

    final int numColumns = numTimeColumns + NUM_OTHER_COLUMNS;
    final RelDataTypeFactory typeFactory = new SqlTypeFactoryImpl(DruidTypeSystem.INSTANCE);
    final List<RelDataType> types = new ArrayList<>(numColumns);
    final List<String> names = new ArrayList<>(numColumns);
    sqlTypeNames = new SqlTypeName[numColumns];
    fieldNames = new String[numColumns];

    for (int i = 0; i < numColumns; i++) {
      final SqlTypeName sqlTypeName;
      if (i < numTimeColumns) {
        sqlTypeName = SqlTypeName.TIMESTAMP;
      } else if (i == numTimeColumns) {
        sqlTypeName = SqlTypeName.VARCHAR;
      } else if (i == numTimeColumns + 1) {
        sqlTypeName = SqlTypeName.BIGINT;
      } else {
        sqlTypeName = SqlTypeName.DOUBLE;
      }
      sqlTypeNames[i] = sqlTypeName;
      fieldNames[i] = StringUtils.format("col%d", i);
      types.add(typeFactory.createSqlType(sqlTypeName));
      names.add(fieldNames[i]);
    }
    rowType = typeFactory.createStructType(types, names);

    final Random random = new Random(9999);
    nativeRows = new Object[numRows][];
    for (int rowNum = 0; rowNum < numRows; rowNum++) {
      final Object[] row = new Object[numColumns];
      for (int i = 0; i < numColumns; i++) {
        if (i < numTimeColumns) {
          row[i] = MIN_TIMESTAMP + (long) (random.nextDouble() * TIMESTAMP_RANGE);
        } else if (i == numTimeColumns) {
          row[i] = StringUtils.format("value-%d", random.nextInt(1000));
        } else if (i == numTimeColumns + 1) {
          row[i] = random.nextLong();
        } else {
          row[i] = random.nextDouble();
        }
      }
      nativeRows[rowNum] = row;
    }

    verifyOutput();
  }

  /**
   * Checks that the benchmarked code really prints the timestamps in the session time zone, so that the benchmark
   * cannot silently measure something else.
   */
  private void verifyOutput() throws IOException
  {
    final ByteArrayOutputStream out = new ByteArrayOutputStream();
    writeResults(out);
    final String output = StringUtils.fromUtf8(out.toByteArray());

    for (int rowNum = 0; rowNum < numRows; rowNum += Math.max(1, numRows / 100)) {
      for (int i = 0; i < numTimeColumns; i++) {
        final String expected =
            "\"" + new DateTime(((Number) nativeRows[rowNum][i]).longValue(), sessionTimeZone) + "\"";
        if (!output.contains(expected)) {
          throw new ISE("Output does not contain expected timestamp[%s]", expected);
        }
      }
    }

    if (numTimeColumns > 0 && !sessionTimeZone.equals(DateTimeZone.UTC) && output.contains("Z\"")) {
      throw new ISE("Output contains UTC timestamps for timeZone[%s]", timeZone);
    }
  }

  @Benchmark
  public long coerceTransformAndWrite() throws IOException
  {
    final CountingOutputStream out = new CountingOutputStream();
    writeResults(out);
    return out.count;
  }

  private void writeResults(final OutputStream out) throws IOException
  {
    final SqlRowTransformer rowTransformer = new SqlRowTransformer(sessionTimeZone, rowType);
    final List<String> fieldList = rowTransformer.getFieldList();
    final int numColumns = fieldList.size();

    try (final ResultFormat.Writer writer = resultFormat.createFormatter(out, jsonMapper)) {
      writer.writeResponseStart();
      for (final Object[] nativeRow : nativeRows) {
        // Same as what NativeQueryMaker does to each native result row.
        final Object[] row = new Object[numColumns];
        for (int i = 0; i < numColumns; i++) {
          row[i] = SqlResults.coerce(jsonMapper, coerceContext, nativeRow[i], sqlTypeNames[i], fieldNames[i]);
        }

        // Same as what SqlResourceQueryResultPusher does to each row.
        writer.writeRowStart();
        for (int i = 0; i < numColumns; i++) {
          writer.writeRowField(fieldList.get(i), rowTransformer.transform(row, i));
        }
        writer.writeRowEnd();
      }
      writer.writeResponseEnd();
    }
  }

  private static class CountingOutputStream extends OutputStream
  {
    private long count;

    @Override
    public void write(final int b)
    {
      count++;
    }

    @Override
    public void write(final byte[] b, final int off, final int len)
    {
      count += len;
    }
  }
}
