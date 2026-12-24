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

package org.apache.druid.data.input.impl;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.Iterables;
import org.apache.druid.data.input.ColumnsFilter;
import org.apache.druid.data.input.InputRow;
import org.apache.druid.data.input.InputRowListPlusRawValues;
import org.apache.druid.data.input.InputRowSchema;
import org.apache.druid.data.input.InputStats;
import org.apache.druid.data.input.impl.systemfield.SystemField;
import org.apache.druid.data.input.impl.systemfield.SystemFieldDecoratorFactory;
import org.apache.druid.data.input.impl.systemfield.SystemFields;
import org.apache.druid.java.util.common.CloseableIterators;
import org.apache.druid.java.util.common.DateTimes;
import org.apache.druid.java.util.common.StringUtils;
import org.apache.druid.java.util.common.concurrent.HelperThreadPool;
import org.apache.druid.java.util.common.parsers.CloseableIterator;
import org.apache.druid.testing.InitializedNullHandlingTest;
import org.apache.druid.testing.TemporaryFolderExtension;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import java.io.File;
import java.io.FileOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.io.Writer;
import java.net.URI;
import java.net.URISyntaxException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.EnumSet;
import java.util.List;
import java.util.zip.GZIPOutputStream;

public class InputEntityIteratingReaderTest extends InitializedNullHandlingTest
{
  @RegisterExtension
  public final TemporaryFolderExtension temporaryFolder = TemporaryFolderExtension.testCaseScoped();

  @Test
  public void test() throws IOException
  {
    final int numFiles = 5;
    final List<File> files = new ArrayList<>();
    long totalFileSize = 0;
    for (int i = 0; i < numFiles; i++) {
      final File file = temporaryFolder.newFile("test_" + i);
      files.add(file);
      try (Writer writer = Files.newBufferedWriter(file.toPath(), StandardCharsets.UTF_8)) {
        writer.write(StringUtils.format("%d,%s,%d\n", 20190101 + i, "name_" + i, i));
        writer.write(StringUtils.format("%d,%s,%d", 20190102 + i, "name_" + (i + 1), i + 1));
      }
      totalFileSize += file.length();
    }

    final InputEntityIteratingReader reader = new InputEntityIteratingReader(
        new InputRowSchema(
            new TimestampSpec("time", "yyyyMMdd", null),
            new DimensionsSpec(
                DimensionsSpec.getDefaultSchemas(ImmutableList.of("time", "name", "score"))
            ),
            ColumnsFilter.all()
        ),
        new CsvInputFormat(
            ImmutableList.of("time", "name", "score"),
            null,
            null,
            false,
            0,
            null
        ),
        CloseableIterators.withEmptyBaggage(
            files.stream().flatMap(file -> ImmutableList.of(new FileEntity(file)).stream()).iterator()
        ),
        SystemFieldDecoratorFactory.NONE,
        temporaryFolder.getRoot()
    );

    final InputStats inputStats = new InputStatsImpl();
    try (CloseableIterator<InputRow> iterator = reader.read(inputStats)) {
      int i = 0;
      while (iterator.hasNext()) {
        InputRow row = iterator.next();
        Assertions.assertEquals(DateTimes.of(StringUtils.format("2019-01-%02d", i + 1)), row.getTimestamp());
        Assertions.assertEquals(StringUtils.format("name_%d", i), Iterables.getOnlyElement(row.getDimension("name")));
        Assertions.assertEquals(Integer.toString(i), Iterables.getOnlyElement(row.getDimension("score")));

        Assertions.assertTrue(iterator.hasNext());
        row = iterator.next();
        Assertions.assertEquals(DateTimes.of(StringUtils.format("2019-01-%02d", i + 2)), row.getTimestamp());
        Assertions.assertEquals(StringUtils.format("name_%d", i + 1), Iterables.getOnlyElement(row.getDimension("name")));
        Assertions.assertEquals(Integer.toString(i + 1), Iterables.getOnlyElement(row.getDimension("score")));
        i++;
      }
      Assertions.assertEquals(numFiles, i);
      Assertions.assertEquals(totalFileSize, inputStats.getProcessedBytes());
    }
  }

  @Test
  public void testSampleWithSystemFields() throws IOException
  {
    final int numFiles = 5;
    final List<File> files = new ArrayList<>();
    for (int i = 0; i < numFiles; i++) {
      final File file = temporaryFolder.newFile("test_" + i);
      files.add(file);
      try (Writer writer = Files.newBufferedWriter(file.toPath(), StandardCharsets.UTF_8)) {
        writer.write(StringUtils.format("%d,%s,%d\n", 20190101 + i, "name_" + i, i));
        writer.write(StringUtils.format("%d,%s,%d", 20190102 + i, "name_" + (i + 1), i + 1));
      }
    }

    LocalInputSource inputSource = new LocalInputSource(
        temporaryFolder.getRoot(),
        "test_*",
        null,
        new SystemFields(EnumSet.of(SystemField.URI, SystemField.PATH)));
    final InputEntityIteratingReader reader = new InputEntityIteratingReader(
        new InputRowSchema(
            new TimestampSpec("time", "yyyyMMdd", null),
            new DimensionsSpec(
                DimensionsSpec.getDefaultSchemas(ImmutableList.of(
                    "time",
                    "name",
                    "score",
                    SystemField.URI.getFieldName(),
                    SystemField.PATH.getFieldName()
                ))
            ),
            ColumnsFilter.all()
        ),
        new CsvInputFormat(
            ImmutableList.of("time", "name", "score"),
            null,
            null,
            false,
            0,
            null
        ),
        CloseableIterators.withEmptyBaggage(
            files.stream().flatMap(file -> ImmutableList.of(new FileEntity(file)).stream()).iterator()
        ),
        SystemFieldDecoratorFactory.fromInputSource(inputSource),
        temporaryFolder.getRoot()
    );

    try (CloseableIterator<InputRowListPlusRawValues> iterator = reader.sample()) {
      int i = 0;
      while (iterator.hasNext()) {
        InputRow row = iterator.next().getInputRows().get(0);
        Assertions.assertEquals(DateTimes.of(StringUtils.format("2019-01-%02d", i + 1)), row.getTimestamp());
        Assertions.assertEquals(StringUtils.format("name_%d", i), Iterables.getOnlyElement(row.getDimension("name")));
        Assertions.assertEquals(Integer.toString(i), Iterables.getOnlyElement(row.getDimension("score")));
        Assertions.assertEquals(files.get(i).toURI().toString(), row.getDimension(SystemField.URI.getFieldName()).get(0));
        Assertions.assertEquals(files.get(i).getAbsolutePath(), row.getDimension(SystemField.PATH.getFieldName()).get(0));

        Assertions.assertTrue(iterator.hasNext());
        row = iterator.next().getInputRows().get(0);
        Assertions.assertEquals(DateTimes.of(StringUtils.format("2019-01-%02d", i + 2)), row.getTimestamp());
        Assertions.assertEquals(StringUtils.format("name_%d", i + 1), Iterables.getOnlyElement(row.getDimension("name")));
        Assertions.assertEquals(Integer.toString(i + 1), Iterables.getOnlyElement(row.getDimension("score")));
        Assertions.assertEquals(files.get(i).toURI().toString(), row.getDimension(SystemField.URI.getFieldName()).get(0));
        Assertions.assertEquals(files.get(i).getAbsolutePath(), row.getDimension(SystemField.PATH.getFieldName()).get(0));
        i++;
      }
      Assertions.assertEquals(numFiles, i);
    }
  }

  @Test
  public void testLargeFilesWithHelperThreads() throws IOException
  {
    final int numFiles = 4;
    final int numRows = 3_000;
    final List<File> files = new ArrayList<>();
    long totalFileSize = 0;
    for (int i = 0; i < numFiles; i++) {
      final boolean isCompressed = i % 2 == 1;
      final File file = temporaryFolder.newFile("test_" + i + (isCompressed ? ".csv.gz" : ".csv"));
      files.add(file);
      try (OutputStream fileOut = new FileOutputStream(file);
           OutputStream out = isCompressed ? new GZIPOutputStream(fileOut) : fileOut) {
        // The columns do not have the same order in all files.
        out.write(StringUtils.toUtf8(i < 2 ? "time,name\n" : "name,time\n"));
        for (int row = 0; row < numRows; row++) {
          final String name = "name_" + i + "_" + row;
          out.write(StringUtils.toUtf8(i < 2 ? "2019-01-01," + name + "\n" : name + ",2019-01-01\n"));
          totalFileSize += isCompressed ? name.length() + 12 : 0;
        }
      }
      totalFileSize += isCompressed ? "time,name\n".length() : file.length();
    }

    final InputEntityIteratingReader reader = new InputEntityIteratingReader(
        new InputRowSchema(
            new TimestampSpec("time", null, null),
            new DimensionsSpec(
                DimensionsSpec.getDefaultSchemas(ImmutableList.of("name", SystemField.PATH.getFieldName()))
            ),
            ColumnsFilter.all()
        ),
        new CsvInputFormat(null, null, null, true, 0, null),
        CloseableIterators.withEmptyBaggage(files.stream().map(FileEntity::new).iterator()),
        SystemFieldDecoratorFactory.fromInputSource(
            new LocalInputSource(
                temporaryFolder.getRoot(),
                "test_*",
                null,
                new SystemFields(EnumSet.of(SystemField.PATH))
            )
        ),
        temporaryFolder.getRoot(),
        new HelperThreadPool(2)
    );

    final InputStats inputStats = new InputStatsImpl();
    try (CloseableIterator<InputRow> iterator = reader.read(inputStats)) {
      for (int i = 0; i < numFiles; i++) {
        for (int row = 0; row < numRows; row++) {
          Assertions.assertTrue(iterator.hasNext());
          final InputRow inputRow = iterator.next();
          Assertions.assertEquals(DateTimes.of("2019-01-01"), inputRow.getTimestamp());
          Assertions.assertEquals(List.of("name_" + i + "_" + row), inputRow.getDimension("name"));
          Assertions.assertEquals(
              List.of(files.get(i).getAbsolutePath()),
              inputRow.getDimension(SystemField.PATH.getFieldName())
          );
        }
      }
      Assertions.assertFalse(iterator.hasNext());
    }
    Assertions.assertEquals(totalFileSize, inputStats.getProcessedBytes());
  }

  /**
   * The reader of this format does not read lines, so helper threads cannot parse them.
   */
  @Test
  public void testJsonOverSeveralLinesWithHelperThreads() throws IOException
  {
    final int numRows = 3_000;
    final File file = temporaryFolder.newFile("test.json");
    try (Writer writer = Files.newBufferedWriter(file.toPath(), StandardCharsets.UTF_8)) {
      for (int row = 0; row < numRows; row++) {
        writer.write("{\"time\":\"2019-01-01\",\n\"name\":\"name_" + row + "\"}\n");
      }
    }

    final InputEntityIteratingReader reader = new InputEntityIteratingReader(
        new InputRowSchema(
            new TimestampSpec("time", null, null),
            new DimensionsSpec(DimensionsSpec.getDefaultSchemas(ImmutableList.of("name"))),
            ColumnsFilter.all()
        ),
        new JsonInputFormat(null, null, null, null, null).withLineSplittable(false),
        CloseableIterators.withEmptyBaggage(List.of(new FileEntity(file)).iterator()),
        SystemFieldDecoratorFactory.NONE,
        temporaryFolder.getRoot(),
        new HelperThreadPool(2)
    );

    final InputStats inputStats = new InputStatsImpl();
    try (CloseableIterator<InputRow> iterator = reader.read(inputStats)) {
      for (int row = 0; row < numRows; row++) {
        Assertions.assertTrue(iterator.hasNext());
        Assertions.assertEquals(List.of("name_" + row), iterator.next().getDimension("name"));
      }
      Assertions.assertFalse(iterator.hasNext());
    }
    Assertions.assertEquals(file.length(), inputStats.getProcessedBytes());
  }

  @Test
  public void testIncorrectURI() throws IOException, URISyntaxException
  {
    final InputEntityIteratingReader inputReader = new InputEntityIteratingReader(
        new InputRowSchema(
            TimestampSpec.DEFAULT,
            new DimensionsSpec(
                DimensionsSpec.getDefaultSchemas(ImmutableList.of("time", "name", "score"))
            ),
            ColumnsFilter.all()
        ),
        new CsvInputFormat(
            ImmutableList.of("time", "name", "score"),
            null,
            null,
            false,
            0,
            null
        ),
        CloseableIterators.withEmptyBaggage(
            ImmutableList.of(
                new HttpEntity(new URI("testscheme://some/path"), null, null, null)
                {
                  @Override
                  protected int getMaxRetries()
                  {
                    // override so this test does not take like 4 minutes to run
                    return 2;
                  }
                }

            ).iterator()
        ),
        SystemFieldDecoratorFactory.NONE,
        temporaryFolder.getRoot()
    );

    try (CloseableIterator<InputRow> readIterator = inputReader.read()) {
      String expectedMessage = "Error occurred while trying to read uri: testscheme://some/path";
      Exception exception = Assertions.assertThrows(RuntimeException.class, readIterator::hasNext);
      Assertions.assertTrue(exception.getMessage().contains(expectedMessage));
    }
  }
}
