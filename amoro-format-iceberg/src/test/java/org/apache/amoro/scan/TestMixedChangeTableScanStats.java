/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.amoro.scan;

import org.apache.amoro.BasicTableTestHelper;
import org.apache.amoro.TableFormat;
import org.apache.amoro.catalog.BasicCatalogTestHelper;
import org.apache.amoro.catalog.TableTestBase;
import org.apache.amoro.data.ChangeAction;
import org.apache.amoro.shade.guava32.com.google.common.collect.Lists;
import org.apache.amoro.table.KeyedTable;
import org.apache.amoro.table.MetadataColumns;
import org.apache.iceberg.AppendFiles;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.io.CloseableIterable;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

import java.util.List;

/**
 * Unit tests for verifying that {@link MixedChangeTableScan} always preserves {@code _file_offset}
 * column stats in returned files, regardless of whether {@code includeColumnStats()} is called.
 *
 * <p>This is critical because {@code AbstractMergeDataReader.sortChangeFiles()} relies on the lower
 * bounds of {@code _file_offset} to sort change files within the same transaction. If stats are
 * stripped, the sort comparator may violate transitivity, causing TimSort exceptions.
 */
public class TestMixedChangeTableScanStats extends TableTestBase {

  public TestMixedChangeTableScanStats() {
    super(
        new BasicCatalogTestHelper(TableFormat.MIXED_ICEBERG),
        new BasicTableTestHelper(true, false));
  }

  @Before
  public void before() {
    KeyedTable table = getMixedTable().asKeyedTable();
    // Write change files with insert records
    List<Record> records =
        Lists.newArrayList(
            tableTestHelper().generateTestRecord(1, "aaa", 0L, "2024-01-01T00:00:00"),
            tableTestHelper().generateTestRecord(2, "bbb", 0L, "2024-01-01T00:00:00"));
    List<DataFile> changeFiles =
        tableTestHelper().writeChangeStore(table, 1L, ChangeAction.INSERT, records, false);
    AppendFiles append = table.changeTable().newAppend();
    changeFiles.forEach(append::appendFile);
    append.commit();
  }

  private List<DataFile> scanChangeFiles(ChangeTableIncrementalScan scan) {
    List<DataFile> files = Lists.newArrayList();
    try (CloseableIterable<FileScanTask> tasks = scan.planFiles()) {
      for (FileScanTask task : tasks) {
        files.add(task.file());
      }
    } catch (Exception e) {
      throw new RuntimeException(e);
    }
    return files;
  }

  private void assertFileOffsetStatsPresent(List<DataFile> files, String scenario) {
    Assert.assertFalse("Should have change files for: " + scenario, files.isEmpty());
    for (DataFile file : files) {
      Assert.assertNotNull(
          "Lower bounds should not be null (" + scenario + "): " + file.path(), file.lowerBounds());
      Assert.assertTrue(
          "_file_offset lower bound should be present (" + scenario + "): " + file.path(),
          file.lowerBounds().containsKey(MetadataColumns.FILE_OFFSET_FILED_ID));
    }
  }

  /**
   * Verify that _file_offset lower bounds are present in returned files when includeColumnStats()
   * is NOT explicitly called.
   *
   * <p>This is the core fix: newRefinedScan() in MixedChangeTableScan should always inject
   * FILE_OFFSET_FILED_ID into the stats-to-keep set.
   */
  @Test
  public void testFileOffsetStatsPresentWithoutExplicitIncludeColumnStats() {
    KeyedTable table = getMixedTable().asKeyedTable();
    Snapshot snapshot = table.changeTable().currentSnapshot();

    // Create scan WITHOUT calling includeColumnStats()
    ChangeTableIncrementalScan scan =
        table.changeTable().newScan().useSnapshot(snapshot.snapshotId());

    List<DataFile> files = scanChangeFiles(scan);
    assertFileOffsetStatsPresent(files, "without includeColumnStats");
  }

  /**
   * Verify that _file_offset lower bounds are also present when includeColumnStats() IS called
   * explicitly.
   */
  @Test
  public void testFileOffsetStatsPresentWithExplicitIncludeColumnStats() {
    KeyedTable table = getMixedTable().asKeyedTable();
    Snapshot snapshot = table.changeTable().currentSnapshot();

    // Create scan WITH includeColumnStats()
    ChangeTableIncrementalScan scan =
        table.changeTable().newScan().useSnapshot(snapshot.snapshotId()).includeColumnStats();

    List<DataFile> files = scanChangeFiles(scan);
    assertFileOffsetStatsPresent(files, "with includeColumnStats");
  }

  /**
   * Verify that _file_offset stats survive through method chaining (filter, useSnapshot, etc.).
   * Each of these methods calls newRefinedScan() internally.
   */
  @Test
  public void testFileOffsetStatsPresentAfterMethodChaining() {
    KeyedTable table = getMixedTable().asKeyedTable();
    Snapshot snapshot = table.changeTable().currentSnapshot();

    // Chain multiple methods - each calls newRefinedScan()
    ChangeTableIncrementalScan scan =
        table
            .changeTable()
            .newScan()
            .useSnapshot(snapshot.snapshotId())
            .filter(Expressions.alwaysTrue());

    List<DataFile> files = scanChangeFiles(scan);
    assertFileOffsetStatsPresent(files, "after method chaining");
  }
}
