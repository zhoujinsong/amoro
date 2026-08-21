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

package org.apache.amoro.server.table;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import org.apache.amoro.AmoroTable;
import org.apache.amoro.ServerTableIdentifier;
import org.apache.amoro.TableFormat;
import org.apache.amoro.TableRuntime;
import org.apache.amoro.iceberg.Constants;
import org.apache.amoro.server.AMSServiceTestBase;
import org.apache.amoro.server.catalog.InternalCatalog;
import org.apache.amoro.server.optimizing.OptimizingStatus;
import org.apache.amoro.server.persistence.TableRuntimeMeta;
import org.apache.amoro.server.process.iceberg.IcebergProcessFactory;
import org.apache.amoro.server.scheduler.inline.TableRuntimeRefreshExecutor;
import org.apache.amoro.table.TableRuntimeFactory;
import org.apache.amoro.table.TableSummary;
import org.junit.Assert;
import org.junit.Test;

import java.util.Collections;
import java.util.HashMap;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Tests that Lance tables get an in-memory {@link DefaultTableRuntime} for periodic version and
 * table summary refresh, while staying excluded from self-optimizing and all cleaning processes.
 *
 * <p>The Lance Dataset API is faked with plain classes exposing the same public method signatures,
 * because the refresh path accesses the Dataset via reflection and amoro-ams must not depend on the
 * lance module.
 */
public class TestLanceTableRuntime extends AMSServiceTestBase {

  private static final String CATALOG_NAME = "lance_test_catalog";
  private static final String DATABASE = "lance_test_db";
  private static final String TABLE_NAME = "lance_test_table";

  // Use ids far away from identity-generated ids to avoid clashes in the shared test database
  private static final AtomicLong TABLE_ID_GENERATOR = new AtomicLong(1_000_000_000_000L);

  /** Minimal fake of the Lance Dataset API used via reflection by the refresh path. */
  public static class FakeLanceDataset {
    private final FakeLanceVersion version;
    private boolean closed;

    FakeLanceDataset(FakeLanceVersion version) {
      this.version = version;
    }

    public FakeLanceVersion getVersion() {
      return version;
    }

    public void close() {
      this.closed = true;
    }

    boolean isClosed() {
      return closed;
    }
  }

  /** Minimal fake of the Lance Version API. */
  public static class FakeLanceVersion {
    private final long id;
    private final FakeLanceManifestSummary manifestSummary;

    FakeLanceVersion(long id, FakeLanceManifestSummary manifestSummary) {
      this.id = id;
      this.manifestSummary = manifestSummary;
    }

    public long getId() {
      return id;
    }

    public FakeLanceManifestSummary getManifestSummary() {
      return manifestSummary;
    }
  }

  /** Minimal fake of the Lance ManifestSummary API. */
  public static class FakeLanceManifestSummary {
    private final long totalFilesSize;
    private final long totalDataFiles;
    private final long totalRows;
    private final long totalDeletionFiles;
    private final long totalDataFileRows;
    private final long totalDeletionFileRows;

    FakeLanceManifestSummary(
        long totalFilesSize,
        long totalDataFiles,
        long totalRows,
        long totalDeletionFiles,
        long totalDataFileRows,
        long totalDeletionFileRows) {
      this.totalFilesSize = totalFilesSize;
      this.totalDataFiles = totalDataFiles;
      this.totalRows = totalRows;
      this.totalDeletionFiles = totalDeletionFiles;
      this.totalDataFileRows = totalDataFileRows;
      this.totalDeletionFileRows = totalDeletionFileRows;
    }

    public long getTotalFilesSize() {
      return totalFilesSize;
    }

    public long getTotalDataFiles() {
      return totalDataFiles;
    }

    public long getTotalRows() {
      return totalRows;
    }

    public long getTotalDeletionFiles() {
      return totalDeletionFiles;
    }

    public long getTotalDataFileRows() {
      return totalDataFileRows;
    }

    public long getTotalDeletionFileRows() {
      return totalDeletionFileRows;
    }
  }

  @SuppressWarnings({"rawtypes", "unchecked"})
  private AmoroTable<?> newLanceTable(Object dataset) {
    AmoroTable table = mock(AmoroTable.class);
    when(table.format()).thenReturn(TableFormat.LANCE);
    when(table.properties()).thenReturn(new HashMap<>());
    when(table.originalTable()).thenReturn(dataset);
    return table;
  }

  private TableRuntimeMeta newRuntimeMeta(long tableId) {
    TableRuntimeMeta meta = new TableRuntimeMeta();
    meta.setTableId(tableId);
    meta.setTableConfig(new HashMap<>());
    meta.setStatusCode(OptimizingStatus.IDLE.getCode());
    meta.setGroupName("default");
    meta.setTableSummary(new TableSummary());
    return meta;
  }

  private DefaultTableRuntime createLanceRuntime(
      ServerTableIdentifier identifier, TableRuntimeMeta meta, AmoroTable<?> table) {
    DefaultTableRuntimeFactory factory = new DefaultTableRuntimeFactory();
    factory.initialize(Collections.emptyList());
    factory.withTableLoader(any -> table);
    TableRuntimeFactory.TableRuntimeCreator creator =
        factory
            .accept(identifier, Collections.emptyMap())
            .orElseThrow(() -> new IllegalStateException("Lance format should be accepted"));
    DefaultTableRuntimeStore store =
        new DefaultTableRuntimeStore(
            identifier, meta, creator.requiredStateKeys(), Collections.emptyList());
    DefaultTableRuntime runtime = (DefaultTableRuntime) creator.create(store);
    store.setTableRuntime(runtime);
    return runtime;
  }

  @Test
  public void testRuntimeFactoryAcceptsLanceFormat() {
    DefaultTableRuntimeFactory factory = new DefaultTableRuntimeFactory();
    factory.initialize(Collections.emptyList());
    ServerTableIdentifier identifier =
        ServerTableIdentifier.of(CATALOG_NAME, DATABASE, TABLE_NAME, TableFormat.LANCE);

    Optional<TableRuntimeFactory.TableRuntimeCreator> creator =
        factory.accept(identifier, Collections.emptyMap());

    Assert.assertTrue(
        "Lance format should be accepted by DefaultTableRuntimeFactory", creator.isPresent());
    // Lance requires only the default runtime states, no process factory states
    Assert.assertEquals(DefaultTableRuntime.REQUIRED_STATES, creator.get().requiredStateKeys());
  }

  @Test
  public void testLanceRuntimeCreatedOnTableAdded() {
    long tableId = TABLE_ID_GENERATOR.incrementAndGet();
    ServerTableIdentifier identifier =
        ServerTableIdentifier.of(tableId, CATALOG_NAME, DATABASE, TABLE_NAME, TableFormat.LANCE);
    FakeLanceDataset dataset =
        new FakeLanceDataset(
            new FakeLanceVersion(1L, new FakeLanceManifestSummary(0L, 0L, 0L, 0L, 0L, 0L)));
    AmoroTable<?> table = newLanceTable(dataset);
    InternalCatalog catalog = mock(InternalCatalog.class);
    doReturn(table).when(catalog).loadTable(DATABASE, TABLE_NAME);

    tableService().onTableCreated(catalog, identifier);
    try {
      TableRuntime runtime = tableService().getRuntime(tableId);
      Assert.assertNotNull("Lance table should have an in-memory table runtime", runtime);
      Assert.assertTrue(runtime instanceof DefaultTableRuntime);
    } finally {
      tableService().onTableDropped(catalog, identifier);
    }
  }

  @Test
  public void testLanceRefreshUpdatesSnapshotAndSummary() {
    long tableId = TABLE_ID_GENERATOR.incrementAndGet();
    ServerTableIdentifier identifier =
        ServerTableIdentifier.of(tableId, CATALOG_NAME, DATABASE, TABLE_NAME, TableFormat.LANCE);
    FakeLanceManifestSummary manifestSummary =
        new FakeLanceManifestSummary(1024L, 3L, 100L, 1L, 90L, 10L);
    FakeLanceDataset dataset = new FakeLanceDataset(new FakeLanceVersion(42L, manifestSummary));
    AmoroTable<?> table = newLanceTable(dataset);
    TableRuntimeMeta meta = newRuntimeMeta(tableId);
    DefaultTableRuntime runtime = createLanceRuntime(identifier, meta, table);

    try {
      // refresh() must refresh the version id without casting the dataset to MixedTable
      runtime.refresh(table);
      Assert.assertEquals(42L, runtime.getCurrentSnapshotId());

      TableService mockTableService = mock(TableService.class);
      doReturn(table).when(mockTableService).loadTable(any());
      TableRuntimeRefreshExecutor executor =
          new TableRuntimeRefreshExecutor(mockTableService, 1, 60000L, 1);
      executor.execute(runtime);
      executor.dispose();

      // table summary is updated from the Lance manifest summary: 3 data files + 1 deletion file
      Assert.assertEquals(4, meta.getTableSummary().getTotalFileCount());
      Assert.assertEquals(1024L, meta.getTableSummary().getTotalFileSize());
      Assert.assertTrue("Lance dataset should be closed after refresh", dataset.isClosed());
    } finally {
      runtime.dispose();
    }
  }

  @Test
  public void testEmptyLanceTableRefreshWritesZeroSummary() {
    long tableId = TABLE_ID_GENERATOR.incrementAndGet();
    ServerTableIdentifier identifier =
        ServerTableIdentifier.of(tableId, CATALOG_NAME, DATABASE, TABLE_NAME, TableFormat.LANCE);
    // Empty Lance table: registered in catalog but dataset not yet created
    AmoroTable<?> table = newLanceTable(null);
    TableRuntimeMeta meta = newRuntimeMeta(tableId);
    DefaultTableRuntime runtime = createLanceRuntime(identifier, meta, table);

    try {
      runtime.refresh(table);
      Assert.assertEquals(Constants.INVALID_SNAPSHOT_ID, runtime.getCurrentSnapshotId());

      TableService mockTableService = mock(TableService.class);
      doReturn(table).when(mockTableService).loadTable(any());
      TableRuntimeRefreshExecutor executor =
          new TableRuntimeRefreshExecutor(mockTableService, 1, 60000L, 1);
      executor.execute(runtime);
      executor.dispose();

      Assert.assertEquals(0, meta.getTableSummary().getTotalFileCount());
      Assert.assertEquals(0L, meta.getTableSummary().getTotalFileSize());
    } finally {
      runtime.dispose();
    }
  }

  @Test
  public void testLanceExcludedFromOptimizingAndProcesses() {
    // IcebergProcessFactory must not declare any action for Lance (no snapshot expiring, orphan
    // file cleaning, dangling delete cleaning, data expiring, etc.)
    IcebergProcessFactory processFactory = new IcebergProcessFactory();
    processFactory.open(Collections.singletonMap("probe", "true"));
    Assert.assertFalse(processFactory.supportedActions().containsKey(TableFormat.LANCE));
    Assert.assertTrue(processFactory.supportedActions().containsKey(TableFormat.ICEBERG));

    // No action coordinator derived from the process factories supports Lance
    DefaultTableRuntimeFactory factory = new DefaultTableRuntimeFactory();
    factory.initialize(Collections.singletonList(processFactory));
    Assert.assertTrue(
        factory.supportedCoordinators().stream()
            .noneMatch(coordinator -> coordinator.formatSupported(TableFormat.LANCE)));

    // The optimizing service handler must not accept Lance tables into the optimizing queue
    Assert.assertFalse(
        optimizingService().getTableRuntimeHandler().formatSupported(TableFormat.LANCE));
  }
}
