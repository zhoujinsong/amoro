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

package org.apache.amoro.formats.lance;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;

import org.apache.amoro.AmoroTable;
import org.apache.amoro.properties.CatalogMetaProperties;
import org.apache.amoro.table.descriptor.PartitionFileBaseInfo;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.BigIntVector;
import org.apache.arrow.vector.VarCharVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.ipc.ArrowReader;
import org.apache.arrow.vector.ipc.ArrowStreamReader;
import org.apache.arrow.vector.ipc.ArrowStreamWriter;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.Schema;
import org.junit.After;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.lance.Dataset;
import org.lance.WriteParams;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.channels.Channels;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Integration tests for {@link LanceDirectoryV1Catalog} using a real dir namespace + local
 * filesystem.
 *
 * <p>Verifies the listTables pagination fix end-to-end under a real directory namespace.
 * Complements {@link TestLanceHiveCatalogIT} (HMS environment) by using the local filesystem,
 * requiring no HMS.
 */
public class TestLanceDirectoryV1CatalogIT {

  private static final Logger LOG = LoggerFactory.getLogger(TestLanceDirectoryV1CatalogIT.class);

  private static final Schema ARROW_SCHEMA =
      new Schema(
          Arrays.asList(
              Field.nullable("id", new ArrowType.Int(64, true)),
              Field.nullable("name", ArrowType.Utf8.INSTANCE)));

  @Rule public TemporaryFolder tempFolder = new TemporaryFolder();

  private LanceDirectoryV1Catalog catalog;
  private BufferAllocator allocator;
  private String rootLocation;

  @Before
  public void setUp() throws IOException {
    allocator = new RootAllocator(Long.MAX_VALUE);
    rootLocation = tempFolder.newFolder("lance_dir_root").getAbsolutePath();

    // The V1 catalog builds its own dir namespace from the unified catalog properties, where the
    // warehouse key carries the root directory.
    Map<String, String> properties = new HashMap<>();
    properties.put(CatalogMetaProperties.KEY_WAREHOUSE, rootLocation);
    catalog = new LanceDirectoryV1Catalog("test_dir_catalog", properties);

    LOG.info("Directory catalog setup complete. root={}", rootLocation);
  }

  @After
  public void tearDown() {
    if (allocator != null) {
      allocator.close();
    }
  }

  /** Create a lance dataset under the root directory (for listTables verification). */
  private void createDataset(String tableName) {
    String location = rootLocation + "/" + tableName + ".lance";
    Dataset.write()
        .allocator(allocator)
        .uri(location)
        .schema(ARROW_SCHEMA)
        .mode(WriteParams.WriteMode.CREATE)
        .execute();
  }

  /** Create a lance dataset that actually carries one row, so it has a data file. */
  private void createDatasetWithData(String tableName) throws IOException {
    String location = rootLocation + "/" + tableName + ".lance";
    try (VectorSchemaRoot root = VectorSchemaRoot.create(ARROW_SCHEMA, allocator)) {
      BigIntVector idVector = (BigIntVector) root.getVector("id");
      VarCharVector nameVector = (VarCharVector) root.getVector("name");
      idVector.allocateNew(1);
      idVector.setSafe(0, 1L);
      nameVector.allocateNew();
      nameVector.setSafe(0, "row".getBytes(StandardCharsets.UTF_8));
      root.setRowCount(1);

      Dataset dataset =
          Dataset.write()
              .allocator(allocator)
              .uri(location)
              .reader(vectorSchemaRootToArrowReader(root, allocator))
              .mode(WriteParams.WriteMode.CREATE)
              .execute();
      dataset.close();
    }
  }

  private ArrowReader vectorSchemaRootToArrowReader(VectorSchemaRoot root, BufferAllocator alloc)
      throws IOException {
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    try (ArrowStreamWriter writer = new ArrowStreamWriter(root, null, Channels.newChannel(out))) {
      writer.start();
      writer.writeBatch();
      writer.end();
    }
    return new ArrowStreamReader(new ByteArrayInputStream(out.toByteArray()), alloc);
  }

  // ==================== listTables Tests ====================

  @Test
  public void testListTablesEmpty() {
    List<String> tables = catalog.listTables("default");
    assertNotNull(tables);
    assertTrue("empty directory should return an empty table list", tables.isEmpty());
  }

  @Test
  public void testListTablesAfterCreate() {
    createDataset("dir_table_1");
    createDataset("dir_table_2");

    List<String> tables = catalog.listTables("default");
    assertEquals("should list 2 tables", 2, tables.size());
  }

  @Test
  public void testListTablesMoreThan100() {
    int tableCount = 110;
    for (int i = 0; i < tableCount; i++) {
      createDataset("dir_table_" + i);
    }

    List<String> tables = catalog.listTables("default");
    assertEquals(
        "pagination fix should list all " + tableCount + " tables", tableCount, tables.size());
  }

  // ==================== listDatabases / databaseExists Tests ====================

  @Test
  public void testListDatabases() {
    List<String> dbs = catalog.listDatabases();
    assertEquals("directory catalog only supports the default database", 1, dbs.size());
    assertEquals("default", dbs.get(0));
  }

  @Test
  public void testDatabaseExists() {
    assertTrue("default database should exist", catalog.databaseExists("default"));
    assertFalse("non-default database should not exist", catalog.databaseExists("other_db"));
  }

  // ==================== loadTable Tests ====================

  /** The base loadTable must expose real dataset metadata instead of an empty property map. */
  @Test
  public void testLoadTableExposesDatasetMetadata() {
    createDataset("meta_table");

    AmoroTable<?> table = catalog.loadTable("default", "meta_table");

    assertNotNull(table);
    assertNotNull("table properties should never be null", table.properties());
    assertFalse(
        "base loadTable must merge dataset metadata rather than return an empty map",
        table.properties().isEmpty());
  }

  // ==================== file path resolution Tests ====================

  /**
   * Data files are recorded in the manifest as bare file names but live under {@code
   * <dataset>/data/}, while deletion files already carry their {@code _deletions/} prefix. Both
   * must be resolved against {@code Dataset.uri()} into an absolute path with the right directory
   * level.
   */
  @Test
  public void testTableFilesExposeAbsolutePaths() throws IOException {
    createDatasetWithData("files_table");

    AmoroTable<?> table = catalog.loadTable("default", "files_table");
    LanceTableDescriptor descriptor = new LanceTableDescriptor();
    List<PartitionFileBaseInfo> files = descriptor.getTableFiles(table, null, null);

    assertFalse("dataset with a row should report at least one file", files.isEmpty());
    for (PartitionFileBaseInfo file : files) {
      String path = file.getPath();
      assertNotNull(path);
      assertTrue(
          "file path must be absolute (resolved against the dataset URI), actual: " + path,
          path.startsWith(rootLocation));
      assertFalse(
          "file path must not stay dataset-relative, actual: " + path, path.startsWith("data/"));
      if ("DATA_FILE".equals(file.getFileType())) {
        // Data files live under <dataset>/data/, while the manifest records bare file names.
        assertTrue(
            "data file path must include the data/ level, actual: " + path,
            path.contains("/data/"));
      }
    }
  }

  /** Snapshot detail must resolve file paths the same way. */
  @Test
  public void testSnapshotDetailExposesAbsolutePaths() throws IOException {
    createDatasetWithData("snapshot_table");

    AmoroTable<?> table = catalog.loadTable("default", "snapshot_table");
    String snapshotId = table.currentSnapshot().id();

    LanceTableDescriptor descriptor = new LanceTableDescriptor();
    List<PartitionFileBaseInfo> files = descriptor.getSnapshotDetail(table, snapshotId, null);

    assertFalse("snapshot should report at least one file", files.isEmpty());
    for (PartitionFileBaseInfo file : files) {
      assertTrue(
          "snapshot file path must be absolute, actual: " + file.getPath(),
          file.getPath().startsWith(rootLocation));
    }
  }
}
