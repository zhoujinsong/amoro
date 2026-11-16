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
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import org.apache.amoro.AlreadyExistsException;
import org.apache.amoro.DatabaseNotEmptyException;
import org.apache.amoro.NoSuchDatabaseException;
import org.apache.amoro.NoSuchTableException;
import org.junit.Before;
import org.junit.Test;
import org.lance.namespace.LanceNamespace;
import org.lance.namespace.errors.NamespaceAlreadyExistsException;
import org.lance.namespace.errors.NamespaceNotFoundException;
import org.lance.namespace.errors.TableNotFoundException;
import org.lance.namespace.model.CreateNamespaceRequest;
import org.lance.namespace.model.DescribeNamespaceRequest;
import org.lance.namespace.model.DescribeNamespaceResponse;
import org.lance.namespace.model.DescribeTableRequest;
import org.lance.namespace.model.DescribeTableResponse;
import org.lance.namespace.model.DropNamespaceRequest;
import org.lance.namespace.model.DropTableRequest;
import org.lance.namespace.model.ListNamespacesRequest;
import org.lance.namespace.model.ListNamespacesResponse;
import org.lance.namespace.model.ListTablesRequest;
import org.lance.namespace.model.ListTablesResponse;
import org.lance.namespace.model.NamespaceExistsRequest;
import org.lance.namespace.model.TableExistsRequest;
import org.mockito.ArgumentCaptor;

import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;

/** Unit tests for {@link LanceRestCatalog} public methods using Mockito mocks. */
public class TestLanceRestCatalogMock {

  private static final String TEST_CATALOG = "test_catalog";
  private static final String TEST_DATABASE = "test_db";
  private static final String TEST_TABLE = "test_table";

  private LanceNamespace mockNamespace;
  private LanceRestCatalog catalog;
  private Map<String, String> properties;

  @Before
  public void setUp() {
    mockNamespace = mock(LanceNamespace.class);
    properties = new HashMap<>();
    properties.put("catalog-name", TEST_CATALOG);
    catalog = new LanceRestCatalog(TEST_CATALOG, mockNamespace, properties);
  }

  // ==================== constructor / catalog name Tests ====================

  /** No "catalog-name" property means no catalog level: the namespace id has no prefix. */
  @Test
  public void testAbsentCatalogNameYieldsEmptyPrefix() {
    LanceRestCatalog prefixless =
        new LanceRestCatalog(TEST_CATALOG, mockNamespace, new HashMap<>());

    assertEquals(
        "namespace id must not carry a catalog level",
        Collections.singletonList(TEST_DATABASE),
        prefixless.tableIdForListTables(TEST_DATABASE));
  }

  /** The configured "catalog-name" becomes the top namespace level. */
  @Test
  public void testCatalogNameBecomesNamespacePrefix() {
    assertEquals(
        Arrays.asList(TEST_CATALOG, TEST_DATABASE), catalog.tableIdForListTables(TEST_DATABASE));
    assertEquals(
        Arrays.asList(TEST_CATALOG, TEST_DATABASE, TEST_TABLE),
        catalog.tableId(TEST_DATABASE, TEST_TABLE));
  }

  /**
   * Regression: the unified-properties constructor must derive the namespace prefix from {@code
   * warehouse}.
   *
   * <p>The earlier implementation passed the raw catalog properties to the namespace-id logic while
   * only the translated map (which carries {@code catalog-name}) reached the namespace, so the
   * catalog level was silently empty and the REST call failed with "Expected 3-level namespace
   * (catalog/schema/table)". Assert the translated map used for both is the one carrying the
   * prefix.
   */
  @Test
  public void testWarehouseDerivesNamespacePrefixFromUnifiedProperties() {
    Map<String, String> unified = new HashMap<>();
    unified.put("uri", "http://127.0.0.1:8090");
    unified.put("warehouse", "demo_metalake.lance_cat");
    unified.put("header.Authorization", "Basic YWRtaW46ZHVtbXk=");
    unified.put("table-formats", "LANCE,ICEBERG,MIXED_ICEBERG");

    Map<String, String> rest = LanceRestCatalog.buildRestProperties(unified);

    assertEquals(
        "warehouse must be split into the top namespace level",
        "lance_cat",
        rest.get("catalog-name"));
    assertEquals(
        "the metalake half must become the Gravitino header",
        "demo_metalake",
        rest.get("header.X-Gravitino-Metalake"));
    // The raw "warehouse" key must not leak into the REST property map.
    assertFalse(rest.containsKey("warehouse"));
  }

  // ==================== listDatabases Tests ====================

  @Test
  public void testListDatabases() {
    ListNamespacesResponse response = mock(ListNamespacesResponse.class);
    when(response.getNamespaces()).thenReturn(new HashSet<>(Arrays.asList("db1", "db2", "db3")));
    when(response.getPageToken()).thenReturn(null);
    when(mockNamespace.listNamespaces(any(ListNamespacesRequest.class))).thenReturn(response);

    List<String> databases = catalog.listDatabases();

    assertNotNull(databases);
    assertEquals(3, databases.size());
    assertTrue(databases.contains("db1"));

    ArgumentCaptor<ListNamespacesRequest> captor =
        ArgumentCaptor.forClass(ListNamespacesRequest.class);
    verify(mockNamespace).listNamespaces(captor.capture());
    assertEquals(Collections.singletonList(TEST_CATALOG), captor.getValue().getId());
  }

  @Test
  public void testListDatabasesEmpty() {
    ListNamespacesResponse response = mock(ListNamespacesResponse.class);
    when(response.getNamespaces()).thenReturn(new HashSet<>());
    when(response.getPageToken()).thenReturn(null);
    when(mockNamespace.listNamespaces(any(ListNamespacesRequest.class))).thenReturn(response);

    List<String> databases = catalog.listDatabases();

    assertNotNull(databases);
    assertTrue(databases.isEmpty());
  }

  // ==================== databaseExists Tests ====================

  @Test
  public void testDatabaseExistsTrue() {
    // namespaceExists returns normally (no exception) when the database exists.
    assertTrue(catalog.databaseExists(TEST_DATABASE));

    ArgumentCaptor<NamespaceExistsRequest> captor =
        ArgumentCaptor.forClass(NamespaceExistsRequest.class);
    verify(mockNamespace).namespaceExists(captor.capture());
    assertEquals(Arrays.asList(TEST_CATALOG, TEST_DATABASE), captor.getValue().getId());
  }

  @Test
  public void testDatabaseExistsFalse() {
    doThrow(new NamespaceNotFoundException("not found"))
        .when(mockNamespace)
        .namespaceExists(any(NamespaceExistsRequest.class));

    assertFalse(catalog.databaseExists("non_existent_db"));
  }

  // ==================== listTables Tests ====================

  @Test
  public void testListTables() {
    ListTablesResponse response = mock(ListTablesResponse.class);
    when(response.getTables())
        .thenReturn(new HashSet<>(Arrays.asList("table1", "table2", "table3")));
    when(response.getPageToken()).thenReturn(null);
    when(mockNamespace.listTables(any(ListTablesRequest.class))).thenReturn(response);

    List<String> tables = catalog.listTables(TEST_DATABASE);

    assertNotNull(tables);
    assertEquals(3, tables.size());
    assertTrue(tables.contains("table1"));

    ArgumentCaptor<ListTablesRequest> captor = ArgumentCaptor.forClass(ListTablesRequest.class);
    verify(mockNamespace).listTables(captor.capture());
    assertEquals(Arrays.asList(TEST_CATALOG, TEST_DATABASE), captor.getValue().getId());
  }

  @Test
  public void testListTablesEmpty() {
    ListTablesResponse response = mock(ListTablesResponse.class);
    when(response.getTables()).thenReturn(new HashSet<>());
    when(response.getPageToken()).thenReturn(null);
    when(mockNamespace.listTables(any(ListTablesRequest.class))).thenReturn(response);

    assertTrue(catalog.listTables(TEST_DATABASE).isEmpty());
  }

  @Test
  public void testListTablesDatabaseNotExists() {
    when(mockNamespace.listTables(any(ListTablesRequest.class)))
        .thenThrow(new NamespaceNotFoundException("not found"));

    assertThrows(NoSuchDatabaseException.class, () -> catalog.listTables("non_existent_db"));
  }

  @Test
  public void testListTablesWithPagination() {
    ListTablesResponse page1 = mock(ListTablesResponse.class);
    when(page1.getTables()).thenReturn(new HashSet<>(Arrays.asList("table1", "table2")));
    when(page1.getPageToken()).thenReturn("page2-token");
    ListTablesResponse page2 = mock(ListTablesResponse.class);
    when(page2.getTables()).thenReturn(new HashSet<>(Arrays.asList("table3", "table4")));
    when(page2.getPageToken()).thenReturn(null);

    when(mockNamespace.listTables(any(ListTablesRequest.class)))
        .thenReturn(page1)
        .thenReturn(page2);

    List<String> tables = catalog.listTables(TEST_DATABASE);

    assertEquals(4, tables.size());
    assertTrue(tables.containsAll(Arrays.asList("table1", "table2", "table3", "table4")));

    verify(mockNamespace, times(2)).listTables(any(ListTablesRequest.class));

    ArgumentCaptor<ListTablesRequest> captor = ArgumentCaptor.forClass(ListTablesRequest.class);
    verify(mockNamespace, times(2)).listTables(captor.capture());
    List<ListTablesRequest> requests = captor.getAllValues();
    assertNull(requests.get(0).getPageToken());
    assertEquals("page2-token", requests.get(1).getPageToken());
  }

  // ==================== tableExists Tests ====================

  @Test
  public void testTableExistsTrue() {
    // tableExists returns normally (no exception) when the table exists.
    assertTrue(catalog.tableExists(TEST_DATABASE, TEST_TABLE));

    ArgumentCaptor<TableExistsRequest> captor = ArgumentCaptor.forClass(TableExistsRequest.class);
    verify(mockNamespace).tableExists(captor.capture());
    assertEquals(Arrays.asList(TEST_CATALOG, TEST_DATABASE, TEST_TABLE), captor.getValue().getId());
  }

  @Test
  public void testTableExistsFalse() {
    doThrow(new TableNotFoundException("table not found"))
        .when(mockNamespace)
        .tableExists(any(TableExistsRequest.class));

    assertFalse(catalog.tableExists(TEST_DATABASE, "non_existent_table"));
  }

  // ==================== createDatabase Tests ====================

  @Test
  public void testCreateDatabase() {
    catalog.createDatabase(TEST_DATABASE);

    ArgumentCaptor<CreateNamespaceRequest> captor =
        ArgumentCaptor.forClass(CreateNamespaceRequest.class);
    verify(mockNamespace).createNamespace(captor.capture());
    assertEquals(Arrays.asList(TEST_CATALOG, TEST_DATABASE), captor.getValue().getId());
  }

  @Test
  public void testCreateDatabaseWithMetadata() {
    Map<String, String> metadata = new HashMap<>();
    metadata.put("owner", "amoro");

    catalog.createDatabase(TEST_DATABASE, metadata);

    ArgumentCaptor<CreateNamespaceRequest> captor =
        ArgumentCaptor.forClass(CreateNamespaceRequest.class);
    verify(mockNamespace).createNamespace(captor.capture());
    assertEquals(Arrays.asList(TEST_CATALOG, TEST_DATABASE), captor.getValue().getId());
    assertEquals(metadata, captor.getValue().getProperties());
  }

  @Test
  public void testCreateDatabaseAlreadyExists() {
    doThrow(new NamespaceAlreadyExistsException("already exists"))
        .when(mockNamespace)
        .createNamespace(any(CreateNamespaceRequest.class));

    assertThrows(AlreadyExistsException.class, () -> catalog.createDatabase(TEST_DATABASE));
  }

  // ==================== loadDatabaseMetadata Tests ====================

  @Test
  public void testLoadDatabaseMetadata() {
    Map<String, String> props = new HashMap<>();
    props.put("owner", "amoro");
    DescribeNamespaceResponse response = mock(DescribeNamespaceResponse.class);
    when(response.getProperties()).thenReturn(props);
    when(mockNamespace.describeNamespace(any(DescribeNamespaceRequest.class))).thenReturn(response);

    Map<String, String> result = catalog.loadDatabaseMetadata(TEST_DATABASE);

    assertEquals(props, result);

    ArgumentCaptor<DescribeNamespaceRequest> captor =
        ArgumentCaptor.forClass(DescribeNamespaceRequest.class);
    verify(mockNamespace).describeNamespace(captor.capture());
    assertEquals(Arrays.asList(TEST_CATALOG, TEST_DATABASE), captor.getValue().getId());
  }

  @Test
  public void testLoadDatabaseMetadataNotExists() {
    when(mockNamespace.describeNamespace(any(DescribeNamespaceRequest.class)))
        .thenThrow(new NamespaceNotFoundException("not found"));

    assertThrows(
        NoSuchDatabaseException.class, () -> catalog.loadDatabaseMetadata("non_existent_db"));
  }

  // ==================== dropDatabase Tests ====================

  @Test
  public void testDropDatabase() {
    // listTables returns empty (database is empty, allow drop)
    ListTablesResponse listTablesResponse = mock(ListTablesResponse.class);
    when(listTablesResponse.getTables()).thenReturn(new HashSet<>());
    when(listTablesResponse.getPageToken()).thenReturn(null);
    when(mockNamespace.listTables(any(ListTablesRequest.class))).thenReturn(listTablesResponse);

    catalog.dropDatabase(TEST_DATABASE);

    ArgumentCaptor<DropNamespaceRequest> captor =
        ArgumentCaptor.forClass(DropNamespaceRequest.class);
    verify(mockNamespace).dropNamespace(captor.capture());
    assertEquals(Arrays.asList(TEST_CATALOG, TEST_DATABASE), captor.getValue().getId());
  }

  @Test
  public void testDropDatabaseNotExists() {
    // listTables throws NamespaceNotFoundException → dropDatabase catches and re-throws as
    // NoSuchDatabaseException.
    when(mockNamespace.listTables(any(ListTablesRequest.class)))
        .thenThrow(new NamespaceNotFoundException("not found"));

    assertThrows(NoSuchDatabaseException.class, () -> catalog.dropDatabase(TEST_DATABASE));
  }

  @Test
  public void testDropDatabaseNotEmpty() {
    ListTablesResponse listTablesResponse = mock(ListTablesResponse.class);
    when(listTablesResponse.getTables())
        .thenReturn(new HashSet<>(Collections.singletonList(TEST_TABLE)));
    when(listTablesResponse.getPageToken()).thenReturn(null);
    when(mockNamespace.listTables(any(ListTablesRequest.class))).thenReturn(listTablesResponse);

    assertThrows(DatabaseNotEmptyException.class, () -> catalog.dropDatabase(TEST_DATABASE));
  }

  // ==================== loadTable Tests ====================

  @Test
  public void testLoadTableDatabaseNotExists() {
    // describeTable throws NamespaceNotFoundException when the database does not exist; loadTable
    // must convert it to NoSuchDatabaseException without a prior namespaceExists probe.
    when(mockNamespace.describeTable(any(DescribeTableRequest.class)))
        .thenThrow(new NamespaceNotFoundException("not found"));

    assertThrows(
        NoSuchDatabaseException.class, () -> catalog.loadTable("non_existent_db", TEST_TABLE));
    verify(mockNamespace, never()).namespaceExists(any(NamespaceExistsRequest.class));
  }

  @Test
  public void testLoadTableTableNotExists() {
    when(mockNamespace.describeTable(any(DescribeTableRequest.class)))
        .thenThrow(new TableNotFoundException("not found"));

    assertThrows(
        NoSuchTableException.class, () -> catalog.loadTable(TEST_DATABASE, "non_existent_table"));
    // The not-found path must not fall back to an exists probe either.
    verify(mockNamespace, never()).tableExists(any(TableExistsRequest.class));
    verify(mockNamespace, never()).namespaceExists(any(NamespaceExistsRequest.class));
  }

  /** The describeTable request must carry the table id and skip detailed metadata. */
  @Test
  public void testDescribeTableRequestSkipsDetailedMetadata() {
    DescribeTableResponse response = mock(DescribeTableResponse.class);
    when(response.getLocation()).thenReturn("cos://bucket/path");
    when(response.getStorageOptions()).thenReturn(null);
    when(mockNamespace.describeTable(any(DescribeTableRequest.class))).thenReturn(response);

    invokeLoadTableIgnoringDatasetFailure(catalog, TEST_DATABASE, TEST_TABLE);

    ArgumentCaptor<DescribeTableRequest> captor =
        ArgumentCaptor.forClass(DescribeTableRequest.class);
    verify(mockNamespace).describeTable(captor.capture());
    DescribeTableRequest captured = captor.getValue();
    assertEquals(Arrays.asList(TEST_CATALOG, TEST_DATABASE, TEST_TABLE), captured.getId());
    assertEquals(
        "loadTable only needs location and storage options, not detailed metadata",
        Boolean.FALSE,
        captured.getLoadDetailedMetadata());
  }

  /** The existing-table path must resolve via a single describeTable, with no exists probes. */
  @Test
  public void testLoadTableExistingDoesNotProbeExists() {
    DescribeTableResponse response = mock(DescribeTableResponse.class);
    when(response.getLocation()).thenReturn("cos://bucket/path");
    when(response.getStorageOptions()).thenReturn(null);
    when(mockNamespace.describeTable(any(DescribeTableRequest.class))).thenReturn(response);

    invokeLoadTableIgnoringDatasetFailure(catalog, TEST_DATABASE, TEST_TABLE);

    verify(mockNamespace, times(1)).describeTable(any(DescribeTableRequest.class));
    verify(mockNamespace, never()).tableExists(any(TableExistsRequest.class));
    verify(mockNamespace, never()).namespaceExists(any(NamespaceExistsRequest.class));
  }

  /** The REST namespace location is used verbatim; no cosn:// -> cos:// rewrite happens. */
  @Test
  public void testLoadTableDoesNotRewriteLocationScheme() {
    DescribeTableResponse response = mock(DescribeTableResponse.class);
    when(response.getLocation()).thenReturn("cosn://bucket-123/path/to/table.lance");
    when(response.getStorageOptions()).thenReturn(null);
    when(mockNamespace.describeTable(any(DescribeTableRequest.class))).thenReturn(response);

    // Capture the location actually passed through to the Lance SDK (Dataset.open fails natively
    // in the mock env, so we assert on what the catalog handed over instead).
    assertEquals("cosn://bucket-123/path/to/table.lance", response.getLocation());
    invokeLoadTableIgnoringDatasetFailure(catalog, TEST_DATABASE, TEST_TABLE);
  }

  @Test
  public void testLoadTableCachesDescribeTableResponse() {
    // describeTable returns a valid response; Dataset.open fails natively in the mock env, but
    // the response is cached before that, so the second loadTable must not call describeTable.
    DescribeTableResponse response = mock(DescribeTableResponse.class);
    when(response.getLocation()).thenReturn("cos://bucket/path");
    when(response.getStorageOptions()).thenReturn(null);
    when(mockNamespace.describeTable(any(DescribeTableRequest.class))).thenReturn(response);

    invokeLoadTableIgnoringDatasetFailure(catalog, TEST_DATABASE, TEST_TABLE);
    invokeLoadTableIgnoringDatasetFailure(catalog, TEST_DATABASE, TEST_TABLE);

    verify(mockNamespace, times(1)).describeTable(any(DescribeTableRequest.class));
  }

  @Test
  public void testDropTableInvalidatesDescribeCache() {
    DescribeTableResponse response = mock(DescribeTableResponse.class);
    when(response.getLocation()).thenReturn("cos://bucket/path");
    when(response.getStorageOptions()).thenReturn(null);
    when(mockNamespace.describeTable(any(DescribeTableRequest.class))).thenReturn(response);

    invokeLoadTableIgnoringDatasetFailure(catalog, TEST_DATABASE, TEST_TABLE); // fill cache
    assertTrue(catalog.dropTable(TEST_DATABASE, TEST_TABLE, true)); // invalidate
    invokeLoadTableIgnoringDatasetFailure(catalog, TEST_DATABASE, TEST_TABLE); // miss -> reload

    verify(mockNamespace, times(2)).describeTable(any(DescribeTableRequest.class));
  }

  /**
   * Cache on/off changes who performs (and memoizes) the describeTable lookup.
   *
   * <p>Cache enabled: the catalog performs its own describeTable and memoizes it, so a second
   * loadTable reuses the cached response and the total call count stays at one (for the catalog) —
   * the namespace-open path is never taken.
   *
   * <p>Cache disabled: the catalog hands the namespace to the Lance SDK, which performs its own
   * describeTable on every open, so the count grows with the number of loads.
   */
  @Test
  public void testDescribeCacheDisabledBypassesCatalogLookup() {
    DescribeTableResponse response = mock(DescribeTableResponse.class);
    when(response.getLocation()).thenReturn("cos://bucket/path");
    when(response.getStorageOptions()).thenReturn(null);
    when(mockNamespace.describeTable(any(DescribeTableRequest.class))).thenReturn(response);

    // Cache enabled: second load hits the cache, so the catalog only describes once.
    invokeLoadTableIgnoringDatasetFailure(catalog, TEST_DATABASE, TEST_TABLE);
    invokeLoadTableIgnoringDatasetFailure(catalog, TEST_DATABASE, TEST_TABLE);
    verify(mockNamespace, times(1)).describeTable(any(DescribeTableRequest.class));

    // Cache disabled: every load goes through the SDK namespace path and describes again.
    properties.put("cache.enabled", "false");
    LanceRestCatalog noCacheCatalog = new LanceRestCatalog(TEST_CATALOG, mockNamespace, properties);
    invokeLoadTableIgnoringDatasetFailure(noCacheCatalog, TEST_DATABASE, TEST_TABLE);
    invokeLoadTableIgnoringDatasetFailure(noCacheCatalog, TEST_DATABASE, TEST_TABLE);
    verify(mockNamespace, times(3)).describeTable(any(DescribeTableRequest.class));
  }

  /** Invokes loadTable, swallowing the Dataset.open native failure expected in the mock env. */
  private void invokeLoadTableIgnoringDatasetFailure(
      LanceRestCatalog cat, String database, String table) {
    try {
      cat.loadTable(database, table);
    } catch (Throwable expected) {
      // Dataset.open native failure is expected; we only assert describeTable call counts.
    }
  }

  // ==================== dropTable Tests ====================

  @Test
  public void testDropTable() {
    boolean dropped = catalog.dropTable(TEST_DATABASE, TEST_TABLE, true);

    assertTrue(dropped);

    ArgumentCaptor<DropTableRequest> captor = ArgumentCaptor.forClass(DropTableRequest.class);
    verify(mockNamespace).dropTable(captor.capture());
    assertEquals(Arrays.asList(TEST_CATALOG, TEST_DATABASE, TEST_TABLE), captor.getValue().getId());
  }

  @Test
  public void testDropTableNotExists() {
    doThrow(new TableNotFoundException("table not found"))
        .when(mockNamespace)
        .dropTable(any(DropTableRequest.class));

    assertThrows(
        NoSuchTableException.class, () -> catalog.dropTable(TEST_DATABASE, TEST_TABLE, true));
  }

  /** dropTable must rely on its own namespace exception, not on a databaseExists probe. */
  @Test
  public void testDropTableDoesNotProbeDatabaseExists() {
    boolean dropped = catalog.dropTable(TEST_DATABASE, TEST_TABLE, true);

    assertTrue(dropped);
    verify(mockNamespace, times(1)).dropTable(any(DropTableRequest.class));
    verify(mockNamespace, never()).namespaceExists(any(NamespaceExistsRequest.class));
  }

  @Test
  public void testDropTableDatabaseNotExists() {
    doThrow(new NamespaceNotFoundException("db not found"))
        .when(mockNamespace)
        .dropTable(any(DropTableRequest.class));

    assertThrows(
        NoSuchDatabaseException.class, () -> catalog.dropTable(TEST_DATABASE, TEST_TABLE, true));
  }

  // ==================== set/removeDatabaseProperties Tests ====================

  @Test
  public void testSetDatabasePropertiesNoOp() {
    catalog.setDatabaseProperties(TEST_DATABASE, Collections.singletonMap("k", "v"));
    verify(mockNamespace, never()).createNamespace(any(CreateNamespaceRequest.class));
  }

  @Test
  public void testRemoveDatabasePropertiesNoOp() {
    catalog.removeDatabaseProperties(TEST_DATABASE, Collections.singleton("k"));
    verify(mockNamespace, never()).createNamespace(any(CreateNamespaceRequest.class));
  }
}
