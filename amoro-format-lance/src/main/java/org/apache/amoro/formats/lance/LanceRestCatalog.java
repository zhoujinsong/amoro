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

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import org.apache.amoro.AlreadyExistsException;
import org.apache.amoro.AmoroTable;
import org.apache.amoro.DatabaseNotEmptyException;
import org.apache.amoro.NoSuchDatabaseException;
import org.apache.amoro.properties.CatalogMetaProperties;
import org.apache.amoro.shade.guava32.com.google.common.collect.Maps;
import org.apache.amoro.table.TableIdentifier;
import org.apache.amoro.utils.PropertyUtil;
import org.apache.arrow.memory.RootAllocator;
import org.apache.commons.lang3.StringUtils;
import org.lance.Dataset;
import org.lance.ReadOptions;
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
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;

/**
 * Lance catalog backed by a REST namespace. Object ids are three-level: {@code [catalog]} for
 * listing databases, {@code [catalog, database]} for a database and {@code [catalog, database,
 * table]} for a table. The catalog level is optional and comes from the {@code catalog-name}
 * property.
 */
public class LanceRestCatalog extends AbstractLanceCatalog {
  private static final Logger LOG = LoggerFactory.getLogger(LanceRestCatalog.class);

  private static final String URI_PROPERTY = "uri";

  /**
   * Optional catalog name prepended to the REST namespace id, mapping Amoro's database/table onto
   * the service's schema/table levels (catalog/schema/table hierarchy). Empty when the service has
   * no catalog level.
   */
  private static final String CATALOG_PROPERTY = "catalog-name";

  /** Prefix for Lance-only catalog properties; stripped before reaching the Lance namespace. */
  private static final String LANCE_PROPERTY_PREFIX = "lance.";

  /** HTTP header prefix (Iceberg REST convention) reused for the Lance REST client. */
  private static final String HEADER_PROPERTY_PREFIX = "header.";

  /** Gravitino metalake header. Carries the metalake parsed from {@code warehouse}. */
  private static final String GRAVITINO_METALAKE_HEADER =
      HEADER_PROPERTY_PREFIX + "X-Gravitino-Metalake";

  /** Default Iceberg→Lance endpoint token rewrite used when {@code lance.uri} is absent. */
  private static final String ICEBERG_ENDPOINT_TOKEN = "9001/iceberg";

  private static final String LANCE_ENDPOINT_TOKEN = "9002/lance";

  private static final String ICEBERG_PATH_SUFFIX = "/iceberg";
  private static final String LANCE_PATH_SUFFIX = "/lance";

  private static final String CACHE_ENABLED = "cache.enabled";
  private static final boolean CACHE_ENABLED_DEFAULT = true;

  private static final String CACHE_DESCRIBE_TTL_MIN = "cache.describe-ttl-min";

  private static final String CACHE_DESCRIBE_MAX_SIZE = "cache.describe-max-size";

  private static final long CACHE_DESCRIBE_TTL_MIN_DEFAULT = 10L;

  private static final long CACHE_DESCRIBE_MAX_SIZE_DEFAULT = 10_000L;

  private final LanceNamespace restNamespace;

  private final boolean cacheEnabled;

  private final Cache<String, DescribeTableResponse> describeTableCache;

  private final Map<String, String> properties;

  /** Remote REST catalog name used as the top namespace level; empty when the service has none. */
  private final List<String> catalogPrefix;

  /**
   * Creates a catalog from unified catalog properties.
   *
   * <p>The properties are translated once by {@link #buildRestProperties(Map)}; the same translated
   * map then backs both the namespace and the namespace id prefix, so the catalog level derived
   * from {@code warehouse} is never lost.
   */
  public LanceRestCatalog(String catalogName, Map<String, String> catalogProperties) {
    this(catalogName, buildRestProperties(catalogProperties), null);
  }

  /**
   * Creates a catalog over an externally provided REST namespace.
   *
   * <p>Intended for tests that inject a mocked namespace; the property map is expected to be in
   * REST form (i.e. {@code catalog-name} rather than {@code warehouse}).
   */
  public LanceRestCatalog(
      String catalogName, LanceNamespace restNamespace, Map<String, String> restProperties) {
    this(catalogName, restProperties, restNamespace);
  }

  private LanceRestCatalog(
      String catalogName, Map<String, String> restProperties, LanceNamespace restNamespace) {
    super(catalogName, restNamespace != null ? restNamespace : connectNamespace(restProperties));
    this.restNamespace = this.namespace;
    this.properties = restProperties;
    this.catalogPrefix = catalogPrefix(restProperties);
    this.cacheEnabled =
        PropertyUtil.propertyAsBoolean(properties, CACHE_ENABLED, CACHE_ENABLED_DEFAULT);
    long ttlMin =
        PropertyUtil.propertyAsLong(
            properties, CACHE_DESCRIBE_TTL_MIN, CACHE_DESCRIBE_TTL_MIN_DEFAULT);
    long maxSize =
        PropertyUtil.propertyAsLong(
            properties, CACHE_DESCRIBE_MAX_SIZE, CACHE_DESCRIBE_MAX_SIZE_DEFAULT);
    this.describeTableCache =
        Caffeine.newBuilder()
            .expireAfterWrite(ttlMin, TimeUnit.MINUTES)
            .maximumSize(maxSize)
            .build();
    LOG.info(
        "Initialized LanceRestCatalog, catalogName={}, namespacePrefix={}, "
            + "describeTableCache enabled={} ttlMin={} maxSize={}",
        catalogName,
        catalogPrefix,
        cacheEnabled,
        ttlMin,
        maxSize);
  }

  /** Connects the REST namespace from already-translated REST properties. */
  private static LanceNamespace connectNamespace(Map<String, String> restProperties) {
    return LanceNamespace.connect("rest", restProperties, new RootAllocator(Long.MAX_VALUE));
  }

  /**
   * Translates unified catalog properties into the property map handed to the Lance REST namespace,
   * fully isolated from Iceberg:
   *
   * <ol>
   *   <li>every {@code lance.<key>} entry is stripped of the {@code lance.} prefix (so {@code
   *       lance.uri} -> {@code uri}); these always win over derived values;
   *   <li>catalog-level {@code header.*} (e.g. {@code header.Authorization}) is inherited as the
   *       Lance REST client headers (auth reuse);
   *   <li>{@code warehouse = <metalake>.<catalog>} is reused: the metalake becomes the {@code
   *       header.X-Gravitino-Metalake} header and the catalog becomes the top-level namespace name
   *       ({@code catalog-name});
   *   <li>if no {@code uri} was provided via {@code lance.uri}, it is derived from the shared
   *       {@code uri} by rewriting the endpoint token (default {@code 9001/iceberg} -> {@code
   *       9002/lance}).
   * </ol>
   */
  static Map<String, String> buildRestProperties(Map<String, String> properties) {
    Map<String, String> out = new HashMap<>();
    if (properties == null) {
      return out;
    }
    properties.forEach(
        (k, v) -> {
          if (k != null && k.startsWith(LANCE_PROPERTY_PREFIX)) {
            out.put(k.substring(LANCE_PROPERTY_PREFIX.length()), v);
          }
        });
    properties.forEach(
        (k, v) -> {
          if (k != null && k.startsWith(HEADER_PROPERTY_PREFIX)) {
            out.putIfAbsent(k, v);
          }
        });
    String warehouse = properties.get(CatalogMetaProperties.KEY_WAREHOUSE);
    if (StringUtils.isNotBlank(warehouse)) {
      int idx = warehouse.indexOf('.');
      if (idx > 0) {
        String metalake = warehouse.substring(0, idx);
        String catalog = warehouse.substring(idx + 1);
        if (StringUtils.isNotBlank(metalake)) {
          out.putIfAbsent(GRAVITINO_METALAKE_HEADER, metalake);
        }
        if (StringUtils.isNotBlank(catalog)) {
          out.putIfAbsent(CATALOG_PROPERTY, catalog);
        }
      } else {
        out.putIfAbsent(CATALOG_PROPERTY, warehouse);
      }
    }
    if (StringUtils.isBlank(out.get(URI_PROPERTY))) {
      String sharedUri = properties.get(URI_PROPERTY);
      if (StringUtils.isNotBlank(sharedUri)) {
        out.put(URI_PROPERTY, stripTrailingSlash(deriveLanceUri(sharedUri)));
      }
    } else {
      out.put(URI_PROPERTY, stripTrailingSlash(out.get(URI_PROPERTY)));
    }
    return out;
  }

  /**
   * Removes trailing {@code /} characters so the Rust SDK's {@code uri + "/v1/..."} join is clean.
   */
  private static String stripTrailingSlash(String uri) {
    if (uri == null) {
      return null;
    }
    while (uri.endsWith("/")) {
      uri = uri.substring(0, uri.length() - 1);
    }
    return uri;
  }

  /**
   * Derives the Lance REST endpoint from the Iceberg REST endpoint. The primary rule rewrites the
   * documented Gravitino/TCLake token {@code 9001/iceberg} -> {@code 9002/lance}; otherwise the
   * trailing {@code /iceberg} path segment is rewritten to {@code /lance}. When neither matches the
   * input is returned unchanged (configure {@code lance.uri} explicitly in that case).
   */
  static String deriveLanceUri(String sharedUri) {
    if (StringUtils.isBlank(sharedUri)) {
      return sharedUri;
    }
    String rewritten = sharedUri.replace(ICEBERG_ENDPOINT_TOKEN, LANCE_ENDPOINT_TOKEN);
    if (!rewritten.equals(sharedUri)) {
      return rewritten;
    }
    if (sharedUri.endsWith(ICEBERG_PATH_SUFFIX)) {
      return sharedUri.substring(0, sharedUri.length() - ICEBERG_PATH_SUFFIX.length())
          + LANCE_PATH_SUFFIX;
    }
    return sharedUri;
  }

  private static List<String> catalogPrefix(Map<String, String> catalogProperties) {
    String catalog = catalogProperties.get(CATALOG_PROPERTY);
    return catalog == null || catalog.isEmpty()
        ? Collections.emptyList()
        : Collections.singletonList(catalog);
  }

  @Override
  protected List<String> tableId(String database, String table) {
    return concat(catalogPrefix, database, table);
  }

  @Override
  protected List<String> tableIdForListTables(String database) {
    return concat(catalogPrefix, database);
  }

  private static List<String> concat(List<String> prefix, String... parts) {
    List<String> id = new ArrayList<>(prefix);
    Collections.addAll(id, parts);
    return id;
  }

  @Override
  public List<String> listTables(String database) {
    Set<String> tables = new LinkedHashSet<>();
    String pageToken = null;
    try {
      do {
        ListTablesRequest request = new ListTablesRequest().id(tableIdForListTables(database));
        if (pageToken != null) {
          request.setPageToken(pageToken);
        }
        request.setLimit(LanceProperties.DEFAULT_PAGE_SIZE);
        ListTablesResponse response = restNamespace.listTables(request);
        if (response == null) {
          break;
        }
        if (response.getTables() != null) {
          tables.addAll(response.getTables());
        }
        pageToken = response.getPageToken();
      } while (StringUtils.isNotEmpty(pageToken));
      return new ArrayList<>(tables);
    } catch (NamespaceNotFoundException e) {
      throw new NoSuchDatabaseException("Database does not exist: " + database);
    }
  }

  /** Lists the schemas under the catalog, following the REST pageToken until it is empty. */
  @Override
  public List<String> listDatabases() {
    Set<String> databases = new LinkedHashSet<>();
    String pageToken = null;
    do {
      ListNamespacesRequest request = new ListNamespacesRequest().id(catalogPrefix);
      if (pageToken != null) {
        request.setPageToken(pageToken);
      }
      request.setLimit(LanceProperties.DEFAULT_PAGE_SIZE);
      ListNamespacesResponse response = restNamespace.listNamespaces(request);
      if (response == null) {
        break;
      }
      if (response.getNamespaces() != null) {
        databases.addAll(response.getNamespaces());
      }
      pageToken = response.getPageToken();
    } while (StringUtils.isNotEmpty(pageToken));
    return new ArrayList<>(databases);
  }

  @Override
  public boolean databaseExists(String database) {
    try {
      restNamespace.namespaceExists(
          new NamespaceExistsRequest().id(concat(catalogPrefix, database)));
      return true;
    } catch (NamespaceNotFoundException e) {
      return false;
    }
  }

  @Override
  public void createDatabase(String database) {
    try {
      restNamespace.createNamespace(
          new CreateNamespaceRequest().id(concat(catalogPrefix, database)));
    } catch (NamespaceAlreadyExistsException e) {
      throw new AlreadyExistsException("Database already exists: " + database, e);
    }
  }

  @Override
  public void createDatabase(String database, Map<String, String> metadata) {
    try {
      restNamespace.createNamespace(
          new CreateNamespaceRequest().id(concat(catalogPrefix, database)).properties(metadata));
    } catch (NamespaceAlreadyExistsException e) {
      throw new AlreadyExistsException("Database already exists: " + database, e);
    }
  }

  @Override
  public Map<String, String> loadDatabaseMetadata(String database) {
    try {
      DescribeNamespaceResponse response =
          restNamespace.describeNamespace(
              new DescribeNamespaceRequest().id(concat(catalogPrefix, database)));
      return response.getProperties();
    } catch (NamespaceNotFoundException e) {
      throw databaseNotFound(database);
    }
  }

  @Override
  public void dropDatabase(String database) {
    if (!listTables(database).isEmpty()) {
      throw new DatabaseNotEmptyException("Cannot drop non-empty database: " + database);
    }
    try {
      restNamespace.dropNamespace(new DropNamespaceRequest().id(concat(catalogPrefix, database)));
    } catch (NamespaceNotFoundException e) {
      throw databaseNotFound(database);
    }
  }

  @Override
  public void setDatabaseProperties(String database, Map<String, String> properties)
      throws NoSuchDatabaseException {
    LOG.warn("setDatabaseProperties not yet implemented: {}", properties);
  }

  @Override
  public void removeDatabaseProperties(String database, Set<String> properties)
      throws NoSuchDatabaseException {
    LOG.warn("removeDatabaseProperties not yet implemented: {}", properties);
  }

  @Override
  public AmoroTable<?> loadTable(String database, String table) {
    TableIdentifier tableIdentifier = TableIdentifier.of(catalogName, database, table);

    if (!cacheEnabled) {
      return loadTableFromNamespace(database, table, tableIdentifier);
    }

    DescribeTableResponse response =
        describeTableCache.get(
            database + "." + table,
            k -> doDescribeTable(tableId(database, table), database, table));

    return loadTableByLocation(database, table, tableIdentifier, response);
  }

  /** Opens the dataset through the namespace client, like the base implementation. */
  private AmoroTable<?> loadTableFromNamespace(
      String database, String table, TableIdentifier tableIdentifier) {
    Dataset dataset;
    try {
      dataset =
          Dataset.open().namespaceClient(restNamespace).tableId(tableId(database, table)).build();
    } catch (TableNotFoundException e) {
      throw tableNotFound(database, table);
    } catch (NamespaceNotFoundException e) {
      throw databaseNotFound(database);
    }
    return new LanceTable(tableIdentifier, dataset, mergeDatasetMetadata(dataset));
  }

  /** Opens the dataset by the location reported by {@code describeTable}. */
  private AmoroTable<?> loadTableByLocation(
      String database,
      String table,
      TableIdentifier tableIdentifier,
      DescribeTableResponse response) {
    String lanceLocation = response.getLocation();
    if (lanceLocation == null || lanceLocation.isEmpty()) {
      throw new IllegalArgumentException(
          "Failed to get table location for " + database + "." + table);
    }

    Map<String, String> storageOptions = LanceProperties.extractCatalogStorageOptions(properties);
    if (response.getStorageOptions() != null) {
      storageOptions.putAll(response.getStorageOptions());
    }
    ReadOptions readOptions = new ReadOptions.Builder().setStorageOptions(storageOptions).build();

    Dataset dataset;
    try {
      dataset = Dataset.open().uri(lanceLocation).readOptions(readOptions).build();
    } catch (Exception e) {
      String msg = e.getMessage() == null ? "" : e.getMessage().toLowerCase();
      if (msg.contains("was not found")) {
        LOG.info(
            "Table {}.{} is registered but dataset not yet created at {}, returning empty table",
            database,
            table,
            lanceLocation);
        Map<String, String> emptyProperties = Maps.newHashMap();
        emptyProperties.put(LanceProperties.TABLE_LOCATION, lanceLocation);
        emptyProperties.put(LanceProperties.TABLE_EMPTY, "true");
        return new LanceTable(tableIdentifier, null, emptyProperties);
      }
      throw e;
    }

    return new LanceTable(tableIdentifier, dataset, mergeDatasetMetadata(dataset));
  }

  @Override
  public boolean dropTable(String database, String table, boolean purge) {
    DropTableRequest request = new DropTableRequest().id(tableId(database, table));
    try {
      restNamespace.dropTable(request);
    } catch (TableNotFoundException e) {
      throw tableNotFound(database, table);
    } catch (NamespaceNotFoundException e) {
      throw databaseNotFound(database);
    }
    describeTableCache.invalidate(database + "." + table);
    return true;
  }

  /**
   * Describes a table, translating the namespace failures into Amoro exceptions.
   *
   * <p>Detailed metadata is not requested: {@code loadTable} only needs the location and storage
   * options, so asking for the full metadata would add unnecessary payload.
   */
  private DescribeTableResponse doDescribeTable(
      List<String> tableId, String database, String table) {
    DescribeTableRequest request =
        new DescribeTableRequest().id(tableId).loadDetailedMetadata(false);
    try {
      return restNamespace.describeTable(request);
    } catch (TableNotFoundException e) {
      throw tableNotFound(database, table);
    } catch (NamespaceNotFoundException e) {
      throw databaseNotFound(database);
    }
  }
}
