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

package org.apache.amoro.spark;

import static org.apache.iceberg.CatalogUtil.ICEBERG_CATALOG_TYPE;

import org.apache.amoro.Constants;
import org.apache.amoro.FormatCatalogFactory;
import org.apache.amoro.TableFormat;
import org.apache.amoro.UnifiedCatalog;
import org.apache.amoro.UnifiedCatalogLoader;
import org.apache.amoro.client.AmsThriftUrl;
import org.apache.amoro.properties.CatalogMetaProperties;
import org.apache.amoro.shade.guava32.com.google.common.base.Preconditions;
import org.apache.amoro.shade.guava32.com.google.common.collect.ImmutableMap;
import org.apache.amoro.shade.guava32.com.google.common.collect.Maps;
import org.apache.amoro.table.TableIdentifier;
import org.apache.amoro.table.TableMetaStore;
import org.apache.amoro.utils.CatalogUtil;
import org.apache.amoro.utils.MixedFormatCatalogUtil;
import org.apache.commons.lang3.StringUtils;
import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.spark.SparkUtil;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.catalyst.analysis.NoSuchNamespaceException;
import org.apache.spark.sql.catalyst.analysis.NoSuchProcedureException;
import org.apache.spark.sql.catalyst.analysis.NoSuchTableException;
import org.apache.spark.sql.catalyst.analysis.TableAlreadyExistsException;
import org.apache.spark.sql.connector.catalog.CatalogManager;
import org.apache.spark.sql.connector.catalog.Identifier;
import org.apache.spark.sql.connector.catalog.NamespaceChange;
import org.apache.spark.sql.connector.catalog.SupportsNamespaces;
import org.apache.spark.sql.connector.catalog.Table;
import org.apache.spark.sql.connector.catalog.TableCatalog;
import org.apache.spark.sql.connector.catalog.TableChange;
import org.apache.spark.sql.connector.expressions.Transform;
import org.apache.spark.sql.connector.iceberg.catalog.Procedure;
import org.apache.spark.sql.connector.iceberg.catalog.ProcedureCatalog;
import org.apache.spark.sql.types.StructType;
import org.apache.spark.sql.util.CaseInsensitiveStringMap;
import org.apache.spark.util.Utils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.lang.reflect.InvocationTargetException;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.ServiceLoader;

/** Unified catalog implement for spark engine. */
public class SparkUnifiedCatalogBase implements TableCatalog, SupportsNamespaces, ProcedureCatalog {

  private static final Logger LOG = LoggerFactory.getLogger(SparkUnifiedCatalogBase.class);

  public static final String CATALOG_REGISTER_NAME = "register-name";
  public static final String SPARK_HIVE_STORED_AS = "hive.stored-as";
  private static final Map<TableFormat, String> defaultTableCatalogImplMap =
      ImmutableMap.<TableFormat, String>builder()
          .put(TableFormat.ICEBERG, "org.apache.iceberg.spark.SparkCatalog")
          .put(TableFormat.HIVE_V2, "org.apache.kyuubi.spark.connector.hive.HiveTableCatalog")
          .put(TableFormat.MIXED_HIVE, "org.apache.amoro.spark.MixedFormatSparkCatalog")
          .put(TableFormat.MIXED_ICEBERG, "org.apache.amoro.spark.MixedFormatSparkCatalog")
          .put(TableFormat.PAIMON, "org.apache.paimon.spark.SparkCatalog")
          // Offline default only. Override with catalog property tci.spark-catalog-impl for DLC
          // or other engines. Amoro does not compile against spark-tci-stream.
          .put(TableFormat.TCI, "com.tencent.cloud.tci_stream.spark.SparkCatalog")
          .build();

  private static final String[] DEFAULT_NAMESPACE = new String[] {"default"};

  private UnifiedCatalog unifiedCatalog;
  private String name;
  private final Map<TableFormat, SparkTableFormat> tableFormats = Maps.newConcurrentMap();
  private final Map<TableFormat, TableCatalog> tableCatalogs = Maps.newConcurrentMap();

  @Override
  public void initialize(String name, CaseInsensitiveStringMap options) {
    this.name = name;
    Map<String, String> properties = Maps.newHashMap(options);
    String uri = options.get(SparkUnifiedCatalogProperties.URI);
    properties.remove(SparkUnifiedCatalogProperties.URI);
    if (StringUtils.isNotEmpty(uri)) {
      AmsThriftUrl catalogUri = AmsThriftUrl.parse(uri, Constants.THRIFT_TABLE_SERVICE_NAME);
      String registerCatalogName = catalogUri.catalogName();

      if (StringUtils.isBlank(registerCatalogName)) {
        registerCatalogName = name;
        if (CatalogManager.SESSION_CATALOG_NAME().equalsIgnoreCase(registerCatalogName)) {
          LOG.warn(
              "Catalog name does not exist in catalog uri, using spark catalog as registered catalog name, but "
                  + "current name "
                  + registerCatalogName
                  + " is spark session catalog name.");
        }
      }

      this.unifiedCatalog =
          UnifiedCatalogLoader.loadUnifiedCatalog(
              catalogUri.serverUrl(), registerCatalogName, properties);
    } else {
      String metastoreType = properties.get(ICEBERG_CATALOG_TYPE);
      Preconditions.checkArgument(
          StringUtils.isNotEmpty(metastoreType),
          "Lack required property: type when initializing unified spark catalog");
      Configuration localConfiguration =
          SparkUtil.hadoopConfCatalogOverrides(SparkSession.active(), name);
      TableMetaStore tableMetaStore =
          TableMetaStore.builder().withConfiguration(localConfiguration).build();
      this.unifiedCatalog =
          UnifiedCatalogLoader.loadUnifiedCatalog(name, metastoreType, properties, tableMetaStore);
    }
    ServiceLoader<SparkTableFormat> sparkTableFormats = ServiceLoader.load(SparkTableFormat.class);
    for (SparkTableFormat format : sparkTableFormats) {
      tableFormats.put(format.format(), format);
    }
  }

  @Override
  public String name() {
    return name;
  }

  private String namespaceToDatabase(String[] namespace) {
    if (namespace.length == 0) {
      return defaultNamespace()[0];
    }
    Preconditions.checkArgument(namespace.length == 1, "only support namespace with 1 level.");
    return namespace[0];
  }

  @Override
  public String[][] listNamespaces() {
    return unifiedCatalog.listDatabases().stream()
        .map(d -> new String[] {d})
        .toArray(String[][]::new);
  }

  @Override
  public String[][] listNamespaces(String[] namespace) {
    return new String[0][];
  }

  @Override
  public boolean namespaceExists(String[] namespace) {
    return unifiedCatalog.databaseExists(namespaceToDatabase(namespace));
  }

  @Override
  public Map<String, String> loadNamespaceMetadata(String[] namespace)
      throws NoSuchNamespaceException {
    if (namespaceExists(namespace)) {
      return ImmutableMap.of();
    }
    throw new NoSuchNamespaceException(namespace);
  }

  @Override
  public void createNamespace(String[] namespace, Map<String, String> metadata) {
    String database = namespaceToDatabase(namespace);
    if (metadata != null && !metadata.isEmpty()) {
      LOG.warn("doesn't support properties for database, all properties will be discard.");
    }
    unifiedCatalog.createDatabase(database);
  }

  @Override
  public void alterNamespace(String[] namespace, NamespaceChange... changes) {
    throw new UnsupportedOperationException("Cannot apply namespace change");
  }

  public boolean dropNamespace(String[] namespace, boolean cascade)
      throws NoSuchNamespaceException {
    String database = namespaceToDatabase(namespace);
    if (!unifiedCatalog.databaseExists(database)) {
      throw new NoSuchNamespaceException(namespace);
    }
    List<TableIdentifier> tables = unifiedCatalog.listTableIdentifiers(database);
    if (!tables.isEmpty() && !cascade) {
      throw new IllegalStateException("Namespace '" + database + "' is non empty.");
    }

    for (TableIdentifier identifier : tables) {
      unifiedCatalog.dropTable(database, identifier.getTableName(), true);
    }
    unifiedCatalog.dropDatabase(database);
    return !unifiedCatalog.databaseExists(database);
  }

  @Override
  public Identifier[] listTables(String[] namespace) throws NoSuchNamespaceException {
    String database = namespaceToDatabase(namespace);
    List<TableIdentifier> tableIdentifiers = unifiedCatalog.listTableIdentifiers(database);
    return tableIdentifiers.stream()
        .map(
            identifier ->
                Identifier.of(new String[] {identifier.getDatabase()}, identifier.getTableName()))
        .toArray(Identifier[]::new);
  }

  @Override
  public Table loadTable(Identifier ident) throws NoSuchTableException {
    try {
      Identifier originIdent = originIdentifierOfSubTable(ident);
      if (originIdent == null) {
        originIdent = ident;
      }
      String database = namespaceToDatabase(originIdent.namespace());
      LOG.info("loadTableTracker: {}.{} start loading table", database, originIdent.name());
      Optional<Table> table = loadTableByPreferredCatalog(ident);
      if (table.isPresent()) {
        LOG.info(
            "loadTableTracker: {}.{} success load by preferred catalog",
            database,
            originIdent.name());
        return table.get();
      }
      TableFormat tableFormat = unifiedCatalog.loadTableFormat(database, originIdent.name());
      LOG.info(
          "loadTableTracker: {}.{} find table in {}", database, originIdent.name(), tableFormat);
      Table loadTable = tableCatalog(tableFormat).loadTable(ident);
      LOG.info(
          "loadTableTracker: {}.{} success load in {}",
          database,
          originIdent.name(),
          tableCatalog(tableFormat).name());
      return loadTable;
    } catch (org.apache.amoro.NoSuchTableException e) {
      throw new NoSuchTableException(ident);
    }
  }

  public Optional<Table> loadTableByPreferredCatalog(Identifier ident) {
    String preferredCatalog =
        unifiedCatalog.properties().get(CatalogMetaProperties.PREFERRED_LOAD_TABLE_CATALOG);
    if (preferredCatalog == null) {
      return Optional.empty();
    }
    try {
      TableFormat preferredFormat = TableFormat.valueOf(preferredCatalog);
      Table table = tableCatalog(preferredFormat).loadTable(ident);
      if (isFormatMismatch(table.properties(), preferredFormat)) {
        return Optional.empty();
      }
      return Optional.of(table);
    } catch (org.apache.spark.sql.catalyst.analysis.NoSuchTableException e) {
      // pass
    } catch (Throwable e) {
      LOG.warn("Ignore error loading table by preferred catalog", e);
    }
    return Optional.empty();
  }

  private boolean isFormatMismatch(
      Map<String, String> tableProperties, TableFormat preferredFormat) {
    return (CatalogUtil.isMixedTableFormat(tableProperties)
            && preferredFormat != TableFormat.MIXED_ICEBERG)
        || (CatalogUtil.isTciTableFormat(tableProperties) && preferredFormat != TableFormat.TCI)
        || (CatalogUtil.isIcebergTableFormat(tableProperties)
            && preferredFormat != TableFormat.ICEBERG)
        || (CatalogUtil.isHoodieTableFormat(tableProperties)
            && preferredFormat != TableFormat.HUDI);
  }

  private Identifier originIdentifierOfSubTable(Identifier identifier) {
    String[] namespace = identifier.namespace();
    if (identifier.namespace().length == 2) {
      for (SparkTableFormat sparkTableFormat : tableFormats.values()) {
        if (sparkTableFormat.isSubTableName(identifier.name())) {
          String[] ns = Arrays.copyOf(namespace, namespace.length - 1);
          String name = namespace[ns.length];
          return Identifier.of(ns, name);
        }
      }
    }
    return null;
  }

  @Override
  public void invalidateTable(Identifier ident) {
    try {
      TableFormat format =
          unifiedCatalog.loadTableFormat(namespaceToDatabase(ident.namespace()), ident.name());
      tableCatalog(format).invalidateTable(ident);
    } catch (org.apache.amoro.NoSuchTableException e) {
      // pass
    }
  }

  @Override
  public boolean tableExists(Identifier ident) {
    return unifiedCatalog.tableExists(namespaceToDatabase(ident.namespace()), ident.name());
  }

  @Override
  public Table createTable(
      Identifier ident, StructType schema, Transform[] partitions, Map<String, String> properties)
      throws TableAlreadyExistsException, NoSuchNamespaceException {
    String storeAs = properties.get(SPARK_HIVE_STORED_AS);
    String provider = properties.getOrDefault(PROP_PROVIDER, TableFormat.ICEBERG.name());
    String fileFormat = Optional.ofNullable(storeAs).orElse(provider);
    TableFormat format = TableFormat.valueOf(fileFormat.toUpperCase());
    if (format == null && TableFormat.isHiveFileFormats(fileFormat.toUpperCase())) {
      format = TableFormat.HIVE_V2;
    }
    if (format == null) {
      throw new IllegalArgumentException(
          "table file format {" + fileFormat + "} is not supported.");
    }
    // Product TCI DDL goes through Gravitino REST; Amoro only routes TCI I/O.
    rejectTciDdl(format);
    TableCatalog catalog = tableCatalog(format);
    unifiedCatalog.refresh();
    properties =
        MixedFormatCatalogUtil.mergePersistedCatalogPropertiesToTable(
            properties, unifiedCatalog.properties());
    return catalog.createTable(ident, schema, partitions, properties);
  }

  @Override
  public Table alterTable(Identifier ident, TableChange... changes) throws NoSuchTableException {
    try {
      TableFormat tableFormat =
          unifiedCatalog.loadTableFormat(namespaceToDatabase(ident.namespace()), ident.name());
      rejectTciDdl(tableFormat);
      return tableCatalog(tableFormat).alterTable(ident, changes);
    } catch (org.apache.amoro.NoSuchTableException e) {
      throw new NoSuchTableException(ident);
    }
  }

  @Override
  public boolean dropTable(Identifier ident) {
    String database = namespaceToDatabase(ident.namespace());
    rejectTciDdlIfExists(database, ident.name());
    return unifiedCatalog.dropTable(database, ident.name(), false);
  }

  @Override
  public boolean purgeTable(Identifier ident) throws UnsupportedOperationException {
    String database = namespaceToDatabase(ident.namespace());
    rejectTciDdlIfExists(database, ident.name());
    return unifiedCatalog.dropTable(database, ident.name(), true);
  }

  @Override
  public void renameTable(Identifier oldIdent, Identifier newIdent)
      throws NoSuchTableException, TableAlreadyExistsException {
    String database = namespaceToDatabase(oldIdent.namespace());
    String tableName = oldIdent.name();
    TableFormat format = unifiedCatalog.loadTableFormat(database, tableName);
    rejectTciDdl(format);
    TableCatalog catalog = tableCatalog(format);
    catalog.renameTable(oldIdent, newIdent);
  }

  private static void rejectTciDdl(TableFormat format) {
    if (TableFormat.TCI.equals(format)) {
      throw new UnsupportedOperationException(
          "TCI DDL must go through Gravitino; Amoro only routes TCI I/O");
    }
  }

  private void rejectTciDdlIfExists(String database, String table) {
    try {
      rejectTciDdl(unifiedCatalog.loadTableFormat(database, table));
    } catch (org.apache.amoro.NoSuchTableException e) {
      // drop of missing table falls through to unifiedCatalog
    }
  }

  @Override
  public Procedure loadProcedure(Identifier ident) throws NoSuchProcedureException {
    TableCatalog tableCatalog = tableCatalog(TableFormat.ICEBERG);
    ProcedureCatalog procedureCatalog = (ProcedureCatalog) tableCatalog;
    return procedureCatalog.loadProcedure(ident);
  }

  protected TableCatalog tableCatalog(TableFormat format) {
    return tableCatalogs.computeIfAbsent(format, this::initializeTableCatalog);
  }

  private TableCatalog initializeTableCatalog(TableFormat format) {
    // Per-format override, e.g. tci.spark-catalog-impl for TableFormat.TCI.
    String catalogOptions = format.name().toLowerCase().replace("_", "-") + ".spark-catalog-impl";
    String impl = unifiedCatalog.properties().get(catalogOptions);
    if (StringUtils.isBlank(impl)) {
      impl = defaultTableCatalogImplMap.get(format);
    }
    if (StringUtils.isBlank(impl)) {
      throw new IllegalStateException(
          "Failed to initialize spark TableCatalog for format:"
              + format.name()
              + ". Set catalog property '"
              + catalogOptions
              + "' to a TableCatalog implementation.");
    }
    ServiceLoader<FormatCatalogFactory> loader = ServiceLoader.load(FormatCatalogFactory.class);
    FormatCatalogFactory formatCatalogFactory = null;
    for (FormatCatalogFactory factory : loader) {
      if (factory.format() == format) {
        formatCatalogFactory = factory;
        break;
      }
    }
    if (formatCatalogFactory == null) {
      throw new IllegalStateException("Can't find format factory for: " + format.name());
    }

    try {
      Class<?> catalogClass = Utils.getContextOrSparkClassLoader().loadClass(impl);
      if (!TableCatalog.class.isAssignableFrom(catalogClass)) {
        throw new IllegalStateException(
            "Plugin class["
                + catalogClass.getName()
                + "] for format: "
                + format.name()
                + " does not  implement TableCatalog");
      }
      TableCatalog tableCatalog =
          (TableCatalog) catalogClass.getDeclaredConstructor().newInstance();
      Map<String, String> tableCatalogInitializeProperties =
          formatCatalogFactory.convertCatalogProperties(
              unifiedCatalog.name(), unifiedCatalog.metastoreType(), unifiedCatalog.properties());

      if (tableCatalog instanceof SupportAuthentication) {
        ((SupportAuthentication) tableCatalog)
            .setAuthenticationContext(unifiedCatalog.authenticationContext());
        tableCatalogInitializeProperties.put(CATALOG_REGISTER_NAME, unifiedCatalog.name());
      }
      tableCatalog.initialize(name, new CaseInsensitiveStringMap(tableCatalogInitializeProperties));
      return tableCatalog;
    } catch (ClassNotFoundException e) {
      throw new IllegalStateException("Cannot find catalog plugin class for format: " + format, e);
    } catch (InvocationTargetException | InstantiationException | IllegalAccessException e) {
      throw new IllegalStateException(
          "Failed to invoke public no-arg constructor for format: " + format.name() + " : " + impl,
          e);
    } catch (NoSuchMethodException e) {
      throw new IllegalStateException(
          "Failed to find public no-arg constructor for format: " + format.name() + " : " + impl,
          e);
    }
  }

  @Override
  public String[] defaultNamespace() {
    return DEFAULT_NAMESPACE;
  }
}
