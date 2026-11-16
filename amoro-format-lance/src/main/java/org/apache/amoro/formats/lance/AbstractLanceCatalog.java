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

import org.apache.amoro.AmoroTable;
import org.apache.amoro.FormatCatalog;
import org.apache.amoro.NoSuchDatabaseException;
import org.apache.amoro.NoSuchTableException;
import org.apache.amoro.table.TableIdentifier;
import org.lance.Dataset;
import org.lance.namespace.LanceNamespace;
import org.lance.namespace.errors.NamespaceNotFoundException;
import org.lance.namespace.errors.TableNotFoundException;
import org.lance.namespace.model.DropTableRequest;
import org.lance.namespace.model.TableExistsRequest;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

/** Base implementation of {@link FormatCatalog} for Lance. */
public abstract class AbstractLanceCatalog implements FormatCatalog {

  protected final String catalogName;
  protected final LanceNamespace namespace;

  protected AbstractLanceCatalog(String catalogName, LanceNamespace namespace) {
    this.catalogName = catalogName;
    this.namespace = namespace;
  }

  /** Composes the namespace table id used to reference a single table. */
  protected abstract List<String> tableId(String database, String table);

  /** Composes the namespace id used to list tables of a database. */
  protected abstract List<String> tableIdForListTables(String database);

  @Override
  public boolean tableExists(String database, String table) {
    try {
      namespace.tableExists(new TableExistsRequest().id(tableId(database, table)));
      return true;
    } catch (TableNotFoundException | NamespaceNotFoundException e) {
      return false;
    }
  }

  @Override
  public AmoroTable<?> loadTable(String database, String tableName) {
    TableIdentifier identifier = TableIdentifier.of(catalogName, database, tableName);
    try {
      Dataset dataset =
          Dataset.open().namespaceClient(namespace).tableId(tableId(database, tableName)).build();
      return new LanceTable(identifier, dataset, mergeDatasetMetadata(dataset));
    } catch (TableNotFoundException e) {
      throw tableNotFound(database, tableName);
    } catch (NamespaceNotFoundException e) {
      throw databaseNotFound(database);
    }
  }

  /**
   * Builds the table properties exposed by {@link LanceTable} by merging the three kinds of
   * metadata carried by a Lance dataset into one map. Subclasses may override to add or adjust
   * entries.
   *
   * <p>Merge order (later overrides earlier):
   *
   * <ol>
   *   <li>tableMetadata - table level metadata
   *   <li>config - configuration
   *   <li>schemaMetadata - schema custom metadata
   * </ol>
   *
   * @param dataset Lance dataset
   * @return merged properties map
   */
  protected Map<String, String> mergeDatasetMetadata(Dataset dataset) {
    Map<String, String> mergedProperties = new HashMap<>();

    Map<String, String> tableMetadata = dataset.getTableMetadata();
    if (tableMetadata != null) {
      mergedProperties.putAll(tableMetadata);
    }

    Map<String, String> config = dataset.getConfig();
    if (config != null) {
      mergedProperties.putAll(config);
    }

    Map<String, String> schemaMetadata = dataset.getSchema().getCustomMetadata();
    if (schemaMetadata != null) {
      mergedProperties.putAll(schemaMetadata);
    }

    return mergedProperties;
  }

  @Override
  public boolean dropTable(String database, String table, boolean purge) {
    try {
      namespace.dropTable(new DropTableRequest().id(tableId(database, table)));
      return true;
    } catch (TableNotFoundException e) {
      throw tableNotFound(database, table);
    } catch (NamespaceNotFoundException e) {
      throw databaseNotFound(database);
    }
  }

  @Override
  public abstract List<String> listTables(String database);

  @Override
  public abstract List<String> listDatabases();

  /** Builds the "table does not exist" failure for the given table. */
  protected NoSuchTableException tableNotFound(String database, String table) {
    return new NoSuchTableException("Table does not exist: " + database + "." + table);
  }

  /** Builds the "database does not exist" failure for the given database. */
  protected NoSuchDatabaseException databaseNotFound(String database) {
    return new NoSuchDatabaseException("Database does not exist: " + database);
  }
}
