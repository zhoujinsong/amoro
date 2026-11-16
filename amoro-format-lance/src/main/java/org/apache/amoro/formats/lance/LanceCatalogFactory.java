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

import org.apache.amoro.FormatCatalog;
import org.apache.amoro.FormatCatalogFactory;
import org.apache.amoro.TableFormat;
import org.apache.amoro.properties.CatalogMetaProperties;
import org.apache.amoro.shade.guava32.com.google.common.collect.Maps;
import org.apache.amoro.table.TableMetaStore;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.lance.namespace.LanceNamespace;
import org.lance.namespace.hive3.Hive3Namespace;
import org.lance.namespace.hive3.Hive3NamespaceConfig;

import java.util.HashMap;
import java.util.Map;

/** Lance format catalog factory. */
public class LanceCatalogFactory implements FormatCatalogFactory {

  /**
   * TableFormat instance for Lance.
   *
   * <p>{@link TableFormat#LANCE} is already registered by {@code amoro-common}; reuse it instead of
   * registering a second, duplicate instance under the same name.
   */
  public static final TableFormat LANCE = TableFormat.LANCE;

  /** Metastore type that maps to a REST-based Lance namespace. */
  private static final String CATALOG_TYPE_REST = "rest";

  static {
    LanceNamespace.registerNamespaceImpl("hive3", "org.lance.namespace.hive3.Hive3Namespace");
  }

  @Override
  public FormatCatalog create(
      String catalogName,
      String metastoreType,
      Map<String, String> properties,
      TableMetaStore metaStore) {
    // "rest" / "custom" share a REST namespace (the Gravitino/TCLake shared-catalog scenario), so
    // Iceberg-REST + Lance-REST can live in one catalog without touching the Iceberg side.
    if (isRestMetastore(metastoreType)) {
      return new LanceRestCatalog(catalogName, properties);
    }

    if (CatalogMetaProperties.CATALOG_TYPE_FILESYSTEM.equalsIgnoreCase(metastoreType)
        || CatalogMetaProperties.CATALOG_TYPE_HADOOP.equalsIgnoreCase(metastoreType)) {
      return new LanceDirectoryV1Catalog(catalogName, properties);
    }

    if (CatalogMetaProperties.CATALOG_TYPE_HIVE.equalsIgnoreCase(metastoreType)) {
      return createHiveCatalog(catalogName, properties, metaStore);
    }
    throw new IllegalArgumentException(
        "Un-supported metastore type:" + metastoreType + " for Lance");
  }

  /**
   * REST-style Lance namespaces are selected by the {@code rest} or {@code custom} catalog type.
   */
  private static boolean isRestMetastore(String metastoreType) {
    return CATALOG_TYPE_REST.equalsIgnoreCase(metastoreType)
        || CatalogMetaProperties.CATALOG_TYPE_CUSTOM.equalsIgnoreCase(metastoreType);
  }

  private static LanceHiveCatalog createHiveCatalog(
      String catalogName, Map<String, String> properties, TableMetaStore metaStore) {
    BufferAllocator allocator = new RootAllocator(Long.MAX_VALUE);
    Map<String, String> hiveProperties = Maps.newHashMap(properties);
    String warehouse = hiveProperties.get(CatalogMetaProperties.KEY_WAREHOUSE);
    if (warehouse != null && !warehouse.isEmpty()) {
      hiveProperties.putIfAbsent(
          Hive3NamespaceConfig.ROOT, LanceProperties.normalizeRootUrl(warehouse));
    }

    Hive3Namespace namespace = new Hive3Namespace();
    namespace.setHadoopConf(metaStore.getConfiguration());
    namespace.initialize(hiveProperties, allocator);
    return new LanceHiveCatalog(
        catalogName, namespace, hiveProperties, allocator, metaStore.getConfiguration());
  }

  @Override
  public TableFormat format() {
    return LANCE;
  }

  @Override
  public Map<String, String> convertCatalogProperties(
      String catalogName, String metastoreType, Map<String, String> unifiedCatalogProperties) {
    if (unifiedCatalogProperties == null) {
      return null;
    }

    return new HashMap<>(unifiedCatalogProperties);
  }
}
