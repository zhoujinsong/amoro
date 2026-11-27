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

package org.apache.amoro.server.catalog;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import org.apache.amoro.api.CatalogMeta;
import org.apache.amoro.server.AMSManagerTestBase;
import org.apache.amoro.server.persistence.PersistentBase;
import org.apache.amoro.server.persistence.mapper.CatalogMetaMapper;
import org.junit.After;
import org.junit.Assert;
import org.junit.Test;

public class TestDropCatalog extends AMSManagerTestBase {

  private static final String CATALOG_NAME = "test_drop_nonexistent_catalog";

  static class DirectDbAccess extends PersistentBase {
    CatalogMeta getCatalog(String name) {
      return getAs(CatalogMetaMapper.class, mapper -> mapper.getCatalog(name));
    }

    void deleteCatalog(String name) {
      doAs(CatalogMetaMapper.class, mapper -> mapper.deleteCatalog(name));
    }
  }

  private static final DirectDbAccess DB = new DirectDbAccess();

  @After
  public void cleanup() {
    CATALOG_MANAGER.removeServerCatalog(CATALOG_NAME);
    try {
      DB.deleteCatalog(CATALOG_NAME);
    } catch (Exception ignored) {
      // best effort cleanup
    }
  }

  /** Dropping a catalog that is already absent from the database is idempotent. */
  @Test
  public void testDropMissingCatalogIsIdempotent() {
    DB.deleteCatalog(CATALOG_NAME);
    Assert.assertNull(DB.getCatalog(CATALOG_NAME));

    CATALOG_MANAGER.dropCatalog(CATALOG_NAME);

    Assert.assertNull(DB.getCatalog(CATALOG_NAME));
    Assert.assertFalse(CATALOG_MANAGER.catalogExist(CATALOG_NAME));
  }

  /**
   * When the DB row was removed externally but an in-memory ServerCatalog is still alive, dropping
   * the catalog must not fail and must dispose the stale instance.
   */
  @Test
  public void testDropStaleInMemoryCatalogDisposesIt() {
    DB.deleteCatalog(CATALOG_NAME);
    ServerCatalog staleCatalog = mock(ServerCatalog.class);
    when(staleCatalog.name()).thenReturn(CATALOG_NAME);
    CATALOG_MANAGER.setServerCatalog(staleCatalog);

    CATALOG_MANAGER.dropCatalog(CATALOG_NAME);

    verify(staleCatalog).dispose();
    Assert.assertFalse(CATALOG_MANAGER.catalogExist(CATALOG_NAME));
  }
}
