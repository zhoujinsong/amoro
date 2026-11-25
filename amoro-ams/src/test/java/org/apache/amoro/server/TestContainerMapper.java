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

package org.apache.amoro.server;

import org.apache.amoro.server.persistence.SqlSessionFactoryProvider;
import org.apache.amoro.server.persistence.mapper.ContainerMapper;
import org.apache.amoro.server.resource.ContainerRecord;
import org.apache.amoro.server.table.DerbyPersistence;
import org.apache.ibatis.session.SqlSession;
import org.junit.Assert;
import org.junit.ClassRule;
import org.junit.Test;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

public class TestContainerMapper {

  @ClassRule public static DerbyPersistence DERBY = new DerbyPersistence();

  @Test
  public void testCrudAndPropertiesRoundTrip() {
    Map<String, String> properties = new HashMap<>();
    properties.put("image", "amoro-optimizer:test");
    properties.put("namespace", "opt-shared");
    properties.put("secret-token", "abc123");
    ContainerRecord record =
        new ContainerRecord(
            "test-container",
            "org.apache.amoro.server.manager.LocalOptimizerContainer",
            properties);

    try (SqlSession session = SqlSessionFactoryProvider.getInstance().get().openSession(true)) {
      ContainerMapper mapper = session.getMapper(ContainerMapper.class);
      mapper.insertContainer(record);

      ContainerRecord loaded = mapper.selectContainer("test-container");
      Assert.assertNotNull(loaded);
      Assert.assertEquals("test-container", loaded.getName());
      Assert.assertEquals(record.getImplClass(), loaded.getImplClass());
      Assert.assertEquals(properties, loaded.getProperties());

      List<ContainerRecord> all = mapper.selectContainers();
      Assert.assertTrue(all.stream().anyMatch(c -> "test-container".equals(c.getName())));

      Map<String, String> updated = new HashMap<>(properties);
      updated.put("image", "amoro-optimizer:v2");
      mapper.updateContainer(new ContainerRecord("test-container", record.getImplClass(), updated));
      loaded = mapper.selectContainer("test-container");
      Assert.assertEquals("amoro-optimizer:v2", loaded.getProperties().get("image"));

      Assert.assertEquals(0, mapper.countGroupsByContainer("test-container"));
      Assert.assertEquals(0, mapper.countResourcesByContainer("test-container"));

      mapper.deleteContainer("test-container");
      Assert.assertNull(mapper.selectContainer("test-container"));
    }
  }

  @Test
  public void testReferenceCountChecks() {
    try (SqlSession session = SqlSessionFactoryProvider.getInstance().get().openSession(true)) {
      ContainerMapper mapper = session.getMapper(ContainerMapper.class);
      Assert.assertEquals(0, mapper.countGroupsByContainer("non-existent"));
      Assert.assertEquals(0, mapper.countResourcesByContainer("non-existent"));
    }
  }
}
