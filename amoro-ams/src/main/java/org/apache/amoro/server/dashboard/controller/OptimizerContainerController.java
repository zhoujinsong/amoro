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

package org.apache.amoro.server.dashboard.controller;

import io.javalin.http.BadRequestResponse;
import io.javalin.http.Context;
import org.apache.amoro.server.dashboard.response.OkResponse;
import org.apache.amoro.server.dashboard.utils.PropertiesUtil;
import org.apache.amoro.server.resource.ContainerManager;
import org.apache.amoro.server.resource.ContainerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.HashMap;
import java.util.Map;

/** REST endpoints for managing optimizer containers at runtime. */
public class OptimizerContainerController {
  private static final Logger LOG = LoggerFactory.getLogger(OptimizerContainerController.class);

  public void listContainers(Context ctx) {
    ctx.json(OkResponse.of(containerManager().list()));
  }

  public void getContainer(Context ctx) {
    String name = ctx.pathParam("name");
    ContainerManager.ContainerInfo info = containerManager().get(name);
    if (info == null) {
      throw new BadRequestResponse("Optimizer container not found: " + name);
    }
    ctx.json(OkResponse.of(info));
  }

  public void createContainer(Context ctx) {
    ContainerRecord record = parseSpec(ctx, null);
    guarded(() -> containerManager().create(record));
    ctx.json(OkResponse.of("The optimizer container has been successfully created."));
  }

  public void updateContainer(Context ctx) {
    String name = ctx.pathParam("name");
    ContainerManager manager = containerManager();
    ContainerRecord record = parseSpec(ctx, name);
    record.setProperties(
        manager.mergeMaskedProperties(record.getProperties(), manager.getRawProperties(name)));
    guarded(() -> manager.update(name, record));
    ctx.json(OkResponse.of("The optimizer container has been successfully updated."));
  }

  public void deleteContainer(Context ctx) {
    String name = ctx.pathParam("name");
    guarded(() -> containerManager().delete(name));
    ctx.json(OkResponse.of("The optimizer container has been successfully deleted."));
  }

  public void deleteCheckContainer(Context ctx) {
    String name = ctx.pathParam("name");
    ctx.json(OkResponse.of(containerManager().canDelete(name)));
  }

  public void validateContainer(Context ctx) {
    ContainerRecord record = parseSpec(ctx, null);
    guarded(() -> containerManager().validate(record));
    ctx.json(OkResponse.of("The optimizer container definition is valid."));
  }

  private ContainerRecord parseSpec(Context ctx, String pathName) {
    Map<String, Object> body = ctx.bodyAsClass(Map.class);
    String name = pathName != null ? pathName : (String) body.get("name");
    Object impl =
        body.containsKey("container-impl") ? body.get("container-impl") : body.get("implClass");
    Map<String, String> properties =
        PropertiesUtil.sanitizeProperties((Map) body.getOrDefault("properties", new HashMap<>()));
    ContainerRecord record =
        new ContainerRecord(name, impl == null ? null : impl.toString(), properties);
    if (pathName != null) {
      record.setName(pathName);
    }
    return record;
  }

  private ContainerManager containerManager() {
    return ContainerManager.getInstance();
  }

  private void guarded(Runnable action) {
    try {
      action.run();
    } catch (IllegalArgumentException | IllegalStateException e) {
      LOG.warn("Invalid optimizer container operation: {}", e.getMessage());
      throw new BadRequestResponse(e.getMessage());
    }
  }
}
