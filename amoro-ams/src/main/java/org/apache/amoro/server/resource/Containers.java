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

package org.apache.amoro.server.resource;

import org.apache.amoro.resource.ResourceContainer;
import org.apache.amoro.shade.guava32.com.google.common.base.Preconditions;

import java.io.Closeable;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.Collectors;

/** Global registry of optimizer containers, mutable at runtime through the REST API. */
public class Containers {
  private static final Map<String, ContainerWrapper> globalContainers = new ConcurrentHashMap<>();
  private static volatile boolean isInitialized = false;

  public static synchronized void init(List<ContainerMetadata> containerList) {
    Preconditions.checkState(!isInitialized, "OptimizerContainers has been initialized");
    Preconditions.checkNotNull(containerList, "containerList is null");
    containerList.forEach(Containers::register);
    isInitialized = true;
  }

  /**
   * Register (or replace) a container. The new instance is created and initialized before the
   * registry is updated, so concurrent readers never observe a half-initialized container.
   */
  public static synchronized void register(ContainerMetadata metadata) {
    Preconditions.checkNotNull(metadata, "container metadata is null");
    ContainerWrapper previous =
        globalContainers.put(metadata.getName(), new ContainerWrapper(metadata));
    closeQuietly(previous);
  }

  /** Remove a container from the registry and close the old instance if possible. */
  public static synchronized void unregister(String name) {
    closeQuietly(globalContainers.remove(name));
  }

  public static ResourceContainer get(String name) {
    checkInitialized();
    return Optional.ofNullable(globalContainers.get(name))
        .map(ContainerWrapper::getContainer)
        .orElseThrow(() -> new IllegalArgumentException("ResourceContainer not found: " + name));
  }

  public static ContainerMetadata getMetadata(String name) {
    checkInitialized();
    return Optional.ofNullable(globalContainers.get(name))
        .map(ContainerWrapper::getMetadata)
        .orElse(null);
  }

  public static List<ContainerMetadata> getMetadataList() {
    Preconditions.checkState(isInitialized, "OptimizerContainers not been initialized");
    return new ArrayList<>(
        globalContainers.values().stream()
            .map(ContainerWrapper::getMetadata)
            .collect(Collectors.toList()));
  }

  private static void checkInitialized() {
    Preconditions.checkState(isInitialized, "OptimizerContainers not been initialized");
  }

  public static boolean contains(String name) {
    checkInitialized();
    return globalContainers.containsKey(name);
  }

  private static void closeQuietly(ContainerWrapper wrapper) {
    if (wrapper == null) {
      return;
    }
    ResourceContainer container = wrapper.getContainer();
    if (container instanceof Closeable) {
      try {
        ((Closeable) container).close();
      } catch (Exception e) {
        // Replacing/removing a container must not fail because the old instance could not be
        // closed; the new definition is already the source of truth.
      }
    }
  }

  private static class ContainerWrapper {
    private final ResourceContainer container;
    private final ContainerMetadata metadata;

    public ContainerWrapper(ContainerMetadata metadata) {
      this.metadata = metadata;
      this.container = loadResourceContainer(metadata.getImplClass());
    }

    public ResourceContainer getContainer() {
      return container;
    }

    public ContainerMetadata getMetadata() {
      return metadata;
    }

    private ResourceContainer loadResourceContainer(String implClass) {
      try {
        Class<?> clazz = Class.forName(implClass);
        ResourceContainer resourceContainer = (ResourceContainer) clazz.newInstance();
        resourceContainer.init(metadata.getName(), metadata.getProperties());
        return resourceContainer;
      } catch (ClassNotFoundException | InstantiationException | IllegalAccessException e) {
        throw new IllegalStateException("can not init container " + implClass, e);
      }
    }
  }
}
