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

import org.apache.amoro.OptimizerProperties;
import org.apache.amoro.config.Configurations;
import org.apache.amoro.resource.InternalResourceContainer;
import org.apache.amoro.server.AmoroManagementConf;
import org.apache.amoro.server.Environments;
import org.apache.amoro.server.dashboard.utils.AmsUtil;
import org.apache.amoro.server.persistence.PersistentBase;
import org.apache.amoro.server.persistence.mapper.ContainerMapper;
import org.apache.amoro.shade.guava32.com.google.common.base.Preconditions;
import org.apache.amoro.shade.guava32.com.google.common.collect.ImmutableSet;
import org.apache.commons.lang3.StringUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.ServiceLoader;
import java.util.Set;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

/**
 * Manages optimizer containers at runtime. Definitions from {@code config.yaml} are read-only
 * baselines; definitions persisted in {@code optimizer_container} (managed through the REST API)
 * take precedence on name conflicts. All AMS nodes reconcile the global {@link Containers} registry
 * from the database periodically.
 */
public class ContainerManager extends PersistentBase {
  private static final Logger LOG = LoggerFactory.getLogger(ContainerManager.class);

  public static final String SOURCE_FILE = "FILE";
  public static final String SOURCE_DB = "DB";
  public static final String MASK = "***";

  private static final Pattern NAME_PATTERN = Pattern.compile("^[A-Za-z0-9_-]{1,50}$");
  private static final Set<String> BUILTIN_IMPL_CLASSES =
      ImmutableSet.of(
          "org.apache.amoro.server.manager.LocalOptimizerContainer",
          "org.apache.amoro.server.manager.KubernetesOptimizerContainer",
          "org.apache.amoro.server.manager.FlinkOptimizerContainer",
          "org.apache.amoro.server.manager.SparkOptimizerContainer");
  private static final Set<String> SENSITIVE_KEY_PARTS =
      ImmutableSet.of(
          "token",
          "secret",
          "password",
          "credential",
          "access-key",
          "secret-key",
          "kube-config-content");

  private static volatile ContainerManager instance;

  private final Configurations serviceConfig;
  private final Map<String, ContainerRecord> fileContainers = new LinkedHashMap<>();
  private final Set<String> allowedImplClasses = new HashSet<>(BUILTIN_IMPL_CLASSES);
  private final ScheduledExecutorService reconciler =
      Executors.newSingleThreadScheduledExecutor(
          r -> {
            Thread t = new Thread(r, "optimizer-container-reconciler");
            t.setDaemon(true);
            return t;
          });
  private final long reconcileIntervalMs;

  private ContainerManager(Configurations serviceConfig, List<ContainerRecord> fileDefinitions) {
    this.serviceConfig = serviceConfig;
    this.reconcileIntervalMs =
        serviceConfig.getDurationInMillis(AmoroManagementConf.OPTIMIZING_REFRESH_GROUP_INTERVAL);
    fileDefinitions.forEach(c -> fileContainers.put(c.getName(), c));
    discoverExternalContainers();
    List<ContainerMetadata> initial = buildMergedMetadata();
    Containers.init(initial);
    reconciler.scheduleWithFixedDelay(
        this::reconcileQuietly, reconcileIntervalMs, reconcileIntervalMs, TimeUnit.MILLISECONDS);
    LOG.info(
        "Optimizer containers initialized: {} definitions, reconcile interval {} ms",
        initial.size(),
        reconcileIntervalMs);
  }

  /** Initialize the singleton; called once during AMS startup after the datasource is ready. */
  public static synchronized void initialize(
      Configurations serviceConfig, List<ContainerRecord> fileDefinitions) {
    Preconditions.checkState(instance == null, "ContainerManager has been initialized");
    instance = new ContainerManager(serviceConfig, fileDefinitions);
  }

  public static ContainerManager getInstance() {
    Preconditions.checkState(instance != null, "ContainerManager is not initialized");
    return instance;
  }

  private void discoverExternalContainers() {
    try {
      ServiceLoader.load(InternalResourceContainer.class)
          .forEach(c -> allowedImplClasses.add(c.getClass().getName()));
    } catch (Throwable t) {
      LOG.warn("Failed to discover external resource containers", t);
    }
  }

  /** Merged view: DB definitions override FILE definitions with the same name. */
  private Map<String, ContainerRecord> mergedRecords(boolean includeDb) {
    Map<String, ContainerRecord> merged = new LinkedHashMap<>(fileContainers);
    if (includeDb) {
      try {
        getAs(ContainerMapper.class, ContainerMapper::selectContainers)
            .forEach(c -> merged.put(c.getName(), c));
      } catch (Exception e) {
        // Rolling upgrades may deploy the code before the DDL. Keep config.yaml containers
        // usable and let the reconciler pick up DB definitions once the table exists.
        LOG.warn(
            "Failed to load optimizer containers from database (upgrade script not applied?);"
                + " using config.yaml definitions only",
            e);
      }
    }
    return merged;
  }

  private List<ContainerMetadata> buildMergedMetadata() {
    return mergedRecords(true).values().stream().map(this::toMetadata).collect(Collectors.toList());
  }

  private ContainerMetadata toMetadata(ContainerRecord record) {
    ContainerMetadata metadata = new ContainerMetadata(record.getName(), record.getImplClass());
    Map<String, String> properties = injectSystemProperties(record.getProperties());
    metadata.setProperties(properties);
    return metadata;
  }

  /** Re-apply startup-only system properties for both FILE and DB definitions. */
  private Map<String, String> injectSystemProperties(Map<String, String> original) {
    Map<String, String> properties = original == null ? new HashMap<>() : new HashMap<>(original);
    properties.put(OptimizerProperties.AMS_HOME, Environments.getHomePath());
    properties.putIfAbsent(
        OptimizerProperties.AMS_OPTIMIZER_URI,
        AmsUtil.getAMSThriftAddress(
            serviceConfig, org.apache.amoro.Constants.THRIFT_OPTIMIZING_SERVICE_NAME));
    if (serviceConfig.getBoolean(AmoroManagementConf.HA_USE_MASTER_SLAVE_MODE)) {
      properties.putIfAbsent(OptimizerProperties.OPTIMIZER_MASTER_SLAVE_MODE_ENABLED, "true");
    }
    return properties;
  }

  /** Public view of containers, with sensitive properties masked. */
  public List<ContainerInfo> list() {
    Map<String, ContainerRecord> dbRecords = new LinkedHashMap<>();
    try {
      getAs(ContainerMapper.class, ContainerMapper::selectContainers)
          .forEach(c -> dbRecords.put(c.getName(), c));
    } catch (Exception e) {
      LOG.warn("Failed to load optimizer containers from database", e);
    }
    // DB definitions override FILE definitions with the same name.
    Map<String, ContainerRecord> merged = new LinkedHashMap<>(fileContainers);
    merged.putAll(dbRecords);
    return merged.values().stream()
        .map(r -> toInfo(r, dbRecords.containsKey(r.getName()) ? SOURCE_DB : SOURCE_FILE))
        .collect(Collectors.toList());
  }

  public ContainerInfo get(String name) {
    ContainerRecord db = getAs(ContainerMapper.class, m -> m.selectContainer(name));
    if (db != null) {
      return toInfo(db, SOURCE_DB);
    }
    ContainerRecord file = fileContainers.get(name);
    if (file == null) {
      return null;
    }
    return toInfo(file, SOURCE_FILE);
  }

  private ContainerInfo toInfo(ContainerRecord record, String source) {
    Map<String, String> masked = new HashMap<>();
    record.getProperties().forEach((k, v) -> masked.put(k, isSensitive(k) ? MASK : v));
    int groupCount = getAs(ContainerMapper.class, m -> m.countGroupsByContainer(record.getName()));
    int resourceCount =
        getAs(ContainerMapper.class, m -> m.countResourcesByContainer(record.getName()));
    return new ContainerInfo(
        record.getName(), record.getImplClass(), masked, source, groupCount, resourceCount);
  }

  private static boolean isSensitive(String key) {
    String lower = key.toLowerCase();
    return SENSITIVE_KEY_PARTS.stream().anyMatch(lower::contains);
  }

  /** Validate a definition without registering it (used by create/update/validate API). */
  public void validate(ContainerRecord record) {
    Preconditions.checkArgument(
        record.getName() != null && NAME_PATTERN.matcher(record.getName()).matches(),
        "Container name must match ^[A-Za-z0-9_-]{1,50}$");
    Preconditions.checkArgument(
        StringUtils.isNotEmpty(record.getImplClass()), "container-impl is required");
    Preconditions.checkArgument(
        allowedImplClasses.contains(record.getImplClass()),
        "Unsupported container-impl: %s",
        record.getImplClass());
    Map<String, String> properties = injectSystemProperties(record.getProperties());
    try {
      Class<?> clazz = Class.forName(record.getImplClass());
      Object container = clazz.getDeclaredConstructor().newInstance();
      try {
        ((InternalResourceContainer) container).init(record.getName(), properties);
      } finally {
        if (container instanceof java.io.Closeable) {
          try {
            ((java.io.Closeable) container).close();
          } catch (Exception ignored) {
            // Validation instances are throwaway; a close failure is not a validation failure.
          }
        }
      }
    } catch (ReflectiveOperationException | ClassCastException e) {
      throw new IllegalArgumentException(
          "Failed to initialize container implementation "
              + record.getImplClass()
              + ": "
              + e.getMessage(),
          e);
    }
  }

  public void create(ContainerRecord record) {
    validate(record);
    Preconditions.checkArgument(
        get(record.getName()) == null, "Container %s already exists", record.getName());
    doAs(ContainerMapper.class, mapper -> mapper.insertContainer(stripInjectedProperties(record)));
    Containers.register(toMetadata(record));
    LOG.info("Created optimizer container {}", record.getName());
  }

  public void update(String name, ContainerRecord record) {
    validate(record);
    Preconditions.checkArgument(
        name.equals(record.getName()), "Container name in path and body must match");
    ContainerRecord existing = getAs(ContainerMapper.class, m -> m.selectContainer(name));
    String existingImplClass = existing != null ? existing.getImplClass() : null;
    if (existingImplClass == null) {
      // Updating a FILE-only container creates a DB override record; compare against the FILE
      // definition's implementation class.
      ContainerRecord file = fileContainers.get(name);
      existingImplClass = file != null ? file.getImplClass() : null;
    }
    // Property-only updates are safe while optimizers are running: the running pods are untouched
    // and their release still locates them by the namespace/name persisted in the resource table
    // at creation time, so new values only affect newly scaled-out optimizers. Changing the
    // implementation class switches the whole resource model and must stay exclusive.
    if (existingImplClass == null || !existingImplClass.equals(record.getImplClass())) {
      assertNoActiveResources(name);
    }
    if (existing == null) {
      // Updating a FILE-only container creates a DB override record.
      doAs(
          ContainerMapper.class, mapper -> mapper.insertContainer(stripInjectedProperties(record)));
    } else {
      doAs(
          ContainerMapper.class, mapper -> mapper.updateContainer(stripInjectedProperties(record)));
    }
    Containers.register(toMetadata(record));
    LOG.info("Updated optimizer container {}", name);
  }

  public boolean canDelete(String name) {
    ContainerRecord db = getAs(ContainerMapper.class, m -> m.selectContainer(name));
    if (db == null) {
      return false;
    }
    return !hasActiveResources(name);
  }

  public void delete(String name) {
    ContainerRecord db = getAs(ContainerMapper.class, m -> m.selectContainer(name));
    Preconditions.checkArgument(
        db != null, "Container %s is a read-only config.yaml definition or does not exist", name);
    assertNoActiveResources(name);
    doAs(ContainerMapper.class, mapper -> mapper.deleteContainer(name));
    ContainerRecord file = fileContainers.get(name);
    if (file != null) {
      Containers.register(toMetadata(file));
    } else {
      Containers.unregister(name);
    }
    LOG.info("Deleted optimizer container {}", name);
  }

  /** Unmasked properties of a container, used to resolve masked values on update. */
  public Map<String, String> getRawProperties(String name) {
    ContainerRecord db = getAs(ContainerMapper.class, m -> m.selectContainer(name));
    if (db != null) {
      return db.getProperties();
    }
    ContainerRecord file = fileContainers.get(name);
    return file == null ? new HashMap<>() : new HashMap<>(file.getProperties());
  }

  /** Full-replacement semantics: a masked value keeps the existing secret. */
  public Map<String, String> mergeMaskedProperties(
      Map<String, String> submitted, Map<String, String> existing) {
    Map<String, String> merged = new HashMap<>();
    submitted.forEach(
        (k, v) -> {
          if (MASK.equals(v)) {
            Preconditions.checkArgument(
                existing.containsKey(k), "No existing value for masked property %s", k);
            merged.put(k, existing.get(k));
          } else {
            merged.put(k, v);
          }
        });
    return merged;
  }

  private boolean hasActiveResources(String name) {
    int groups = getAs(ContainerMapper.class, m -> m.countGroupsByContainer(name));
    int resources = getAs(ContainerMapper.class, m -> m.countResourcesByContainer(name));
    return groups > 0 || resources > 0;
  }

  private void assertNoActiveResources(String name) {
    Preconditions.checkArgument(
        !hasActiveResources(name),
        "Container %s is still referenced by optimizer groups or running optimizers;"
            + " release them before updating or deleting",
        name);
  }

  /**
   * Persist user-provided properties only, except for {@code ams-optimizing-uri}: it is allowed to
   * be set explicitly (e.g. a public-cloud optimizer connecting to AMS through a gateway). When it
   * is absent, {@link #injectSystemProperties(Map)} derives the AMS thrift address at load time.
   * Other system properties are always re-derived on every load and are not persisted.
   */
  private ContainerRecord stripInjectedProperties(ContainerRecord record) {
    Map<String, String> properties = new HashMap<>(record.getProperties());
    properties.remove(OptimizerProperties.AMS_HOME);
    properties.remove(OptimizerProperties.OPTIMIZER_MASTER_SLAVE_MODE_ENABLED);
    return new ContainerRecord(record.getName(), record.getImplClass(), properties);
  }

  /** Full-content diff against the database, mirroring the resource-group watcher. */
  private void reconcileQuietly() {
    try {
      Map<String, ContainerMetadata> desired =
          buildMergedMetadata().stream()
              .collect(Collectors.toMap(ContainerMetadata::getName, m -> m));
      Set<String> current =
          Containers.getMetadataList().stream()
              .map(ContainerMetadata::getName)
              .collect(Collectors.toSet());
      current.stream().filter(name -> !desired.containsKey(name)).forEach(Containers::unregister);
      desired.forEach(
          (name, metadata) -> {
            ContainerMetadata existing = Containers.getMetadata(name);
            if (existing == null || !metadataEquals(existing, metadata)) {
              Containers.register(metadata);
            }
          });
    } catch (Throwable t) {
      LOG.error("Sync optimizer containers failed, will retry later", t);
    }
  }

  private static boolean metadataEquals(ContainerMetadata a, ContainerMetadata b) {
    return a.getImplClass().equals(b.getImplClass()) && a.getProperties().equals(b.getProperties());
  }

  /** View model returned by the REST API. */
  public static class ContainerInfo {
    private final String name;
    private final String implClass;
    private final Map<String, String> properties;
    private final String source;
    private final int referencedGroups;
    private final int runningResources;

    public ContainerInfo(
        String name,
        String implClass,
        Map<String, String> properties,
        String source,
        int referencedGroups,
        int runningResources) {
      this.name = name;
      this.implClass = implClass;
      this.properties = properties;
      this.source = source;
      this.referencedGroups = referencedGroups;
      this.runningResources = runningResources;
    }

    public String getName() {
      return name;
    }

    public String getImplClass() {
      return implClass;
    }

    public Map<String, String> getProperties() {
      return properties;
    }

    public String getSource() {
      return source;
    }

    public int getReferencedGroups() {
      return referencedGroups;
    }

    public int getRunningResources() {
      return runningResources;
    }
  }
}
