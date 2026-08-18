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

package org.apache.amoro.io.reader;

import org.apache.amoro.data.ChangeAction;
import org.apache.amoro.data.PrimaryKeyedFile;
import org.apache.amoro.io.AuthenticatedFileIO;
import org.apache.amoro.scan.KeyedTableScanTask;
import org.apache.amoro.scan.MixedFileScanTask;
import org.apache.amoro.scan.NodeFileScanTask;
import org.apache.amoro.shade.guava32.com.google.common.base.Preconditions;
import org.apache.amoro.shade.guava32.com.google.common.collect.Lists;
import org.apache.amoro.table.MetadataColumns;
import org.apache.amoro.table.PrimaryKeySpec;
import org.apache.amoro.utils.NodeFilter;
import org.apache.amoro.utils.map.StructLikeCollections;
import org.apache.iceberg.Schema;
import org.apache.iceberg.StructLike;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.CloseableIterator;
import org.apache.iceberg.types.Conversions;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.TypeUtil;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.StructProjection;
import org.jetbrains.annotations.NotNull;

import java.nio.ByteBuffer;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.BiFunction;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Predicate;

/**
 * Abstract implementation of mixed-format table data reader for other merge functions except
 * replace.
 *
 * @param <T> to indicate the record data type.
 */
public abstract class AbstractMergeDataReader<T> extends AbstractKeyedDataReader<T> {

  private ChangeDataMap<T> changeDataMap;
  // Reuse change data cache only for self-optimizing task
  private final boolean reuseChangeDataCache;
  private final boolean needChangeLogs;
  private final List<ChangeLog<T>> changeLogs = Lists.newArrayList();
  // When set, change logs are written via this consumer instead of being cached in memory
  private Consumer<ChangeLog<T>> changeLogConsumer;
  // When set, merged data from deleted records in readDeletedData is output via this handler
  // instead of being forcePut back into changeDataMap, reducing memory pressure
  private Consumer<T> deletedDataHandler;
  protected final Types.StructType struct;
  protected final Map<String, String> properties;

  public AbstractMergeDataReader(
      AuthenticatedFileIO fileIO,
      Schema tableSchema,
      Schema projectedSchema,
      PrimaryKeySpec primaryKeySpec,
      String nameMapping,
      boolean caseSensitive,
      BiFunction<Type, Object, Object> convertConstant,
      boolean reuseContainer,
      StructLikeCollections structLikeCollections,
      boolean reuseChangeDataCache,
      boolean needChangeLogs,
      Map<String, String> properties) {
    super(
        fileIO,
        tableSchema,
        projectedSchema,
        primaryKeySpec,
        nameMapping,
        caseSensitive,
        convertConstant,
        reuseContainer,
        structLikeCollections);
    this.reuseChangeDataCache = reuseChangeDataCache;
    this.needChangeLogs = needChangeLogs;
    this.struct = projectedSchema.asStruct();
    this.properties = properties;
  }

  /**
   * Set a consumer to stream change logs as they are generated, instead of buffering them in
   * memory. When set, {@link #readChangeLogs()} will return an empty list.
   */
  public void setChangeLogConsumer(Consumer<ChangeLog<T>> consumer) {
    this.changeLogConsumer = consumer;
  }

  /**
   * Set a handler to output merged data from position-deleted records in {@link #readDeletedData},
   * instead of forcePut back into changeDataMap. When set, changeDataMap entries are removed
   * immediately during readDeletedData, reducing memory pressure.
   */
  public void setDeletedDataHandler(Consumer<T> handler) {
    this.deletedDataHandler = handler;
  }

  private void emitChangeLog(ChangeLog<T> changeLog) {
    if (changeLogConsumer != null) {
      changeLogConsumer.accept(changeLog);
    } else {
      changeLogs.add(changeLog);
    }
  }

  @Override
  public CloseableIterator<T> readData(KeyedTableScanTask keyedTableScanTask) {
    Schema changeRequiredSchema = changeRequiredSchema();
    ChangeDataMap<T> changeMap = constructChangeMap(keyedTableScanTask, changeRequiredSchema);

    MixedDeleteFilter<T> deleteFilter =
        createMixedDeleteFilter(
            new NodeFileScanTask(
                ((NodeFileScanTask) keyedTableScanTask).treeNode(), keyedTableScanTask.baseTasks()),
            tableSchema,
            changeRequiredSchema,
            primaryKeySpec,
            structLikeCollections);
    Schema baseRequiredSchema = deleteFilter.requiredSchema();
    CloseableIterable<T> baseRecords =
        readBaseData(keyedTableScanTask, baseRequiredSchema, deleteFilter);
    baseRecords = deleteFilter.filter(baseRecords);
    StructProjection changeProjectRow =
        StructProjection.create(baseRequiredSchema, primaryKeySpec.getPkSchema());
    Function<T, StructLike> asStructLike = this.toStructLikeFunction().apply(baseRequiredSchema);
    if (!changeMap.isEmpty()) {
      baseRecords =
          CloseableIterable.transform(
              baseRecords,
              record -> {
                StructLike key = changeProjectRow.copyFor(asStructLike.apply(record));
                T changeData = changeMap.remove(key);
                if (changeData != null) {
                  T mergeData = mergeFunction().merge(record, changeData);
                  if (needChangeLogs) {
                    emitChangeLog(ChangeLog.of(record, ChangeAction.UPDATE_BEFORE));
                    emitChangeLog(ChangeLog.of(mergeData, ChangeAction.UPDATE_AFTER));
                  }
                  return mergeData;
                } else {
                  return record;
                }
              });
      return CloseableIterable.concat(
              Lists.newArrayList(
                  baseRecords,
                  new CloseableIterable<T>() {
                    @Override
                    public @NotNull CloseableIterator<T> iterator() {
                      if (needChangeLogs) {
                        changeMap
                            .values()
                            .forEach(
                                record -> emitChangeLog(ChangeLog.of(record, ChangeAction.INSERT)));
                      }
                      return CloseableIterator.withClose(changeMap.values().iterator());
                    }

                    @Override
                    public void close() {}
                  }))
          .iterator();
    } else {
      return baseRecords.iterator();
    }
  }

  @Override
  public CloseableIterator<T> readDeletedData(KeyedTableScanTask keyedTableScanTask) {
    Schema changeRequiredSchema = changeRequiredSchema();
    ChangeDataMap<T> changeMap = constructChangeMap(keyedTableScanTask, changeRequiredSchema);
    MixedDeleteFilter<T> deleteFilter =
        createMixedDeleteFilter(
            new NodeFileScanTask(
                ((NodeFileScanTask) keyedTableScanTask).treeNode(), keyedTableScanTask.baseTasks()),
            tableSchema,
            changeRequiredSchema,
            primaryKeySpec,
            structLikeCollections);
    Schema baseRequiredSchema = deleteFilter.requiredSchema();
    CloseableIterable<T> baseRecords =
        readBaseData(keyedTableScanTask, baseRequiredSchema, deleteFilter);
    Predicate<T> deletedPredicate = deleteFilter.deletedPredicate();
    StructProjection changeProjectRow =
        StructProjection.create(baseRequiredSchema, primaryKeySpec.getPkSchema());
    Function<T, StructLike> asStructLike = this.toStructLikeFunction().apply(baseRequiredSchema);
    CloseableIterable<T> deletedBaseRecords =
        CloseableIterable.filter(
            baseRecords,
            record -> {
              StructLike key = changeProjectRow.copyFor(asStructLike.apply(record));
              if (!deletedPredicate.test(record)) {
                T changeData =
                    deletedDataHandler != null ? changeMap.remove(key) : changeMap.get(key);
                if (changeData != null) {
                  T merged = mergeFunction().merge(record, changeData);
                  if (deletedDataHandler != null) {
                    // Already removed from map, output merged data directly
                    deletedDataHandler.accept(merged);
                    if (needChangeLogs) {
                      emitChangeLog(ChangeLog.of(record, ChangeAction.UPDATE_BEFORE));
                      emitChangeLog(ChangeLog.of(merged, ChangeAction.UPDATE_AFTER));
                    }
                  } else {
                    // Fallback: forcePut back for readData to consume as INSERT
                    changeMap.forcePut(key, merged);
                    if (needChangeLogs) {
                      emitChangeLog(ChangeLog.of(record, ChangeAction.DELETE));
                    }
                  }
                  return true;
                }
                return false;
              } else {
                return true;
              }
            });
    return deletedBaseRecords.iterator();
  }

  public Iterable<ChangeLog<T>> readChangeLogs() {
    Preconditions.checkState(
        needChangeLogs, "Reader does not have the change log reading feature enabled");
    Preconditions.checkState(
        reuseChangeDataCache && changeDataMap != null, "Change data has not been initialed");
    return changeLogs;
  }

  private ChangeDataMap<T> constructChangeMap(
      KeyedTableScanTask keyedTableScanTask, Schema requiredSchema) {
    // Reuse change data map for self-optimizing process
    if (changeDataMap != null && reuseChangeDataCache) {
      return changeDataMap;
    }
    ChangeDataMap<T> changeMap =
        new ChangeDataMap<>(primaryKeySpec.primaryKeyStruct(), mergeFunction());
    CloseableIterable<T> changeRecords =
        CloseableIterable.concat(
            CloseableIterable.transform(
                CloseableIterable.withNoopClose(sortChangeFiles(keyedTableScanTask.changeTasks())),
                fileScanTask -> readFile(fileScanTask, requiredSchema, false)));
    Optional<NodeFilter<T>> changeNodeFilter = createNodeFilter(keyedTableScanTask, requiredSchema);
    StructProjection changeProjectRow =
        StructProjection.create(requiredSchema, primaryKeySpec.getPkSchema());

    if (changeNodeFilter.isPresent()) {
      changeRecords = changeNodeFilter.get().filter(changeRecords);
    }
    Function<T, StructLike> asStructLike =
        this.toNonResueStructLikeFunction().apply(requiredSchema);
    changeRecords.forEach(
        record -> changeMap.put(changeProjectRow.copyFor(asStructLike.apply(record)), record));
    changeDataMap = changeMap;
    return changeDataMap;
  }

  private CloseableIterable<T> readBaseData(
      KeyedTableScanTask keyedTableScanTask,
      Schema requiredSchema,
      MixedDeleteFilter<T> mixedDeleteFilter) {
    CloseableIterable<T> baseRecords =
        CloseableIterable.concat(
            CloseableIterable.transform(
                CloseableIterable.withNoopClose(keyedTableScanTask.baseTasks()),
                fileScanTask -> {
                  mixedDeleteFilter.setCurrentDataPath(fileScanTask.file().path().toString());
                  return readFile(fileScanTask, requiredSchema);
                }));
    Optional<NodeFilter<T>> baseNodeFilter = createNodeFilter(keyedTableScanTask, requiredSchema);
    if (baseNodeFilter.isPresent()) {
      baseRecords = baseNodeFilter.get().filter(baseRecords);
    }
    return baseRecords;
  }

  private List<MixedFileScanTask> sortChangeFiles(List<MixedFileScanTask> changeTasks) {
    changeTasks.sort(
        (task1, task2) -> {
          PrimaryKeyedFile file1 = task1.file();
          PrimaryKeyedFile file2 = task2.file();
          if (file1.transactionId().equals(file2.transactionId())) {
            Long offset1 = getFileOffset(file1);
            Long offset2 = getFileOffset(file2);
            if (offset1 != null && offset2 != null) {
              return offset1.compareTo(offset2);
            }
            // Ensure comparator transitivity when bounds are missing:
            // files with offset come before files without offset
            if (offset1 != null) {
              return -1;
            }
            if (offset2 != null) {
              return 1;
            }
            return 0;
          } else {
            return file1.transactionId().compareTo(file2.transactionId());
          }
        });
    return changeTasks;
  }

  /**
   * Extract the file offset from a file's lower bounds. Returns null if bounds are missing or the
   * offset column is not present.
   */
  private Long getFileOffset(PrimaryKeyedFile file) {
    Map<Integer, ByteBuffer> lowerBounds = file.lowerBounds();
    if (lowerBounds == null) {
      return null;
    }
    ByteBuffer buffer = lowerBounds.get(MetadataColumns.FILE_OFFSET_FILED_ID);
    if (buffer == null) {
      return null;
    }
    return Conversions.fromByteBuffer(Types.LongType.get(), buffer);
  }

  private Schema changeRequiredSchema() {
    Set<Integer> projectedIds = TypeUtil.getProjectedIds(projectedSchema);
    Set<Integer> primaryKeyIds = primaryKeySpec.primaryKeyIds();
    List<Types.NestedField> columns = Lists.newArrayList(projectedSchema.columns());
    for (Integer fieldId : primaryKeyIds) {
      if (!projectedIds.contains(fieldId)) {
        Types.NestedField field = tableSchema.asStruct().field(fieldId);
        Preconditions.checkArgument(field != null, "Cannot find required field for ID %s", fieldId);
        columns.add(field);
      }
    }
    columns.add(MetadataColumns.TRANSACTION_ID_FILED);
    columns.add(MetadataColumns.FILE_OFFSET_FILED);

    return new Schema(columns);
  }

  protected abstract MergeFunction<T> mergeFunction();

  protected abstract Function<Schema, Function<T, StructLike>> toNonResueStructLikeFunction();

  public static class ChangeLog<T> {
    private final T changeData;
    private final ChangeAction changeAction;

    private ChangeLog(T changeData, ChangeAction changeAction) {
      this.changeData = changeData;
      this.changeAction = changeAction;
    }

    public static <T> ChangeLog<T> of(T changeData, ChangeAction changeAction) {
      return new ChangeLog<>(changeData, changeAction);
    }

    public T getChangeData() {
      return changeData;
    }

    public ChangeAction getChangeAction() {
      return changeAction;
    }
  }
}
