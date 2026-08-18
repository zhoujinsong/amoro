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

package org.apache.amoro.optimizing;

import org.apache.amoro.data.DataFileType;
import org.apache.amoro.data.DataTreeNode;
import org.apache.amoro.data.PrimaryKeyedFile;
import org.apache.amoro.io.reader.AbstractKeyedDataReader;
import org.apache.amoro.io.reader.AbstractMergeDataReader;
import org.apache.amoro.io.reader.GenericMergeDataReader;
import org.apache.amoro.io.reader.GenericReplaceDataReader;
import org.apache.amoro.scan.BasicMixedFileScanTask;
import org.apache.amoro.scan.MixedFileScanTask;
import org.apache.amoro.scan.NodeFileScanTask;
import org.apache.amoro.shade.guava32.com.google.common.base.Preconditions;
import org.apache.amoro.shade.guava32.com.google.common.collect.Sets;
import org.apache.amoro.table.KeyedTable;
import org.apache.amoro.table.MixedTable;
import org.apache.amoro.table.PrimaryKeySpec;
import org.apache.amoro.utils.MixedTableUtil;
import org.apache.amoro.utils.map.StructLikeCollections;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.MetadataColumns;
import org.apache.iceberg.Schema;
import org.apache.iceberg.data.IdentityPartitionConverters;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.CloseableIterator;
import org.apache.iceberg.types.TypeUtil;

import java.io.IOException;
import java.util.List;
import java.util.Set;
import java.util.function.Consumer;
import java.util.stream.Collectors;

public class MixedIcebergOptimizingDataReader implements OptimizingDataReader {
  public static final String NODE_ID = "node-id";
  protected final MixedTable table;

  protected final StructLikeCollections structLikeCollections;

  protected final RewriteFilesInput input;
  protected final boolean needChangeLogs;

  protected AbstractKeyedDataReader<Record> reader;

  public MixedIcebergOptimizingDataReader(
      MixedTable table,
      StructLikeCollections structLikeCollections,
      RewriteFilesInput input,
      boolean needChangeLogs) {
    this.table = table;
    this.structLikeCollections = structLikeCollections;
    this.input = input;
    this.needChangeLogs = needChangeLogs;
  }

  @Override
  public CloseableIterable<Record> readData() {
    AbstractKeyedDataReader<Record> reader = mixedTableDataReader(table.schema());

    // Change returned value by readData  from Iterator to Iterable in future
    CloseableIterator<Record> closeableIterator =
        reader.readData(nodeFileScanTask(input.rewrittenDataFilesForMixed()));
    return wrapIterator2Iterable(closeableIterator);
  }

  @Override
  public CloseableIterable<Record> readDeletedData() {
    Schema schema =
        new Schema(
            MetadataColumns.FILE_PATH,
            MetadataColumns.ROW_POSITION,
            org.apache.amoro.table.MetadataColumns.TREE_NODE_FIELD);

    AbstractKeyedDataReader<Record> reader = mixedTableDataReader(schema);
    return wrapIterator2Iterable(
        reader.readDeletedData(nodeFileScanTask(input.rePosDeletedDataFilesForMixed())));
  }

  public Iterable<AbstractMergeDataReader.ChangeLog<Record>> readChangeLogs() {
    Preconditions.checkState(
        needChangeLogs, "Reader does not have the change log reading feature enabled");
    Preconditions.checkState(reader instanceof AbstractMergeDataReader);
    return ((AbstractMergeDataReader<Record>) reader).readChangeLogs();
  }

  /**
   * Set a consumer to stream change logs as they are generated during {@link #readData()}, instead
   * of buffering them in memory. Must be called before {@link #readData()}.
   */
  public void setChangeLogConsumer(Consumer<AbstractMergeDataReader.ChangeLog<Record>> consumer) {
    // Ensure reader is created first
    AbstractKeyedDataReader<Record> reader = mixedTableDataReader(table.schema());
    if (reader instanceof AbstractMergeDataReader) {
      ((AbstractMergeDataReader<Record>) reader).setChangeLogConsumer(consumer);
    }
  }

  /**
   * Set a handler to output merged data from position-deleted records in readDeletedData. Must be
   * called before readDeletedData. When set, changeDataMap entries are removed immediately during
   * readDeletedData instead of being forcePut back, reducing memory pressure.
   */
  public void setDeletedDataHandler(Consumer<Record> handler) {
    // Ensure reader is created first
    AbstractKeyedDataReader<Record> reader = mixedTableDataReader(table.schema());
    if (reader instanceof AbstractMergeDataReader) {
      ((AbstractMergeDataReader<Record>) reader).setDeletedDataHandler(handler);
    }
  }

  @Override
  public void close() {}

  private Schema requiredSchemaForPartialUpdateTable() {
    Schema schema =
        new Schema(
            MetadataColumns.FILE_PATH,
            MetadataColumns.ROW_POSITION,
            org.apache.amoro.table.MetadataColumns.TREE_NODE_FIELD);
    return TypeUtil.join(table.schema(), schema);
  }

  protected AbstractKeyedDataReader<Record> mixedTableDataReader(Schema requiredSchema) {

    // Reuse reader for partial update tables
    if (MixedTableUtil.isMergeDataFunction(table)) {
      requiredSchema = requiredSchemaForPartialUpdateTable();
      if (reader != null) {
        return reader;
      }
    }

    PrimaryKeySpec primaryKeySpec = PrimaryKeySpec.noPrimaryKey();
    if (table.isKeyedTable()) {
      KeyedTable keyedTable = table.asKeyedTable();
      primaryKeySpec = keyedTable.primaryKeySpec();
    }

    if (MixedTableUtil.isMergeDataFunction(table)) {
      reader = mergeDataReader(requiredSchema, primaryKeySpec);
    } else {
      reader = replaceDataReader(requiredSchema, primaryKeySpec);
    }
    return reader;
  }

  protected AbstractKeyedDataReader<Record> mergeDataReader(
      Schema requiredSchema, PrimaryKeySpec primaryKeySpec) {
    return new GenericMergeDataReader(
        table.io(),
        table.schema(),
        requiredSchema,
        primaryKeySpec,
        table.properties().get(org.apache.iceberg.TableProperties.DEFAULT_NAME_MAPPING),
        false,
        IdentityPartitionConverters::convertConstant,
        false,
        structLikeCollections,
        true,
        needChangeLogs,
        table.properties());
  }

  protected AbstractKeyedDataReader<Record> replaceDataReader(
      Schema requiredSchema, PrimaryKeySpec primaryKeySpec) {
    return new GenericReplaceDataReader(
        table.io(),
        table.schema(),
        requiredSchema,
        primaryKeySpec,
        table.properties().get(org.apache.iceberg.TableProperties.DEFAULT_NAME_MAPPING),
        false,
        IdentityPartitionConverters::convertConstant,
        false,
        structLikeCollections);
  }

  private NodeFileScanTask nodeFileScanTask(List<PrimaryKeyedFile> dataFiles) {
    List<DeleteFile> posDeleteList = input.positionDeleteForMixed();

    boolean includeChangeData =
        dataFiles.stream().anyMatch(file -> DataFileType.CHANGE_FILE.equals(file.type()));
    Set<PrimaryKeyedFile> allTaskFiles = Sets.newHashSet(dataFiles);
    allTaskFiles.addAll(input.equalityDeleteForMixed());

    List<MixedFileScanTask> fileScanTasks =
        allTaskFiles.stream()
            .map(file -> new BasicMixedFileScanTask(file, posDeleteList, table.spec()))
            .collect(Collectors.toList());
    String nodeId = input.getOptions().get(NODE_ID);
    if (nodeId == null) {
      throw new IllegalArgumentException("Node id is null");
    }
    NodeFileScanTask nodeFileScanTask =
        new NodeFileScanTask(DataTreeNode.ofId(Long.parseLong(nodeId)), fileScanTasks);
    nodeFileScanTask.setIncludeChangeDataRecords(includeChangeData);
    return nodeFileScanTask;
  }

  private CloseableIterable<Record> wrapIterator2Iterable(CloseableIterator<Record> iterator) {
    return new CloseableIterable<Record>() {
      @Override
      public CloseableIterator<Record> iterator() {
        return iterator;
      }

      @Override
      public void close() throws IOException {
        iterator.close();
      }
    };
  }
}
