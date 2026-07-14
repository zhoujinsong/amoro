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

import org.apache.amoro.data.PrimaryKeyedFile;
import org.apache.amoro.io.writer.GenericTaskWriters;
import org.apache.amoro.io.writer.MixedTreeNodePosDeleteWriter;
import org.apache.amoro.io.writer.RecordWithAction;
import org.apache.amoro.table.MixedTable;
import org.apache.amoro.utils.MixedTableUtil;
import org.apache.commons.lang3.ArrayUtils;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.deletes.PositionDelete;
import org.apache.iceberg.io.CloseableIterator;
import org.apache.iceberg.io.DeleteWriteResult;
import org.apache.iceberg.io.FileAppenderFactory;
import org.apache.iceberg.io.FileWriter;
import org.apache.iceberg.io.TaskWriter;

import java.io.IOException;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;

public class MixedIcebergRewriteExecutor extends AbstractRewriteFilesExecutor {

  private TaskWriter<Record> sharedDataWriter;

  public MixedIcebergRewriteExecutor(
      RewriteFilesInput input, MixedTable table, Map<String, String> properties) {
    super(input, table, properties);
  }

  @Override
  protected void doExecute() {
    // Create shared data writer upfront so that readDeletedData can output merged data directly
    if (!ArrayUtils.isEmpty(input.rewrittenDataFiles())
        || !ArrayUtils.isEmpty(input.rePosDeletedDataFiles())) {
      sharedDataWriter = dataWriter();
      final TaskWriter<Record> writer = sharedDataWriter;
      // Set handler: merged data from position-deleted records is written directly to data writer
      ((MixedIcebergOptimizingDataReader) dataReader)
          .setDeletedDataHandler(
              record -> {
                try {
                  writer.write(record);
                } catch (IOException e) {
                  throw new RuntimeException(e);
                }
              });
    }

    // Set up change log streaming if enabled
    TaskWriter<Record> changeLogWriter = null;
    if (needChangeLogs()) {
      changeLogWriter = changeWriter();
      final TaskWriter<Record> clWriter = changeLogWriter;
      ((MixedIcebergOptimizingDataReader) dataReader)
          .setChangeLogConsumer(
              changeLog -> {
                try {
                  clWriter.write(
                      RecordWithAction.of(changeLog.getChangeData(), changeLog.getChangeAction()));
                } catch (IOException e) {
                  throw new RuntimeException(e);
                }
              });
    }

    try {
      super.doExecute();
    } finally {
      // Collect data files from shared writer
      if (sharedDataWriter != null) {
        try {
          outputDataFiles.addAll(Arrays.asList(sharedDataWriter.dataFiles()));
        } catch (IOException e) {
          throw new RuntimeException(e);
        } finally {
          try {
            sharedDataWriter.close();
          } catch (IOException e) {
            throw new RuntimeException(e);
          }
        }
      }
      // Collect change log files
      if (changeLogWriter != null) {
        try {
          outputDataFiles.addAll(Arrays.asList(changeLogWriter.dataFiles()));
        } catch (IOException e) {
          throw new RuntimeException(e);
        } finally {
          try {
            changeLogWriter.close();
          } catch (IOException e) {
            throw new RuntimeException(e);
          }
        }
      }
    }
  }

  /**
   * Override to use the shared data writer instead of creating a new one. The data files are
   * collected in doExecute's finally block.
   */
  @Override
  protected List<DataFile> rewriterDataFiles() throws Exception {
    try (CloseableIterator<Record> records = dataReader.readData().iterator()) {
      while (records.hasNext()) {
        sharedDataWriter.write(records.next());
      }
    }
    return Collections.emptyList();
  }

  @Override
  protected OptimizingDataReader dataReader() {
    return new MixedIcebergOptimizingDataReader(
        table, structLikeCollections, input, needChangeLogs());
  }

  @Override
  protected FileWriter<PositionDelete<Record>, DeleteWriteResult> posWriter() {
    FileAppenderFactory<Record> appenderFactory = fullMetricAppenderFactory(table.spec());
    return new MixedTreeNodePosDeleteWriter<>(
        appenderFactory,
        deleteFileFormat(),
        partition(),
        io,
        encryptionManager(),
        getTransactionId(input.rePosDeletedDataFilesForMixed()),
        baseLocation(),
        table.spec());
  }

  @Override
  protected TaskWriter<Record> dataWriter() {
    return GenericTaskWriters.builderFor(table)
        .withTransactionId(
            table.isKeyedTable() ? getTransactionId(input.rewrittenDataFilesForMixed()) : null)
        .withTaskId(0)
        .withTargetFileSize(targetSize())
        .buildBaseWriter();
  }

  private TaskWriter<Record> changeWriter() {
    return GenericTaskWriters.builderFor(table)
        .withTransactionId(
            table.isKeyedTable() ? getTransactionId(input.rewrittenDataFilesForMixed()) : null)
        .withTaskId(0)
        .withTargetFileSize(targetSize())
        .buildChangeWriter();
  }

  private long getTransactionId(List<PrimaryKeyedFile> dataFiles) {
    return dataFiles.stream().mapToLong(PrimaryKeyedFile::transactionId).max().orElse(0L);
  }

  private String baseLocation() {
    if (table.isKeyedTable()) {
      return table.asKeyedTable().baseTable().location();
    } else {
      return table.asUnkeyedTable().location();
    }
  }

  protected boolean needChangeLogs() {
    return MixedTableUtil.needChangeLogs(table);
  }
}
