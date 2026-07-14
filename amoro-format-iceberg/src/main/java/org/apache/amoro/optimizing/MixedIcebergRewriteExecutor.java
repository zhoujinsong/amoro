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
import org.apache.iceberg.data.Record;
import org.apache.iceberg.deletes.PositionDelete;
import org.apache.iceberg.io.DeleteWriteResult;
import org.apache.iceberg.io.FileAppenderFactory;
import org.apache.iceberg.io.FileWriter;
import org.apache.iceberg.io.TaskWriter;

import java.io.IOException;
import java.util.Arrays;
import java.util.List;
import java.util.Map;

public class MixedIcebergRewriteExecutor extends AbstractRewriteFilesExecutor {

  public MixedIcebergRewriteExecutor(
      RewriteFilesInput input, MixedTable table, Map<String, String> properties) {
    super(input, table, properties);
  }

  @Override
  protected void doExecute() {
    TaskWriter<Record> changeLogWriter = null;
    if (needChangeLogs()) {
      changeLogWriter = changeWriter();
      // Set up streaming consumer so change logs are written directly to file
      // instead of being buffered in memory
      final TaskWriter<Record> writer = changeLogWriter;
      ((MixedIcebergOptimizingDataReader) dataReader)
          .setChangeLogConsumer(
              changeLog -> {
                try {
                  writer.write(
                      RecordWithAction.of(changeLog.getChangeData(), changeLog.getChangeAction()));
                } catch (IOException e) {
                  throw new RuntimeException(e);
                }
              });
    }

    try {
      super.doExecute();
    } finally {
      if (changeLogWriter != null) {
        try {
          outputDataFiles.addAll(Arrays.asList(changeLogWriter.dataFiles()));
          changeLogWriter.close();
        } catch (IOException e) {
          throw new RuntimeException(e);
        }
      }
    }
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
