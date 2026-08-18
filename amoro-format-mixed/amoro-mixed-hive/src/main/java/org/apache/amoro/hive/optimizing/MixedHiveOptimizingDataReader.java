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

package org.apache.amoro.hive.optimizing;

import org.apache.amoro.hive.io.reader.MixedHiveGenericMergeDataReader;
import org.apache.amoro.hive.io.reader.MixedHiveGenericReplaceDataReader;
import org.apache.amoro.io.reader.AbstractKeyedDataReader;
import org.apache.amoro.optimizing.MixedIcebergOptimizingDataReader;
import org.apache.amoro.optimizing.RewriteFilesInput;
import org.apache.amoro.table.MixedTable;
import org.apache.amoro.table.PrimaryKeySpec;
import org.apache.amoro.utils.map.StructLikeCollections;
import org.apache.iceberg.Schema;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.data.IdentityPartitionConverters;
import org.apache.iceberg.data.Record;

/**
 * This class is a temporary implementation, as readData and readDeleteData need to read the delete
 * file twice. Later on, it will be changed to read the delete file only once. Can read both
 * Mixed-hive and Mixed-iceberg format.
 */
public class MixedHiveOptimizingDataReader extends MixedIcebergOptimizingDataReader {

  public MixedHiveOptimizingDataReader(
      MixedTable table,
      StructLikeCollections structLikeCollections,
      RewriteFilesInput input,
      boolean needChangeLogs) {
    super(table, structLikeCollections, input, needChangeLogs);
  }

  @Override
  protected AbstractKeyedDataReader<Record> mergeDataReader(
      Schema requiredSchema, PrimaryKeySpec primaryKeySpec) {
    return new MixedHiveGenericMergeDataReader(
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
        false,
        table.properties());
  }

  @Override
  protected AbstractKeyedDataReader<Record> replaceDataReader(
      Schema requiredSchema, PrimaryKeySpec primaryKeySpec) {
    return new MixedHiveGenericReplaceDataReader(
        table.io(),
        table.schema(),
        requiredSchema,
        primaryKeySpec,
        table.properties().get(TableProperties.DEFAULT_NAME_MAPPING),
        false,
        IdentityPartitionConverters::convertConstant,
        false,
        structLikeCollections);
  }
}
