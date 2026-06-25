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

import org.apache.amoro.shade.guava32.com.google.common.collect.Lists;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types;
import org.junit.Assert;
import org.junit.Test;

import java.util.Collections;
import java.util.List;
import java.util.function.BiFunction;

public class TestFieldMergeOperatorCollect {

  private static final Type LIST_OF_STRING = Types.ListType.ofOptional(1, Types.StringType.get());
  private static final Type LIST_OF_INT = Types.ListType.ofOptional(2, Types.IntegerType.get());

  // identity convert functions — Generic path's LIST is already java.util.List
  private static final BiFunction<Type, Object, Object> IDENTITY = (t, v) -> v;

  private FieldMergeOperator.Collect collect(Type listType, boolean distinct) {
    return new FieldMergeOperator.Collect(listType, distinct, IDENTITY, IDENTITY);
  }

  @Test
  public void testApplyBothNull() {
    Assert.assertNull(collect(LIST_OF_STRING, false).apply(null, null));
    Assert.assertNull(collect(LIST_OF_STRING, true).apply(null, null));
  }

  @Test
  public void testApplyOneSideNull() {
    List<String> a = Lists.newArrayList("x", "y");
    Assert.assertEquals(a, collect(LIST_OF_STRING, false).apply(null, a));
    Assert.assertEquals(a, collect(LIST_OF_STRING, false).apply(a, null));
    Assert.assertEquals(a, collect(LIST_OF_STRING, true).apply(null, a));
    Assert.assertEquals(a, collect(LIST_OF_STRING, true).apply(a, null));
  }

  @Test
  public void testNonDistinctConcat() {
    List<String> a = Lists.newArrayList("a", "b");
    List<String> b = Lists.newArrayList("b", "c");
    Object result = collect(LIST_OF_STRING, false).apply(a, b);
    Assert.assertEquals(Lists.newArrayList("a", "b", "b", "c"), result);
  }

  @Test
  public void testDistinctDedupString() {
    List<String> a = Lists.newArrayList("a", "b");
    List<String> b = Lists.newArrayList("b", "c", "a");
    Object result = collect(LIST_OF_STRING, true).apply(a, b);
    // LinkedHashSet preserves insertion order: a, b first; then only c is new
    Assert.assertEquals(Lists.newArrayList("a", "b", "c"), result);
  }

  @Test
  public void testDistinctDedupInteger() {
    List<Integer> a = Lists.newArrayList(1, 2);
    List<Integer> b = Lists.newArrayList(2, 3);
    Object result = collect(LIST_OF_INT, true).apply(a, b);
    Assert.assertEquals(Lists.newArrayList(1, 2, 3), result);
  }

  @Test
  public void testEmptyListInputs() {
    List<String> empty = Collections.emptyList();
    List<String> a = Lists.newArrayList("a");
    Assert.assertEquals(a, collect(LIST_OF_STRING, false).apply(empty, a));
    Assert.assertEquals(a, collect(LIST_OF_STRING, false).apply(a, empty));
    Assert.assertEquals(
        Collections.emptyList(), collect(LIST_OF_STRING, false).apply(empty, empty));
  }

  @Test
  public void testSupportAggregationFunctionTypeCheck() {
    Assert.assertTrue(
        FieldMergeOperators.supportAggregationFunction(LIST_OF_STRING, FieldMergeOperator.COLLECT));
    Assert.assertFalse(
        FieldMergeOperators.supportAggregationFunction(
            Types.StringType.get(), FieldMergeOperator.COLLECT));
    Assert.assertFalse(
        FieldMergeOperators.supportAggregationFunction(
            Types.IntegerType.get(), FieldMergeOperator.COLLECT));
  }

  @Test(expected = IllegalArgumentException.class)
  public void testNonListTypeRejectedAtConstruction() {
    new FieldMergeOperator.Collect(Types.StringType.get(), false, IDENTITY, IDENTITY);
  }
}
