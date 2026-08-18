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

<<<<<<<< HEAD:amoro-common/src/main/java/org/apache/amoro/utils/ThrowableFunction.java
package org.apache.amoro.utils;

@FunctionalInterface
public interface ThrowableFunction<T, R> {

  R apply(T t) throws Exception;
========
package org.apache.amoro.spark;

import org.apache.amoro.spark.util.ExpressionHelper;

public class Spark34Adapter implements SparkAdapter {
  ExpressionHelper expressionHelper = new ExpressionHelper();

  @Override
  public ExpressionHelper expressions() {
    return expressionHelper;
  }
>>>>>>>> tencent-master:amoro-format-mixed/amoro-mixed-spark/v3.4/amoro-mixed-spark-3.4/src/main/java/org/apache/amoro/spark/Spark34Adapter.java
}
