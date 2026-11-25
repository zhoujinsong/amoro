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

package org.apache.amoro.server.persistence.mapper;

import org.apache.amoro.server.persistence.converter.Map2StringConverter;
import org.apache.amoro.server.resource.ContainerRecord;
import org.apache.ibatis.annotations.Delete;
import org.apache.ibatis.annotations.Insert;
import org.apache.ibatis.annotations.Param;
import org.apache.ibatis.annotations.Result;
import org.apache.ibatis.annotations.Results;
import org.apache.ibatis.annotations.Select;
import org.apache.ibatis.annotations.Update;

import java.util.List;

/** Persistence access for optimizer containers managed through the REST API. */
public interface ContainerMapper {

  String TABLE_NAME = "optimizer_container";

  @Select("SELECT container_name, impl_class, properties FROM optimizer_container")
  @Results({
    @Result(property = "name", column = "container_name"),
    @Result(property = "implClass", column = "impl_class"),
    @Result(property = "properties", column = "properties", typeHandler = Map2StringConverter.class)
  })
  List<ContainerRecord> selectContainers();

  @Select(
      "SELECT container_name, impl_class, properties FROM optimizer_container"
          + " WHERE container_name = #{name}")
  @Results({
    @Result(property = "name", column = "container_name"),
    @Result(property = "implClass", column = "impl_class"),
    @Result(property = "properties", column = "properties", typeHandler = Map2StringConverter.class)
  })
  ContainerRecord selectContainer(@Param("name") String name);

  @Insert(
      "INSERT INTO optimizer_container (container_name, impl_class, properties, create_time, update_time)"
          + " VALUES (#{container.name}, #{container.implClass},"
          + " #{container.properties, typeHandler=org.apache.amoro.server.persistence.converter.Map2StringConverter},"
          + " CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)")
  void insertContainer(@Param("container") ContainerRecord container);

  @Update(
      "UPDATE optimizer_container SET impl_class = #{container.implClass},"
          + " properties = #{container.properties,"
          + " typeHandler=org.apache.amoro.server.persistence.converter.Map2StringConverter},"
          + " update_time = CURRENT_TIMESTAMP WHERE container_name = #{container.name}")
  void updateContainer(@Param("container") ContainerRecord container);

  @Delete("DELETE FROM optimizer_container WHERE container_name = #{name}")
  void deleteContainer(@Param("name") String name);

  @Select("SELECT COUNT(*) FROM resource_group WHERE container_name = #{name}")
  int countGroupsByContainer(@Param("name") String name);

  @Select("SELECT COUNT(*) FROM resource WHERE container_name = #{name}")
  int countResourcesByContainer(@Param("name") String name);
}
