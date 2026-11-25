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

import request from '@/utils/request'

export function getOptimizerGroups() {
  return request.get('api/ams/v1/optimize/optimizerGroups')
}

export function getOptimizerAction() {
  return request.get('api/ams/v1/optimize/actions')
}

export function getOptimizerTableList(
  params: {
    optimizerGroup: string
    dbSearchInput: string
    tableSearchInput: string
    page: number
    pageSize: number
    actions: string[]
  },
) {
  const { optimizerGroup, dbSearchInput, tableSearchInput, page, pageSize, actions } = params
  return request.get(`api/ams/v1/optimize/optimizerGroups/${optimizerGroup}/tables`, { params: { dbSearchInput, tableSearchInput, page, pageSize, actions } })
}

export function getOptimizerResourceList(
  params: {
    optimizerGroup: string
    page: number
    pageSize: number
  },
) {
  const { optimizerGroup, page, pageSize } = params
  return request.get(`api/ams/v1/optimize/optimizerGroups/${optimizerGroup}/optimizers`, { params: { page, pageSize } })
}

export function getQueueResourceInfo(
  optimizerGroup: string,
) {
  return request.get(`api/ams/v1/optimize/optimizerGroups/${optimizerGroup}/info`)
}

export function scaleoutResource(
  params: {
    optimizerGroup: string
    parallelism: number
  },
) {
  const { optimizerGroup, parallelism } = params
  return request.post(`api/ams/v1/optimize/optimizerGroups/${optimizerGroup}/optimizers`, { parallelism })
}

export function createOptimizerResource(
  params: {
    optimizerGroup: string
    parallelism: number
  },
) {
  const { optimizerGroup, parallelism } = params
  return request.post(`api/ams/v1/optimize/optimizers`, { optimizerGroup, parallelism })
}

export function releaseResource(
  params: {
    optimizerGroup: string
    jobId: string
  },
) {
  const { jobId } = params
  return request.delete(`api/ams/v1/optimize/optimizers/${jobId}`)
}

export async function getResourceGroupsListAPI() {
  const result = await request.get('api/ams/v1/optimize/resourceGroups')
  return result
}

export async function getGroupContainerListAPI() {
  const result = await request.get('api/ams/v1/optimize/containers/get')
  return result
}

export function addResourceGroupsAPI(params: { name: string, container: string, properties: { [prop: string]: string } }) {
  return request.post('api/ams/v1/optimize/resourceGroups', params)
}

export function updateResourceGroupsAPI(params: { name: string, container: string, properties: { [prop: string]: string } }) {
  return request.put('api/ams/v1/optimize/resourceGroups', params)
}

export function groupDeleteCheckAPI(params: { name: string }) {
  return request.get(`/api/ams/v1/optimize/resourceGroups/${params.name}/delete/check`)
}

export function groupDeleteAPI(params: { name: string }) {
  return request.delete(`/api/ams/v1/optimize/resourceGroups/${params.name}`)
}

export interface IOptimizerContainer {
  name: string
  implClass: string
  properties: { [prop: string]: string }
  source: 'FILE' | 'DB'
  referencedGroups: number
  runningResources: number
}

export interface IOptimizerContainerPayload {
  'name': string
  'container-impl': string
  'properties': { [prop: string]: string }
}

export function getOptimizerContainers() {
  return request.get('api/ams/v1/optimize/containers')
}

export function getOptimizerContainer(name: string) {
  return request.get(`api/ams/v1/optimize/containers/${encodeURIComponent(name)}`)
}

export function createOptimizerContainer(params: IOptimizerContainerPayload) {
  return request.post('api/ams/v1/optimize/containers', params)
}

export function updateOptimizerContainer(name: string, params: IOptimizerContainerPayload) {
  return request.put(`api/ams/v1/optimize/containers/${encodeURIComponent(name)}`, params)
}

export function deleteOptimizerContainer(name: string) {
  return request.delete(`api/ams/v1/optimize/containers/${encodeURIComponent(name)}`)
}

export function checkOptimizerContainerDelete(name: string) {
  return request.get(`api/ams/v1/optimize/containers/${encodeURIComponent(name)}/delete/check`)
}

export function validateOptimizerContainer(params: IOptimizerContainerPayload) {
  return request.post('api/ams/v1/optimize/containers/validate', params)
}
