<!--
Licensed to the Apache Software Foundation (ASF) under one
or more contributor license agreements.  See the NOTICE file
distributed with this work for additional information
regarding copyright ownership.  The ASF licenses this file
to you under the Apache License, Version 2.0 (the
"License"); you may not use this file except in compliance
with the License.  You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
/ -->

<script lang="ts" setup>
import { onMounted, reactive, ref } from 'vue'
import { useI18n } from 'vue-i18n'
import { message } from 'ant-design-vue'
import type { IColumns } from '@/types/common.type'
import {
  checkOptimizerContainerDelete,
  createOptimizerContainer,
  deleteOptimizerContainer,
  getOptimizerContainers,
  updateOptimizerContainer,
  validateOptimizerContainer,
} from '@/services/optimize.service'
import type { IOptimizerContainer, IOptimizerContainerPayload } from '@/services/optimize.service'

const { t } = useI18n()

const IMPL_OPTIONS = [
  { value: 'org.apache.amoro.server.manager.LocalOptimizerContainer' },
  { value: 'org.apache.amoro.server.manager.KubernetesOptimizerContainer' },
  { value: 'org.apache.amoro.server.manager.FlinkOptimizerContainer' },
  { value: 'org.apache.amoro.server.manager.SparkOptimizerContainer' },
]

interface IPropertyRow {
  key: string
  value: string
}

const loading = ref<boolean>(false)
const saving = ref<boolean>(false)
const validating = ref<boolean>(false)
const modalOpen = ref<boolean>(false)
const isEdit = ref<boolean>(false)
const dataSource = reactive<IOptimizerContainer[]>([])
const propertyRows = reactive<IPropertyRow[]>([])
const form = reactive({ name: '', implClass: '' })

const columns: IColumns[] = [
  { title: t('name'), dataIndex: 'name', width: 200 },
  { title: t('implementation'), dataIndex: 'implClass', ellipsis: true },
  { title: t('containerSource'), dataIndex: 'source', width: 110 },
  { title: t('referencedGroups'), dataIndex: 'referencedGroups', width: 140 },
  { title: t('runningResources'), dataIndex: 'runningResources', width: 140 },
  { title: t('action'), dataIndex: 'action', width: 180 },
]
const propertyColumns: IColumns[] = [
  { title: t('key'), dataIndex: 'key', width: 340, ellipsis: true },
  { title: t('value'), dataIndex: 'value' },
]

async function refresh() {
  try {
    loading.value = true
    const res = await getOptimizerContainers()
    dataSource.length = 0
    dataSource.push(...(res || []))
  }
  finally {
    loading.value = false
  }
}

function toPropertyRows(record: IOptimizerContainer): IPropertyRow[] {
  return Object.entries(record.properties || {}).map(([key, value]) => ({ key, value }))
}

function openCreate() {
  isEdit.value = false
  form.name = ''
  form.implClass = ''
  propertyRows.length = 0
  modalOpen.value = true
}

function openEdit(record: IOptimizerContainer) {
  isEdit.value = true
  form.name = record.name
  form.implClass = record.implClass
  propertyRows.length = 0
  propertyRows.push(...toPropertyRows(record))
  modalOpen.value = true
}

function addProperty() {
  propertyRows.push({ key: '', value: '' })
}

function removeProperty(index: number) {
  propertyRows.splice(index, 1)
}

function buildPayload(): IOptimizerContainerPayload {
  const properties: { [prop: string]: string } = {}
  propertyRows.forEach((row) => {
    const key = row.key.trim()
    if (key) {
      properties[key] = row.value
    }
  })
  return {
    'name': form.name.trim(),
    'container-impl': form.implClass.trim(),
    properties,
  }
}

function checkPayload(payload: IOptimizerContainerPayload): boolean {
  if (!payload.name || !payload['container-impl']) {
    message.warning(t('containerRequired'))
    return false
  }
  return true
}

async function save() {
  const payload = buildPayload()
  if (!checkPayload(payload)) {
    return
  }
  try {
    saving.value = true
    if (isEdit.value) {
      await updateOptimizerContainer(form.name, payload)
    }
    else {
      await createOptimizerContainer(payload)
    }
    message.success(t('success'))
    modalOpen.value = false
    await refresh()
  }
  finally {
    saving.value = false
  }
}

async function validate() {
  const payload = buildPayload()
  if (!checkPayload(payload)) {
    return
  }
  try {
    validating.value = true
    await validateOptimizerContainer(payload)
    message.success(t('containerValid'))
  }
  finally {
    validating.value = false
  }
}

async function remove(record: IOptimizerContainer) {
  const canDelete = await checkOptimizerContainerDelete(record.name)
  if (!canDelete) {
    message.warning(t('containerInUse'))
    return
  }
  await deleteOptimizerContainer(record.name)
  message.success(t('success'))
  await refresh()
}

onMounted(() => {
  refresh()
})
</script>

<template>
  <div class="container-settings">
    <div class="toolbar g-mb-16">
      <a-button type="primary" @click="openCreate">
        {{ $t('createContainer') }}
      </a-button>
      <a-button class="g-ml-8" @click="refresh">
        {{ $t('refresh') }}
      </a-button>
      <span class="tip">{{ $t('containerSourceTip') }}</span>
    </div>
    <a-table
      row-key="name" :columns="columns" :data-source="dataSource" :loading="loading"
      :pagination="false"
    >
      <template #bodyCell="{ column, record }">
        <template v-if="column.dataIndex === 'source'">
          <a-tag :color="record.source === 'DB' ? 'blue' : 'default'">
            {{ record.source === 'DB' ? $t('sourceDb') : $t('sourceFile') }}
          </a-tag>
        </template>
        <template v-if="column.dataIndex === 'action'">
          <a-button type="link" size="small" @click="openEdit(record)">
            {{ $t('edit') }}
          </a-button>
          <a-popconfirm
            v-if="record.source === 'DB'" :title="$t('deleteContainerTitle')"
            :ok-text="$t('confirm')" :cancel-text="$t('cancel')" @confirm="remove(record)"
          >
            <a-button type="link" size="small" danger>
              {{ $t('remove') }}
            </a-button>
          </a-popconfirm>
        </template>
      </template>
      <template #expandedRowRender="{ record }">
        <a-table
          row-key="key" :columns="propertyColumns" :data-source="toPropertyRows(record)"
          :pagination="false" size="small"
        />
      </template>
    </a-table>

    <a-modal
      v-model:open="modalOpen" :title="isEdit ? $t('editContainer') : $t('createContainer')"
      :confirm-loading="saving" :width="720" :mask-closable="false" @ok="save"
    >
      <a-form layout="vertical">
        <a-form-item :label="$t('name')" required>
          <a-input v-model:value="form.name" :disabled="isEdit" :placeholder="$t('containerNameTip')" />
        </a-form-item>
        <a-form-item :label="$t('implementation')" required>
          <a-auto-complete
            v-model:value="form.implClass" :options="IMPL_OPTIONS"
            :placeholder="$t('containerImplTip')"
          />
        </a-form-item>
        <a-form-item :label="$t('properties')">
          <div v-for="(row, index) in propertyRows" :key="index" class="property-row">
            <a-input v-model:value="row.key" :placeholder="$t('key')" />
            <a-input v-model:value="row.value" :placeholder="$t('value')" />
            <a-button type="link" danger @click="removeProperty(index)">
              {{ $t('remove') }}
            </a-button>
          </div>
          <a-button type="dashed" block class="g-mt-8" @click="addProperty">
            {{ $t('addProperty') }}
          </a-button>
        </a-form-item>
        <p class="tip">
          {{ $t('containerMaskedTip') }}
        </p>
      </a-form>
      <template #footer>
        <a-button @click="modalOpen = false">
          {{ $t('cancel') }}
        </a-button>
        <a-button :loading="validating" @click="validate">
          {{ $t('validateContainer') }}
        </a-button>
        <a-button type="primary" :loading="saving" @click="save">
          {{ $t('save') }}
        </a-button>
      </template>
    </a-modal>
  </div>
</template>

<style lang="less" scoped>
.container-settings {
  .toolbar {
    display: flex;
    align-items: center;
  }

  .tip {
    margin-left: 12px;
    color: #8c8c8c;
    font-size: 12px;
  }

  .property-row {
    display: flex;
    align-items: center;
    gap: 8px;
    margin-bottom: 8px;

    :deep(.ant-input) {
      flex: 1;
    }
  }
}
</style>
