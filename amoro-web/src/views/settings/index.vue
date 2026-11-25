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
import { reactive, ref, watch } from 'vue'
import { useRoute, useRouter } from 'vue-router'
import { useI18n } from 'vue-i18n'
import ContainerSettings from './components/ContainerSettings.vue'
import type { IColumns, IKeyAndValue } from '@/types/common.type'
import { getSystemSetting } from '@/services/setting.services'
import { usePageScroll } from '@/hooks/usePageScroll'

const { t } = useI18n()
const router = useRouter()
const route = useRoute()
const { pageScrollRef } = usePageScroll()
const loading = ref<boolean>(false)
const systemSettingArray = reactive<IKeyAndValue[]>([])

const basicColumns: IColumns[] = reactive([
  { title: t('key'), dataIndex: 'key', width: 340, ellipsis: true },
  { title: t('value'), dataIndex: 'value' },
])
const tabMap = {
  system: { title: t('systemSetting'), key: 'system' },
  container: { title: t('containerSetting'), key: 'container' },
}
const activeKeyTab = ref<string>(tabMap.system.key)
watch(
  () => route,
  (val) => {
    activeKeyTab.value = val.query?.tab as string || tabMap.system.key
    onChangeTab(activeKeyTab.value)
  },
  {
    immediate: true,
  },
)
async function getSystemSettingInfo() {
  try {
    loading.value = true
    const res = await getSystemSetting()
    if (!res)
      return

    systemSettingArray.length = 0
    Object.keys(res).forEach((key) => {
      systemSettingArray.push({
        key,
        value: res[key],
      })
    })
  }
  finally {
    loading.value = false
  }
}
function onChangeTab(key: string) {
  const query = { ...route.query }
  query.tab = key
  router.replace({ query: { ...query } })
  getSettingInfo()
}
function getSettingInfo() {
  if (activeKeyTab.value === tabMap.system.key) {
    getSystemSettingInfo()
  }
}
</script>

<template>
  <div ref="pageScrollRef" class="page-scroll">
    <div class="setting-wrap">
      <a-tabs v-model:activeKey="activeKeyTab" @change="onChangeTab">
        <a-tab-pane :key="tabMap.system.key" :tab="tabMap.system.title">
          <div class="system-setting">
            <a-table
              v-if="systemSettingArray.length"
              row-key="key"
              :columns="basicColumns"
              :data-source="systemSettingArray"
              :pagination="false"
            />
          </div>
        </a-tab-pane>
        <a-tab-pane :key="tabMap.container.key" :tab="tabMap.container.title">
          <ContainerSettings />
        </a-tab-pane>
      </a-tabs>
    </div>
  </div>
  <u-loading v-if="loading" />
</template>

<style lang="less" scoped>
.page-scroll {
  height: 100%;
  overflow-y: auto;
}
 .setting-wrap {
   height: 100%;
   padding: 16px 24px;
  h1,h2,h3 {
    font-weight: 500;
  }
  h1 {
    font-size: 16px;
  }
  h3 {
    font-size: 14px;
  }
}
</style>
