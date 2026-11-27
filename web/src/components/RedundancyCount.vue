<script setup lang="ts">
import { computed } from 'vue'
import { useQuery } from '@tanstack/vue-query'
import { RefreshCw } from 'lucide-vue-next'
import { api } from '../api/client'
import type { components } from '../api/schema'
import { date, locale, t } from '../app/i18n'
import ErrorNotice from './ErrorNotice.vue'

type Link = components['schemas']['RedundancyLink']
const props = defineProps<{ url: string; link: Link }>()
const available = computed(() => !['paused', 'pausing', 'reconciling', 'removing'].includes(props.link.status))
const count = useQuery({
  queryKey: computed(() => ['redundancy-confirmed', props.url, props.link.revision]),
  queryFn: async ({ signal }) => (await api<Link>(props.url, { signal })).confirmed ?? null,
  enabled: false,
  retry: false,
})
const sampledAt = computed(() => new Date(count.dataUpdatedAt.value).toISOString())
</script>

<template>
  <div class="redundancy-count">
    <dt>{{ t('redundancyConfirmed') }}</dt>
    <dd v-if="available" :aria-busy="count.isFetching.value">
      <span v-if="count.dataUpdatedAt.value">{{ count.data.value?.toLocaleString(locale) ?? '—' }}</span>
      <button type="button" class="text-button" :disabled="count.isFetching.value" @click="count.refetch()">
        <RefreshCw :size="13" aria-hidden="true" />{{ t('redundancyCountObjects') }}
      </button>
      <time v-if="count.dataUpdatedAt.value" class="field-help" :datetime="sampledAt">{{ t('redundancyCountAt', { time: date(sampledAt) }) }}</time>
      <ErrorNotice v-if="count.error.value" :error="count.error.value" />
    </dd>
    <dd v-else>—</dd>
  </div>
</template>

<style scoped>
.redundancy-count dd { display: flex; flex-wrap: wrap; align-items: baseline; gap: 4px 8px; }
.redundancy-count time { flex-basis: 100%; font-weight: normal; }
</style>
