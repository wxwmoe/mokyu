<script setup lang="ts">
import ErrorNotice from '../components/ErrorNotice.vue'
import { computed, ref, watch } from 'vue'
import { useQuery } from '@tanstack/vue-query'
import { UploadCloud, RefreshCw } from 'lucide-vue-next'
import { api, params, type Bucket } from '../api/client'
import type { components } from '../api/schema'
import { syncTransfers, uploads, reselect, cancel, type Transfer, type UploadJob } from '../app/uploads'
import { t } from '../app/i18n'
import { report } from '../app/feedback'
import UploadDialog from '../components/UploadDialog.vue'
import UiSelect from '../components/ui/UiSelect.vue'
import UiDialog from '../components/ui/UiDialog.vue'
import TransferRow from '../components/TransferRow.vue'
import EmptyState from '../components/EmptyState.vue'
import UiListFooter from '../components/ui/UiListFooter.vue'

const state = ref('active'), bucket = ref('all'), pages = ref(['']), add = ref(false), visible = ref(!document.hidden)
const cursor = computed(() => pages.value[pages.value.length - 1])
document.addEventListener('visibilitychange', visibility)
function visibility() { visible.value = !document.hidden }
import { onUnmounted } from 'vue'
onUnmounted(() => document.removeEventListener('visibilitychange', visibility))
const buckets = useQuery({ queryKey: ['buckets'], queryFn: ({ signal }) => api<Bucket[]>('/api/v1/buckets', { signal }) })
const options = computed(() => [{ value: 'all', label: t('allBuckets') }, ...(buckets.data.value || []).map(b => ({ value: b.id, label: b.name }))])
const writable = computed(() => buckets.data.value?.some(b => b.status === 'active' && b.actions.includes('object.write')))
const transfers = useQuery({ queryKey: ['transfers', state, bucket, cursor],
  queryFn: ({ signal }) => api<components['schemas']['TransferPage']>('/api/v1/uploads?' + params({ state: state.value === 'active' ? undefined : state.value, bucket: bucket.value === 'all' ? undefined : bucket.value, after: cursor.value || undefined }), { signal }),
  refetchInterval: computed(() => visible.value ? 5000 : false) })
watch(transfers.dataUpdatedAt, () => syncTransfers(transfers.data.value?.items || []))
interface Row { id: string; time: string; job?: UploadJob; transfer?: Transfer }
function sortTime(utc: string) {
  // The API and browser use UTC with up to nine fractional digits.
  return utc.slice(0, -1).replace('.', '').padEnd(28, '0')
}
function newestFirst(a: Row, b: Row) {
  if (a.time !== b.time) return a.time > b.time ? -1 : 1
  return a.id === b.id ? 0 : a.id > b.id ? -1 : 1
}
const rows = computed(() => {
  const remote = transfers.data.value?.items || []
  const values = new Map<string, Row>(remote.map(transfer => [transfer.id, { id: transfer.id, time: sortTime(transfer.created_at), transfer }]))
  const last = values.get(remote.at(-1)?.id || '')
  for (const job of uploads) {
    if (bucket.value !== 'all' && job.bucket !== bucket.value ||
        state.value === 'active' && ['completed', 'aborted'].includes(job.state) ||
        state.value === 'completed' && job.state !== 'completed') continue
    const id = job.transfer?.id || job.client
    const existing = values.get(id)
    if (existing) {
      existing.job = job
    } else if (!cursor.value) {
      const row = { id, time: sortTime(job.transfer?.created_at || job.created), job, transfer: job.transfer }
      if (job.transfer && transfers.data.value?.next_cursor && last && newestFirst(row, last) >= 0) continue
      values.set(id, row)
    }
  }
  return [...values.values()].sort(newestFirst)
})
watch([state, bucket], () => { pages.value = [''] })
const active = computed(() => uploads.filter(j => ['queued', 'checking', 'uploading', 'completing'].includes(j.state)).length)
const pending = computed(() => rows.value.filter(r => r.transfer?.status === 'completed' && r.transfer.remote_state === 'pending').length)
const picker = ref<HTMLInputElement>(), selected = ref<Transfer>(), removing = ref<Row>(), busy = ref(false)
const confirming = computed({ get: () => !!removing.value, set: v => { if (!v) removing.value = undefined } })
function name(row: Row) { return row.transfer?.object_key || row.job?.input.key || '' }
function choose(transfer: Transfer) { selected.value = transfer; picker.value?.click() }
function picked(event: Event) { const input = event.target as HTMLInputElement; try { if (input.files?.[0] && selected.value) reselect(selected.value, input.files[0]) } catch (error) { report(error) } finally { input.value = '' } }
async function remove() {
  if (!removing.value) return; busy.value = true
  try { await cancel(removing.value.job, removing.value.transfer); removing.value = undefined; await transfers.refetch() } catch (error) { report(error) } finally { busy.value = false }
}
</script>
<template>
  <div class="page-heading"><div><p class="eyebrow">{{ t('uploadEyebrow') }}</p><h1>{{ t('transfers') }}</h1><p>{{ t('transferHint') }}</p></div><div class="heading-actions"><button :disabled="transfers.isFetching.value" :aria-label="t('refresh')" @click="transfers.refetch()"><RefreshCw :size="16" /></button><button v-if="writable" class="primary" @click="add = true"><UploadCloud :size="16" />{{ t('uploadTitle') }}</button></div></div>
  <div class="transfer-banner"><div class="transfer-mascot"><img src="/assets/mokyu-mochi.svg" alt="" width="108" height="98"></div><div><h2>{{ t('transferStory') }}</h2><p>{{ t('transferSafe') }}</p></div><div class="transfer-count"><strong>{{ active }}</strong><span>{{ t('transferSending') }}</span></div><div class="transfer-count remote"><strong>{{ pending }}</strong><span>{{ t('transferWaiting') }}</span></div></div>
  <div class="transfer-toolbar"><UiSelect v-model="state" :label="t('transferFilter')" :options="[{ value: 'active', label: t('transferActive') }, { value: 'completed', label: t('transferFinished') }, { value: 'all', label: t('transferAll') }]" /><UiSelect v-model="bucket" :label="t('bucket')" :options="options" /><span>{{ t('transferScope') }}</span></div>
  <ErrorNotice v-if="transfers.error.value" :error="transfers.error.value" />
  <section class="surface transfer-list">
    <div v-if="transfers.isPending.value" class="skeleton-row" />
    <TransferRow v-for="row in rows" :key="row.id" :job="row.job" :transfer="row.transfer"
      :bucket-name="buckets.data.value?.find(b => b.id === row.job?.bucket)?.name" @reselect="choose" @remove="removing = row" />
    <EmptyState v-if="!transfers.isPending.value && !transfers.error.value && !rows.length" :title="t('transfersEmpty')" :description="t('transfersEmptyHint')" />
    <UiListFooter v-if="transfers.data.value && (cursor || transfers.data.value.next_cursor)" :first="!!cursor" :previous="pages.length > 2" :next="!!transfers.data.value.next_cursor" :summary="t('transferPage', { page: pages.length, count: rows.length })" @first="pages = ['']" @previous="pages.pop()" @next="pages.push(transfers.data.value!.next_cursor!)" />
  </section>
  <p class="field-help transfer-help">{{ t('resumeHint') }}</p>
  <input ref="picker" type="file" hidden :aria-label="t('reselectFile')" @change="picked">
  <UploadDialog v-model:open="add" :buckets="buckets.data.value || []" />
  <UiDialog v-model:open="confirming" :title="t('cancelUpload')" :description="t('cancelUploadHint')" :busy="busy"><p class="object-path">{{ removing && name(removing) }}</p><template #footer><button :disabled="busy" @click="confirming = false">{{ t('keepUpload') }}</button><button class="danger-button" :disabled="busy" @click="remove">{{ t('cancelUpload') }}</button></template></UiDialog>
</template>
