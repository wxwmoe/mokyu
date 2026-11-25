<script setup lang="ts">
import ErrorNotice from './ErrorNotice.vue'
import MirroringProgress from './MirroringProgress.vue'
import { computed, ref, watch } from 'vue'
import { useQuery } from '@tanstack/vue-query'
import { Play, Pause, Download, ArrowUpRight, Copy } from 'lucide-vue-next'
import { api, byteSize, write, params, queries } from '../api/client'
import type { components } from '../api/schema'
import { t, date } from '../app/i18n'
import { report, copy, errorText } from '../app/feedback'
import { taskIcon, replicationReason, taskReplication, taskTitle, taskState, type Job } from '../app/maintenance'
import { taskTone } from '../app/insights'
import UiDialog from './ui/UiDialog.vue'
import UiSelect from './ui/UiSelect.vue'
import MaintenanceConfirm from './MaintenanceConfirm.vue'
import UiListFooter from './ui/UiListFooter.vue'
const props = defineProps<{ id: string }>(), open = defineModel<boolean>('open', { required: true })
const busy = ref(false), confirm = ref(false), code = ref(''), after = ref(''), selected = ref(''), objectAfter = ref<[string, string] | null>(null)
const job = useQuery({ queryKey: ['task', () => props.id], enabled: computed(() => open.value && !!props.id), queryFn: ({ signal }) => api<Job>(`/api/v1/tasks/${props.id}`, { signal }), refetchInterval: q => ['queued', 'running'].includes(q.state.data?.status || '') ? 3000 : false })
const detail = computed(() => (job.data.value?.detail || {}) as Record<string, any>)
const replication = computed(() => job.data.value && taskReplication(job.data.value))
const completionMessages: Record<string, string> = {
  mirroring: 'sourceDone_mirroring', external_test: 'sourceDone_external_test',
  quarantine: 'sourceDone_quarantine', recheck: 'sourceDone_recheck',
}
const technical = computed(() => {
  const data = { ...detail.value }
  delete data.replication
  const rows = [{ label: t('taskIdentifier'), value: props.id }]
  if (replication.value) rows.push({ label: t('taskType'), value: job.data.value!.policy })
  function file(id: string, uuid: string, label: string) {
    if (data[uuid] || data[id] != null) {
      rows.push({ label: t(label), value: data[uuid] || t('taskDatabaseRecord', { id: data[id] }) })
    }
    delete data[id]
    delete data[uuid]
  }
  if (job.data.value?.task_type === 'upload') {
    file('first', 'first_uuid', 'taskFirstChunk')
    file('source_pack_id', 'source_pack_uuid', 'taskSourcePack')
    if (data.stream_id != null) rows.push({ label: t('taskStreamVersion'), value: String(data.stream_id) })
    delete data.stream_id
  } else if (job.data.value?.task_type === 'unpack') {
    file('pack_id', 'pack_uuid', 'source_pack')
  }
  return { rows, rest: Object.keys(data).length ? data : undefined }
})
const issues = useQuery({ queryKey: ['task-issues', () => props.id, code, after], enabled: computed(() => open.value && job.data.value?.task_type === 'integrity' && !detail.value.operation), queryFn: ({ signal }) => api<components['schemas']['IssuePage']>(`/api/v1/tasks/${props.id}/issues?` + params({ code: code.value || undefined, after: after.value || undefined }), { signal }), refetchInterval: computed(() => job.data.value?.status === 'running' ? 5000 : false) })
const related = useQuery({ queryKey: ['issue-objects', () => props.id, selected, objectAfter], enabled: computed(() => open.value && !!selected.value), queryFn: ({ signal }) => api<components['schemas']['IssueObjects']>(`/api/v1/tasks/${props.id}/issues/${selected.value}/objects?` + params({ after: objectAfter.value ? JSON.stringify(objectAfter.value) : undefined }), { signal }) })
const groups = computed(() => [{ value: '', label: t('allIssues') }, ...Object.entries(issues.data.value?.groups || {}).map(([value, count]) => ({ value, label: `${value} (${count})` }))])
watch(() => props.id, () => { code.value = ''; after.value = ''; selected.value = ''; objectAfter.value = null })
watch(code, () => { after.value = ''; selected.value = '' })
watch(selected, () => { objectAfter.value = null })
const quarantine = ref(false), quarantineInput = ref<Record<string, unknown>>({})
function sourceScope(issue: { code: string; detail: unknown }) {
  const source = issue.detail as Record<string, any>
  const id = source?.source === 'raw' ? source.location_id : source?.source === 'pack' ? source.pack_id : source?.encoding_id
  const storage = source?.storage_id || detail.value.storage_id
  return id && storage && ['remote_missing', 'length_mismatch', 'invalid_file_header', 'authentication_failed', 'decompression_failed', 'hash_mismatch'].includes(issue.code) ? { storage_id: storage, source: source.source, id: String(id) } : null
}
function quarantineIssue(issue: { code: string; detail: unknown }) { const scope = sourceScope(issue); if (scope) { quarantineInput.value = scope; quarantine.value = true } }
const summary = computed(() => ['mode', 'phase', 'chunks_checked', 'objects_checked', 'issues', 'candidates', 'bytes', 'unrecognized']
  .filter(key => detail.value[key] != null && !(detail.value.operation === 'mirroring' && key === 'phase'))
  .map(key => {
    const raw = String(detail.value[key])
    if (key === 'phase' && replication.value) return { key, value: t('replicationPhase_' + raw) }
    return { key, value: key === 'bytes' && /^\d+$/.test(raw) ? byteSize(raw) : raw }
  }))
async function change(action: string) { busy.value = true; try { await write(`/api/v1/tasks/${props.id}/actions`, { action }); await job.refetch(); await queries.invalidateQueries({ queryKey: ['maintenance'] }); await queries.invalidateQueries({ queryKey: ['jobs'] }) } catch (e) { report(e) } finally { busy.value = false } }
</script>
<template><UiDialog v-model:open="open" :title="t('taskDetails')" drawer><ErrorNotice v-if="job.error.value" :error="job.error.value" /><template v-if="job.data.value"><div class="task-hero"><span class="policy-icon" :class="taskTone(job.data.value.task_type)"><component :is="taskIcon(job.data.value)" :size="30" /></span><div><h2>{{ taskTitle(job.data.value) }}</h2><p v-if="replication" class="task-route">{{ replication.source }} → {{ replication.target }}</p><span class="badge">{{ taskState(job.data.value) }}</span></div><button class="icon-button" :aria-label="t('copyTaskId')" @click="copy(id)"><Copy :size="16" /></button></div><MirroringProgress v-if="detail.operation === 'mirroring'" :job="job.data.value" /><div v-else-if="replication && detail.progress?.completed != null" class="task-count replication-count"><strong>{{ t(replication.action === 'move' ? 'taskMovedCount' : 'taskCopiedCount', { count: detail.progress.completed }) }}</strong></div><div v-else class="task-count"><strong>{{ job.data.value.processed }}</strong><span>{{ t('itemsProcessed') }}</span></div><p v-if="job.data.value.blocked" class="info-callout">{{ t('blocked_' + job.data.value.blocked) }}</p><p v-if="job.data.value.error && detail.operation !== 'mirroring'" class="error task-error" role="alert">{{ replication ? replicationReason(job.data.value.error) : job.data.value.error }}</p><dl class="facts"><dt>{{ t('taskActor') }}</dt><dd>{{ job.data.value.created_by }} · {{ t('source_' + job.data.value.source) }}</dd><dt>{{ t('created') }}</dt><dd>{{ date(job.data.value.created_at) }}</dd><dt>{{ t('startedAt') }}</dt><dd>{{ job.data.value.started_at ? date(job.data.value.started_at) : '—' }}</dd><dt>{{ t('updated') }}</dt><dd>{{ date(job.data.value.updated_at) }}</dd><template v-if="job.data.value.bucket_id"><dt>{{ t('bucket') }}</dt><dd>{{ job.data.value.bucket_name || job.data.value.bucket_id }}</dd></template><template v-for="row in summary" :key="row.key"><dt>{{ t('job_' + row.key) }}</dt><dd>{{ row.value }}</dd></template></dl>
    <div class="actions"><a v-if="detail.operation === 'external_test'" class="button" :href="`/api/v1/external-tests/${id}`" :download="`external-test-${id}.json`"><Download :size="16" />{{ t('downloadReport') }}</a><button v-if="['queued', 'running'].includes(job.data.value.status)" :disabled="busy || job.data.value.blocked === 'replica_pending'" @click="change('pause')"><Pause :size="16" />{{ t('pauseTask') }}</button><button v-if="!detail.test_stopped && !(detail.operation === 'replication' && ['complete', 'cancelled'].includes(detail.phase)) && ['paused', 'failed'].includes(job.data.value.status)" :disabled="busy || !!job.data.value.blocked" @click="change('resume')"><Play :size="16" />{{ t('resumeTask') }}</button><a v-if="job.data.value.task_type === 'integrity' && !detail.operation && job.data.value.status === 'completed'" class="button" :href="`/api/v1/tasks/${id}/report`" download><Download :size="16" />{{ t('downloadReport') }}</a><button v-if="job.data.value.task_type === 'sweep' && job.data.value.status === 'completed' && detail.dry_run" class="danger" @click="confirm = true">{{ t('reviewSweep') }}</button></div>
    <section v-if="job.data.value.task_type === 'integrity' && !detail.operation" class="detail-section"><div class="section-heading"><h3>{{ t('inspectionIssues') }}</h3><UiSelect v-model="code" :options="groups" :label="t('issueGroup')" /></div><ErrorNotice v-if="issues.error.value" :error="issues.error.value" /><p v-if="issues.data.value && !issues.data.value.items.length" class="field-help">{{ t(job.data.value.status === 'completed' ? 'inspectionClean' : 'noIssuesYet') }}</p><div class="issue-list"><article v-for="issue in issues.data.value?.items" :key="issue.id"><span class="badge">{{ issue.code }}</span><p v-if="issue.object_key" class="break-path">{{ issue.object_key }}</p><p v-if="issue.chunk_id" class="field-help">{{ t('chunkNumber', { id: issue.chunk_id }) }}</p><button v-if="sourceScope(issue)" class="danger" @click="quarantineIssue(issue)">{{ t('quarantineSource') }}</button><button @click="selected = selected === issue.id ? '' : issue.id">{{ t('affectedFiles') }}</button><template v-if="selected === issue.id"><ErrorNotice v-if="related.error.value" :error="related.error.value" /><div class="issue-files"><RouterLink v-for="object in related.data.value?.items" :key="object.bucket_id + object.key" :to="{ path: '/media/' + object.bucket_id, query: { object: object.key, version: object.version } }" @click="open = false">{{ object.bucket }} / {{ object.key }}<ArrowUpRight :size="14" /></RouterLink><p v-if="related.data.value && !related.data.value.items.length" class="field-help">{{ t('noVisibleReferences') }}</p><button v-if="related.data.value?.next_cursor" @click="objectAfter = related.data.value.next_cursor">{{ t('nextPage') }}</button></div></template></article></div><UiListFooter :first="!!after" :next="!!issues.data.value?.next_cursor" @first="after = ''" @next="after = issues.data.value!.next_cursor || ''" /></section>
    <p v-if="completionMessages[detail.operation] && job.data.value.status === 'completed'" class="info-callout">{{ t(completionMessages[detail.operation]) }}</p><details class="task-technical"><summary>{{ t('technicalDetails') }}</summary><dl class="facts"><template v-for="row in technical.rows" :key="row.label"><dt>{{ row.label }}</dt><dd>{{ row.value }}</dd></template></dl><pre v-if="technical.rest">{{ JSON.stringify(technical.rest, null, 2) }}</pre></details>
  </template></UiDialog><MaintenanceConfirm v-model:open="confirm" operation="sweep" :input="{ task_id: id }" /><MaintenanceConfirm v-model:open="quarantine" operation="quarantine" :input="quarantineInput" /></template>

<style scoped>
.task-route { margin: .35rem 0; color: var(--muted); overflow-wrap: anywhere; }
.replication-count strong { font-size: 1.15rem; }
</style>
