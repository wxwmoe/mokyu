<script setup lang="ts">
import { computed } from 'vue'
import { ArrowUpRight, CircleCheck, Clock, CloudCheck, FileCheck2, Pause, Play, X } from 'lucide-vue-next'
import { ApiError, bytes } from '../api/client'
import { errorText } from '../app/feedback'
import { date, t } from '../app/i18n'
import { pause, resume, type Transfer, type UploadJob } from '../app/uploads'
import FileIcon from './FileIcon.vue'

const row = defineProps<{ job?: UploadJob; transfer?: Transfer; bucketName?: string }>()
const emit = defineEmits<{ reselect: [transfer: Transfer]; remove: [] }>()
const name = computed(() => row.transfer?.object_key || row.job?.input.key || '')
const status = computed(() => row.job?.state || row.transfer?.status || 'active')
function needsFile(job: UploadJob) { return job.error instanceof ApiError && ['ResumeMismatch', 'FileReadFailed'].includes(job.error.code) }
const progress = computed(() => { const size = Number(row.transfer?.expected_size || row.job?.input.size); const sent = row.job ? row.job.accepted + row.job.sending : Number(row.transfer?.received_bytes); return size > 0 ? Math.min(100, 100 * sent / size) : (status.value === 'completed' ? 100 : 0) })
function remainingTime(seconds?: number) {
  if (seconds == null) return '—'
  const hours = Math.floor(seconds / 3600)
  const minutes = Math.floor(seconds / 60) % 60
  const tail = String(seconds % 60).padStart(2, '0')
  return hours ? `${hours}:${String(minutes).padStart(2, '0')}:${tail}` : `${minutes}:${tail}`
}
</script>
<template>
  <article class="transfer-row" :data-state="status">
    <FileIcon :name="name" /><div class="transfer-main"><div class="transfer-heading"><strong>{{ name.split('/').pop() }}</strong><span class="badge"><CircleCheck v-if="status === 'completed'" :size="12" /><Clock v-else :size="12" />{{ t('transfer_' + status) }}</span></div>
      <div class="transfer-context"><RouterLink :to="'/media/' + (row.transfer?.bucket_id || row.job?.bucket)">{{ row.transfer?.bucket_name || row.bucketName }}<ArrowUpRight :size="11" /></RouterLink><span v-if="row.transfer">{{ row.transfer.owner }} · {{ row.transfer.source === 'web' ? t('browserUpload') : 'S3' }}</span></div>
      <template v-if="!['completed', 'aborted'].includes(status)"><div class="transfer-progress" role="progressbar" :aria-label="name" :aria-valuenow="Math.round(progress)" :aria-valuemin="0" :aria-valuemax="100"><span :style="{ width: progress + '%' }" /></div><div class="transfer-detail"><span>{{ bytes(row.job ? row.job.accepted + row.job.sending : Number(row.transfer?.received_bytes || 0)) }}<template v-if="row.transfer?.expected_size || row.job"> / {{ bytes(Number(row.transfer?.expected_size || row.job?.input.size)) }}</template></span><span v-if="row.job?.state === 'checking'">{{ t('verifiedParts', { count: row.job.verified }) }}</span>
        <span v-else-if="row.job?.state === 'uploading'" class="transfer-estimate">
          <span>{{ row.job.speed ? bytes(row.job.speed) + '/s' : '—' }}</span>
          <span>{{ t('transferTimeLeft', { time: remainingTime(row.job.remaining) }) }}</span>
        </span>
        <span v-else-if="status === 'paused' && row.transfer?.expires_at">{{ t('transferExpires', { date: date(row.transfer.expires_at) }) }}</span></div></template>
      <div v-else-if="status === 'completed'" class="transfer-durability"><CloudCheck v-if="row.transfer?.remote_state === 'stored'" :size="14" /><Clock v-else :size="14" /><span>{{ t('remote_' + (row.transfer?.remote_state || 'pending')) }}</span><span>{{ bytes(Number(row.transfer?.received_bytes || row.job?.input.size || 0)) }}</span></div>
      <p v-if="row.job?.state === 'failed' && row.job.error" class="transfer-error" role="alert">{{ errorText(row.job.error) }}</p>
    </div><div class="transfer-actions">
      <button v-if="row.job && ['queued', 'checking', 'uploading'].includes(row.job.state)" class="icon-button" :disabled="row.job.paused" :aria-label="t(row.job.paused ? 'pausingUpload' : 'pauseUpload')" @click="pause(row.job)"><Pause :size="17" /></button>
      <button v-else-if="row.job?.file && ['paused', 'failed'].includes(row.job.state) && !needsFile(row.job)" class="icon-button" :disabled="row.job.running" :aria-label="t('resumeUpload')" @click="resume(row.job)"><Play :size="17" /></button>
      <button v-if="row.transfer?.can_resume && !row.job?.running && (!row.job?.file || row.job?.state === 'failed')" :aria-label="t('reselectFile')" @click="emit('reselect', row.transfer)"><FileCheck2 :size="16" /><span>{{ t('reselectFile') }}</span></button>
      <button v-if="!['completed', 'completing', 'aborted'].includes(status)" class="icon-button" :aria-label="t('cancelUpload')" @click="emit('remove')"><X :size="17" /></button>
    </div>
  </article>
</template>
