import { markRaw, reactive, watch } from 'vue'
import { api, ApiError, csrfToken, ensureAuth, refreshAuth, queries, session, uuid } from '../api/client'
import type { components } from '../api/schema'

export type Transfer = components['schemas']['Transfer']
type Part = components['schemas']['PartReceipt']
type Parts = components['schemas']['PartsPage']
type Input = components['schemas']['UploadInput']
export interface UploadJob {
  client: string; created: string; owner: string; bucket: string; input: Input; file?: File; transfer?: Transfer
  state: 'queued' | 'checking' | 'uploading' | 'paused' | 'completing' | 'completed' | 'failed' | 'aborted'
  accepted: number; sending: number; speed: number; remaining?: number; verified: number; error?: unknown
  controller: AbortController; running: boolean; paused: boolean; checkCompletion?: boolean
}
export const uploads = reactive<UploadJob[]>([])
type HashTask = { resolve: (value: string) => void; reject: (error: unknown) => void; cleanup: () => void }
const workers: { worker: Worker; tasks: Map<number, HashTask> }[] = []
let sequence = 0
function hash(blob: Blob, signal: AbortSignal, lane = 0): Promise<string> {
  signal.throwIfAborted()
  if (!workers[lane]) {
    const worker = new Worker(new URL('./upload-hash.worker.ts', import.meta.url), { type: 'module' })
    const tasks = new Map<number, HashTask>()
    workers[lane] = { worker, tasks }
    worker.onmessage = ({ data }) => {
      const task = tasks.get(data.id); if (!task) return
      tasks.delete(data.id); task.cleanup()
      if (data.error) task.reject(new ApiError(0, 'FileReadFailed')); else task.resolve(data.hash)
    }
    worker.onerror = () => {
      for (const task of tasks.values()) { task.cleanup(); task.reject(new ApiError(0, 'FileReadFailed')) }
      tasks.clear(); worker.terminate(); delete workers[lane]
    }
  }
  const { worker, tasks } = workers[lane]!
  return new Promise((resolve, reject) => {
    const id = ++sequence
    const abort = () => { tasks.delete(id); worker.postMessage({ id, cancel: true }); reject(signal.reason) }
    signal.addEventListener('abort', abort, { once: true })
    tasks.set(id, { resolve, reject, cleanup: () => signal.removeEventListener('abort', abort) })
    worker.postMessage({ id, blob })
  })
}
function valid(job: UploadJob) { job.controller.signal.throwIfAborted(); if (session.value?.id !== job.owner) throw new ApiError(401, 'Unauthorized') }
function json<T>(job: UploadJob, path: string, body: unknown, format: 'json' | 'response' = 'json'): Promise<T> {
  valid(job)
  return api(path, { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify(body), signal: job.controller.signal }, format)
}
async function send(job: UploadJob, part: number, blob: Blob, digest: string): Promise<Part> {
  await ensureAuth()
  try { return await sendPart(job, part, blob, digest) }
  catch (error) {
    if (!(error instanceof ApiError) || error.code !== 'CsrfTokenMismatch' || !await refreshAuth()) throw error
    return sendPart(job, part, blob, digest)
  }
}
function sendPart(job: UploadJob, part: number, blob: Blob, digest: string): Promise<Part> {
  valid(job)
  return new Promise((resolve, reject) => {
    const xhr = new XMLHttpRequest()
    let loaded = 0
    const abort = () => xhr.abort()
    xhr.open('PUT', `/api/v1/uploads/${job.transfer!.id}/parts/${part}`)
    xhr.timeout = 300_000
    const csrf = csrfToken()
    if (!csrf) { reject(new ApiError(401, 'Unauthorized')); return }
    xhr.setRequestHeader('X-CSRF-Token', csrf)
    xhr.setRequestHeader('X-Content-SHA256', digest)
    xhr.setRequestHeader('Content-Type', 'application/octet-stream')
    xhr.upload.onprogress = event => {
      job.sending += event.loaded - loaded; loaded = event.loaded
    }
    xhr.onload = () => {
      let reply: any
      try { reply = JSON.parse(xhr.responseText) } catch { reject(new ApiError(xhr.status, 'RequestFailed')); return }
      if (xhr.status >= 200 && xhr.status < 300) {
        job.sending -= loaded
        loaded = 0
        job.accepted += blob.size
        resolve(reply)
      } else reject(new ApiError(xhr.status, reply.code || 'RequestFailed', reply.request_id))
    }
    xhr.onerror = () => reject(new ApiError(0, 'Network'))
    xhr.ontimeout = () => reject(new ApiError(408, 'RequestTimeout'))
    xhr.onabort = () => reject(new DOMException('Aborted', 'AbortError'))
    xhr.onloadend = () => { job.sending -= loaded; job.controller.signal.removeEventListener('abort', abort) }
    job.controller.signal.addEventListener('abort', abort, { once: true })
    xhr.send(blob)
  })
}
async function receiptList(job: UploadJob) {
  const parts: Parts['parts'] = []
  let after = 0
  do {
    const page = await api<Parts>(`/api/v1/uploads/${job.transfer!.id}/parts?after=${after}`, { signal: job.controller.signal })
    parts.push(...page.parts); after = page.next || 0
  } while (after)
  return parts
}
let refreshTimer: number | undefined
function refresh() {
  function invalidate() {
    refreshTimer = undefined
    for (const key of ['transfers', 'objects', 'quota']) queries.invalidateQueries({ queryKey: [key] })
  }
  if (uploads.some(job => job.running)) {
    refreshTimer ??= window.setTimeout(invalidate, 1000)
  } else {
    window.clearTimeout(refreshTimer)
    invalidate()
  }
}

function applyTerminal(job: UploadJob, transfer: Transfer) {
  if (transfer.status !== 'completed' && transfer.status !== 'aborted') return false
  job.transfer = transfer
  job.state = transfer.status
  job.accepted = Number(transfer.received_bytes)
  job.sending = 0
  job.error = undefined
  job.file = undefined
  job.checkCompletion = false
  return true
}

async function checkCompletion(job: UploadJob, retry = false) {
  if (!job.checkCompletion || !job.transfer) return
  const id = job.transfer.id, controller = job.controller
  const current = () => job.checkCompletion && job.controller === controller && !controller.signal.aborted && session.value?.id === job.owner
  try {
    const transfer = await queries.fetchQuery({
      queryKey: ['upload-completion', job.owner, id], staleTime: 0, retry: false,
      queryFn: () => api<Transfer>(`/api/v1/uploads/${id}`, { signal: controller.signal }),
    })
    if (!current()) return
    if (applyTerminal(job, transfer)) { pump(); refresh(); return }
    job.transfer = transfer
    job.state = transfer.status === 'completing' ? 'completing' : 'failed'
  } catch (error) {
    if (current() && error instanceof ApiError && [401, 403, 404].includes(error.status)) {
      job.checkCompletion = false; job.state = 'failed'; job.error = error
    }
  }
  if (retry && current() && job.state === 'completing') {
    window.setTimeout(() => { if (current()) void checkCompletion(job, true) }, 5000)
  }
}

export function syncTransfers(transfers: Transfer[]) {
  const rows = new Map(transfers.map(transfer => [transfer.id, transfer]))
  let finished = false
  for (const job of uploads) {
    const remote = job.transfer && rows.get(job.transfer.id)
    const previous = job.state
    if (remote && applyTerminal(job, remote)) {
      if (previous !== job.state) finished = true
      continue
    }
    if (job.checkCompletion && job.state !== 'completing' && (!remote || remote.status === 'completing')) void checkCompletion(job)
  }
  if (finished) pump()
}

function measureUpload(job: UploadJob, size: number) {
  const samples = [{ time: performance.now(), sent: job.accepted }]
  job.speed = 0
  job.remaining = undefined
  return window.setInterval(() => {
    const time = performance.now()
    const sent = Math.min(size, job.accepted + job.sending)
    // Retries can rewind a part. Count only new progress across both workers.
    samples.push({ time, sent: Math.max(sent, samples[samples.length - 1].sent) })
    while (samples.length > 2 && samples[1].time <= time - 5000) samples.shift()
    const first = samples[0], last = samples[samples.length - 1]
    job.speed = (last.sent - first.sent) * 1000 / (last.time - first.time)
    job.remaining = job.speed > 0 ? Math.ceil((size - sent) / job.speed) : undefined
  }, 1000)
}

function slotsFor(job: UploadJob) { return Number(job.input.size) <= 1024 * 1024 ? 1 : 2 }

async function run(job: UploadJob, slots: number) {
  job.running = true; job.checkCompletion = false; job.error = undefined; job.controller = markRaw(new AbortController())
  try {
    valid(job)
    let transfer: Transfer, created = false
    if (job.transfer) {
      transfer = await api<Transfer>(`/api/v1/uploads/${job.transfer.id}`, { signal: job.controller.signal })
    } else {
      const response = await json<Response>(job, `/api/v1/buckets/${job.bucket}/uploads`, job.input, 'response')
      transfer = await response.json() as Transfer
      created = response.status === 201 && transfer.parts === 0
    }
    job.transfer = transfer
    if (applyTerminal(job, transfer)) return
    if (transfer.status === 'completing') { job.state = 'completing'; job.checkCompletion = true; return }
    if (transfer.status !== 'active') throw new ApiError(409, 'OperationAborted')
    const file = job.file!, size = Number(transfer.part_size), total = Math.max(1, Math.ceil(file.size / size))
    const received = created ? [] : await receiptList(job), receipts = new Map<number, Part>()
    job.accepted = 0; job.verified = 0; job.state = 'checking'
    let cursor = 0, mismatch: unknown
    async function verify(lane: number) {
      try {
        while (!job.paused && !mismatch && cursor < received.length) {
          valid(job)
          const part = received[cursor++]!
          const blob = file.slice((part.number - 1) * size, part.number * size)
          if (blob.size !== Number(part.size) || !part.sha256 || await hash(blob, job.controller.signal, lane) !== part.sha256) throw new ApiError(409, 'ResumeMismatch')
          receipts.set(part.number, { number: part.number, etag: part.etag, sha256: part.sha256 }); job.accepted += blob.size; job.verified++
        }
      } catch (error) { mismatch ??= error }
    }
    if (slots === 2 && received.length > 1 && navigator.hardwareConcurrency > 1) {
      const checks = [verify(0), verify(1)], secondary = workers[1]
      try { await Promise.all(checks) }
      finally { if (secondary && workers[1] === secondary) { secondary.worker.terminate(); delete workers[1] } }
    } else await verify(0)
    if (mismatch) throw mismatch
    if (job.paused) { job.state = 'paused'; return }
    job.state = 'uploading'
    let next = 1, failure: unknown
    async function partWorker() {
      while (!job.paused && !failure) {
        const number = next++; if (number > total) return; if (receipts.has(number)) continue
        try {
          valid(job)
          const blob = file.slice((number - 1) * size, number * size), digest = await hash(blob, job.controller.signal)
          if (job.paused) return
          for (let attempt = 0; ; attempt++) {
            try { receipts.set(number, await send(job, number, blob, digest)); break }
            catch (error) {
              if (!(error instanceof ApiError) || ![0, 408, 429, 503].includes(error.status) || attempt >= 2 || job.paused) throw error
              await new Promise(resolve => setTimeout(resolve, 1000 * 2 ** attempt)); valid(job)
            }
          }
        } catch (error) { failure = error }
      }
    }
    const meter = measureUpload(job, file.size)
    try { if (slots === 1) await partWorker(); else await Promise.all([partWorker(), partWorker()]) }
    finally { window.clearInterval(meter) }
    if (failure) throw failure
    if (job.paused) { job.state = 'paused'; return }
    job.state = 'completing'
    const saved = await json<Transfer>(job, `/api/v1/uploads/${job.transfer.id}/complete`, { parts: [...receipts.values()].sort((a, b) => a.number - b.number) })
    if (!applyTerminal(job, saved)) job.checkCompletion = true
  } catch (error) {
    if (job.state === 'completing') { job.checkCompletion = true; job.error = error }
    else if (job.state !== 'aborted' && job.state !== 'completed') { job.state = job.paused ? 'paused' : 'failed'; job.error = error }
  } finally {
    job.running = false
    if (job.checkCompletion) void checkCompletion(job, true)
    pump(); refresh()
  }
}
function pump() {
  let free = 2
  for (const job of uploads) if (job.running) free -= slotsFor(job)
  if (!free) return
  const pending = new Set<string>()
  for (const job of uploads) {
    if (!job.running && (job.state === 'completed' || job.state === 'aborted')) continue
    const key = job.bucket + '/' + job.input.key
    if (pending.has(key)) continue
    pending.add(key)
    if (job.running || job.state !== 'queued' || !job.file || job.paused) continue
    const slots = slotsFor(job)
    if (slots > free) break
    void run(job, slots)
    free -= slots
    if (!free) break
  }
}
export function enqueue(files: File[], bucket: string, prefix: string, publicRead: boolean, overwrite: boolean) {
  if (!session.value) return
  for (const file of files) {
    const client = uuid()
    uploads.push({ client, created: new Date().toISOString(), owner: session.value.id, bucket, file: markRaw(file),
      input: { client_id: client, key: prefix + file.name, file_name: file.name, size: String(file.size), modified_at: file.lastModified, content_type: file.type, public_read: publicRead, overwrite },
      state: 'queued', accepted: 0, sending: 0, speed: 0, verified: 0, controller: markRaw(new AbortController()), running: false, paused: false })
  }
  pump()
}
export function pause(job: UploadJob) { job.paused = true; if (!job.running) { job.state = 'paused'; pump() } }
export function resume(job: UploadJob) { if (job.running || !job.file) return; job.paused = false; job.state = 'queued'; pump() }
export function reselect(transfer: Transfer, file: File) {
  if (file.size !== Number(transfer.expected_size) || file.name !== transfer.file_name) throw new ApiError(409, 'ResumeMismatch')
  let job = uploads.find(job => job.transfer?.id === transfer.id)
  if (job?.running) return
  if (!job) {
    enqueuePaused(transfer, file)
    job = uploads.at(-1)!
  } else { job.file = markRaw(file); job.transfer = transfer }
  resume(job)
}
function enqueuePaused(transfer: Transfer, file: File) {
  uploads.push({ client: uuid(), created: transfer.created_at, owner: session.value!.id, bucket: transfer.bucket_id, transfer, file: markRaw(file),
    input: { client_id: uuid(), key: transfer.object_key, file_name: file.name, size: String(file.size), content_type: file.type, public_read: false, overwrite: false },
    state: 'paused', accepted: Number(transfer.received_bytes), sending: 0, speed: 0, verified: 0, controller: markRaw(new AbortController()), running: false, paused: true })
}
export async function cancel(job?: UploadJob, transfer?: Transfer) {
  if (job) { job.checkCompletion = false; job.paused = true; job.state = 'aborted'; job.controller.abort() }
  const id = transfer?.id || job?.transfer?.id
  try { if (id) await api(`/api/v1/uploads/${id}`, { method: 'DELETE' }); if (job) job.file = undefined }
  catch (error) { if (job) { job.state = 'failed'; job.error = error }; throw error }
  finally { pump(); refresh() }
}
watch(() => session.value?.id, (owner, previous) => {
  if (owner === previous) return
  window.clearTimeout(refreshTimer); refreshTimer = undefined
  for (const job of uploads) { job.paused = true; job.state = 'aborted'; job.controller.abort(); job.file = undefined }
  uploads.splice(0); for (const lane of workers) lane?.worker.terminate(); workers.length = 0
})
window.addEventListener('beforeunload', event => { if (uploads.some(job => job.running)) { event.preventDefault(); event.returnValue = '' } })
