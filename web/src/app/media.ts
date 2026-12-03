import type { components } from '../api/schema'
import { params } from '../api/client'

export type MediaItem = components['schemas']['MediaItem']
export type MediaAction = components['schemas']['MediaAction']
export function mediaUrl(bucket: string, item: MediaItem, action = 'content', preview = false) {
  return `/api/v1/buckets/${bucket}/object/${action}?` + params({ key: item.object_key, version: item.id, ...(action === 'content' ? { preview: String(preview) } : {}) })
}
export function hasThumbnail(item: MediaItem) {
  return ['image/jpeg', 'image/png', 'image/gif', 'image/webp', 'image/avif', 'image/jxl', 'image/heic', 'image/heif'].includes(item.content_type.split(';')[0]!.trim().toLowerCase()) && BigInt(item.size) <= 32n * 1024n * 1024n
}

const thumbnailLimit = 2
const waitingThumbnails: (() => void)[] = []
let activeThumbnails = 0

async function fetchThumbnail(url: string, signal: AbortSignal): Promise<Blob | undefined> {
  signal.throwIfAborted()
  if (activeThumbnails < thumbnailLimit) {
    activeThumbnails++
  } else {
    await new Promise<void>((resolve, reject) => {
      const ready = () => { signal.removeEventListener('abort', abort); resolve() }
      const abort = () => { waitingThumbnails.splice(waitingThumbnails.indexOf(ready), 1); reject(signal.reason) }
      waitingThumbnails.push(ready)
      signal.addEventListener('abort', abort, { once: true })
    })
  }
  try {
    signal.throwIfAborted()
    const response = await fetch(url, { signal, credentials: 'same-origin', cache: 'no-store' })
    if (response.status === 503) {
      await response.body?.cancel().catch(() => {})
      return
    }
    if (!response.ok) throw new Error('ThumbnailUnavailable')
    return await response.blob()
  } finally {
    const next = waitingThumbnails.shift()
    if (next) next()
    else activeThumbnails--
  }
}

export async function thumbnail(url: string, signal: AbortSignal): Promise<Blob> {
  for (let attempt = 0; ; attempt++) {
    const image = await fetchThumbnail(url, signal)
    if (image) return image
    if (attempt === 2) throw new Error('ThumbnailUnavailable')
    signal.throwIfAborted()
    await new Promise<void>((resolve, reject) => {
      const done = () => { signal.removeEventListener('abort', abort); resolve() }
      const timer = setTimeout(done, 500 * (attempt + 1))
      const abort = () => { clearTimeout(timer); reject(signal.reason) }
      signal.addEventListener('abort', abort, { once: true })
    })
  }
}
