import { createHash, randomUUID } from 'node:crypto'
import { readFileSync } from 'node:fs'
import { test, expect } from '@playwright/test'
import en from '../src/locales/i18n.en.js'

test('gallery thumbnails, compact and expanded viewer, safe text and versioned deep link', async ({ page, request }) => {
  const password = (process.env.MOKYU_TEST_PASSWORD || readFileSync(process.env.MOKYU_TEST_PASSWORD_FILE!, 'utf8')).trim()
  const reply = await request.post('/api/v1/auth/login', { headers: { Origin: process.env.MOKYU_TEST_WEB! }, data: { username: 'tester', password } })
  const headers = { Origin: process.env.MOKYU_TEST_WEB!, 'X-CSRF-Token': (await reply.json()).csrf_token }
  await request.put('/api/v1/account', { headers, data: { display_name: '', locale: 'en', theme: 'light', avatar_email: '', avatar_enabled: false } })
  const bucket = (await (await request.get('/api/v1/buckets')).json()).find((b: any) => b.name === 'media')
  const prefix = 'ui-preview-' + randomUUID().slice(0, 8) + '/'
  const picture = readFileSync('public/assets/apple-touch-icon.png')
  const recording = await page.evaluate(async () => {
    const canvas = document.createElement('canvas'); canvas.width = 320; canvas.height = 180
    const ctx = canvas.getContext('2d')!, stream = canvas.captureStream(10)
    const recorder = new MediaRecorder(stream, { mimeType: 'video/webm;codecs=vp8' }), chunks: Blob[] = []
    return new Promise<number[]>(resolve => {
      recorder.ondataavailable = event => chunks.push(event.data)
      recorder.onstop = async () => { stream.getTracks().forEach(track => track.stop()); resolve(Array.from(new Uint8Array(await new Blob(chunks).arrayBuffer()))) }
      recorder.start(); let frame = 0
      const timer = setInterval(() => {
        ctx.fillStyle = '#fcecf3'; ctx.fillRect(0, 0, 320, 180)
        ctx.fillStyle = '#af456e'; ctx.fillRect(frame * 10, 65, 30, 30)
        if (++frame === 20) { clearInterval(timer); recorder.stop() }
      }, 100)
    })
  })
  const files: [string, string, Buffer][] = [['mochi.png', 'image/png', picture], ['readme.txt', 'text/plain', Buffer.from('<script>document.body.remove()</script>\nA little room for love.')], ['motion.webm', 'video/webm', Buffer.from(recording)]]
  files.push(['second.png', 'image/png', picture])
  const errors: string[] = [], requests: string[] = []
  page.on('pageerror', error => errors.push(error.message))
  page.on('console', message => { if (message.type() === 'error' && /Content Security Policy|Refused to/i.test(message.text())) errors.push(message.text()) })
  page.on('request', request => requests.push(request.url()))
  try {
    for (const [name, mime, data] of files) {
      const created = await request.post(`/api/v1/buckets/${bucket.id}/uploads`, { headers, data: { client_id: randomUUID(), key: prefix + name, file_name: name, size: String(data.length), content_type: mime } })
      expect(created.status()).toBe(201)
      const upload = await created.json()
      const part = await request.put(`/api/v1/uploads/${upload.id}/parts/1`, { headers: { ...headers, 'X-Content-SHA256': createHash('sha256').update(data).digest('base64') }, data })
      expect(part.ok()).toBe(true)
      expect((await request.post(`/api/v1/uploads/${upload.id}/complete`, { headers, data: { parts: [await part.json()] } })).ok()).toBe(true)
    }
    await page.goto('/login')
    await page.getByRole('textbox', { name: en.username, exact: true }).fill('tester')
    await page.getByRole('textbox', { name: en.password, exact: true }).fill(password)
    await page.getByRole('button', { name: en.signIn, exact: true }).click()
    await expect(page).toHaveURL(/\/overview$/); await page.goto('/media')
    const location = '/media/' + bucket.id + '?' + new URLSearchParams({ prefix })
    const thumbnailKeys: string[] = []
    await page.route('**/object/thumbnail?**', async route => {
      const key = new URL(route.request().url()).searchParams.get('key')
      if (key?.startsWith(prefix)) {
        thumbnailKeys.push(key)
        if (key === thumbnailKeys[0] && thumbnailKeys.filter(k => k === key).length <= 2) {
          await route.fulfill({ status: 503, body: '' })
          return
        }
      }
      await route.continue()
    })
    await page.goto(location)
    await page.getByRole('button', { name: en.galleryView, exact: true }).click()
    const mochi = page.locator('.gallery-card').filter({ hasText: 'mochi.png' })
    await expect(mochi.locator('img')).toBeVisible()
    await expect(page.locator('.gallery-card').filter({ hasText: 'second.png' }).locator('img')).toBeVisible()
    const first = thumbnailKeys[0]!
    expect(thumbnailKeys.filter(key => key === first)).toHaveLength(3)
    expect(thumbnailKeys.slice(0, thumbnailKeys.lastIndexOf(first)).some(key => key !== first)).toBe(true)
    expect(requests.filter(url => url.includes('/object/content'))).toEqual([])
    await mochi.click()
    const viewer = page.getByRole('dialog', { name: 'mochi.png', exact: true })
    await expect(viewer).toBeVisible()
    await expect(viewer.getByRole('button', { name: new RegExp(en.loadOriginal) })).toBeVisible()
    expect(await viewer.locator('.object-viewer-body').evaluate(el => el.scrollHeight - el.clientHeight)).toBeLessThan(4)
    await page.screenshot({ path: '/results/step12-object-light.png', fullPage: false })
    const download = viewer.getByRole('link', { name: en.download, exact: true })
    const content = await request.get((await download.getAttribute('href'))!)
    expect(content.ok()).toBe(true); expect(await content.body()).toEqual(picture)
    await viewer.getByRole('button', { name: en.expandView, exact: true }).click()
    await expect(viewer.locator('.original-image')).toBeVisible()
    await expect.poll(() => viewer.locator('.original-image').evaluate((img: HTMLImageElement) => img.naturalWidth)).toBeGreaterThan(0)
    await viewer.getByRole('button', { name: en.actualSize, exact: true }).click()
    const stage = viewer.locator('.object-stage')
    await viewer.locator('.original-image').evaluate((img: HTMLImageElement) => { img.style.width = '1600px'; img.style.height = '1200px' })
    await expect.poll(() => stage.evaluate(el => el.scrollWidth > el.clientWidth && el.scrollHeight > el.clientHeight)).toBe(true)
    const imageBox = await viewer.locator('.original-image').boundingBox()
    const beforePan = await stage.evaluate(el => ({ left: el.scrollLeft, top: el.scrollTop }))
    await page.mouse.move(imageBox!.x + 350, imageBox!.y + 220)
    await page.mouse.down()
    await page.mouse.move(imageBox!.x + 150, imageBox!.y + 120)
    await page.mouse.up()
    const afterPan = await stage.evaluate(el => ({ left: el.scrollLeft, top: el.scrollTop }))
    expect(afterPan.left).toBeGreaterThan(beforePan.left)
    expect(afterPan.top).toBeGreaterThan(beforePan.top)
    await viewer.getByRole('button', { name: en.hideInspector, exact: true }).click()
    await expect(viewer.locator('.object-inspector')).not.toBeVisible()
    await viewer.getByRole('button', { name: en.showInspector, exact: true }).click()
    await page.screenshot({ path: '/results/step12-object-wide.png', fullPage: false })
    await viewer.locator('.viewer-title').click()
    await page.keyboard.press('ArrowRight')
    const movie = page.getByRole('dialog', { name: 'motion.webm', exact: true })
    await expect(movie).toBeVisible()
    await movie.getByRole('button', { name: new RegExp(en.loadMedia) }).click()
    await expect.poll(() => movie.locator('video').evaluate(video => (video as HTMLVideoElement).readyState)).toBeGreaterThanOrEqual(2)
    await movie.locator('video').evaluate(video => { (video as HTMLVideoElement).currentTime = 1 })
    await expect.poll(() => movie.locator('video').evaluate(video => (video as HTMLVideoElement).currentTime >= 1 && !(video as HTMLVideoElement).seeking)).toBe(true)
    await movie.locator('.viewer-title').click()
    await page.keyboard.press('ArrowLeft')
    await expect(viewer).toBeVisible()
    await page.keyboard.press('Escape')
    await expect(mochi).toBeFocused()
    await page.locator('.gallery-card').filter({ hasText: 'readme.txt' }).click()
    await expect(page.locator('.text-preview pre')).toHaveText('<script>document.body.remove()</script>\nA little room for love.')
    await expect(page.locator('body')).toContainText('Mokyu')
    await page.keyboard.press('Escape')
    const catalog = await (await request.get(`/api/v1/buckets/${bucket.id}/objects?` + new URLSearchParams({ q: prefix + 'mochi.png', mode: 'exact' }))).json()
    await page.goto(location + '&' + new URLSearchParams({ object: prefix + 'mochi.png', version: catalog.items[0].id }))
    await expect(page.getByRole('dialog', { name: 'mochi.png', exact: true })).toBeVisible()
    await page.keyboard.press('Escape')
    await page.getByRole('button', { name: en.darkSwitch, exact: true }).click()
    await page.setViewportSize({ width: 390, height: 844 })
    await page.locator('.gallery-card').filter({ hasText: 'mochi.png' }).click()
    await expect(viewer).toBeVisible()
    expect(await viewer.locator('.object-viewer-body').evaluate(el => el.scrollHeight - el.clientHeight)).toBeLessThan(4)
    await page.screenshot({ path: '/results/step12-object-mobile-dark.png', fullPage: false })
    const box = await viewer.boundingBox()
    expect(box!.x).toBeGreaterThanOrEqual(0); expect(box!.x + box!.width).toBeLessThanOrEqual(390)
    expect(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth)).toBe(true)
    expect(errors).toEqual([])
  } finally {
    const result = await (await request.get(`/api/v1/buckets/${bucket.id}/objects?` + new URLSearchParams({ prefix, recursive: 'true' }))).json()
    if (result.items?.length) await request.post('/api/v1/media/actions', { headers, data: { bucket: bucket.id, action: 'delete', objects: result.items.map((o: any) => ({ key: o.object_key, version: o.id })) } })
  }
})
