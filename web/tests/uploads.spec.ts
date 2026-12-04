import { readFileSync } from 'node:fs'
import { randomUUID } from 'node:crypto'
import { test, expect } from '@playwright/test'
import en from '../src/locales/i18n.en.js'

test('transfer pages preserve server order down to the timestamp and ID', async ({ page }) => {
  const origin = process.env.MOKYU_TEST_WEB!
  const password = (process.env.MOKYU_TEST_PASSWORD || readFileSync(process.env.MOKYU_TEST_PASSWORD_FILE!, 'utf8')).trim()
  const login = await page.request.post('/api/v1/auth/login', { headers: { Origin: origin }, data: { username: 'tester', password } })
  expect(login.ok()).toBe(true)
  const bucket = (await (await page.request.get('/api/v1/buckets')).json()).find((b: { name: string }) => b.name === 'media')
  function item(id: number, fraction: string) {
    return { id: '00000000-0000-4000-8000-' + String(id).padStart(12, '0'), created_at: '2026-01-01T00:00:00.' + fraction + 'Z',
      bucket_id: bucket.id, bucket_name: bucket.name, source: 's3', owner: 'tester', status: 'active', object_key: id + '.bin', received_bytes: '0' }
  }
  const first = [item(1, '123001'), item(9, '123'), item(2, '123000')]
  await page.route('**/api/v1/uploads?*', route => {
    const second = new URL(route.request().url()).searchParams.has('after')
    return route.fulfill({ json: { items: second ? [item(8, '122999')] : first, next_cursor: second ? null : 'next' } })
  })
  await page.goto('/transfers')
  const names = page.locator('.transfer-heading strong'), footer = page.locator('.list-footer')
  await expect(names).toHaveText(['1.bin', '9.bin', '2.bin'])
  await expect(footer.locator('.list-footer-summary')).toHaveText(/1\D+3/)
  await footer.getByRole('button').click()
  await expect(names).toHaveText(['8.bin'])
  await expect(footer.locator('.list-footer-summary')).toHaveText(/2\D+1/)
  await footer.getByRole('button').click()
  await expect(names).toHaveText(['1.bin', '9.bin', '2.bin'])
})

test('bounded browser multipart, pause, reload, full accepted-part validation, completion and cancellation', async ({ page, request }) => {
  test.setTimeout(150000)
  const password = (process.env.MOKYU_TEST_PASSWORD || readFileSync(process.env.MOKYU_TEST_PASSWORD_FILE!, 'utf8')).trim()
  const login = await request.post('/api/v1/auth/login', { headers: { Origin: process.env.MOKYU_TEST_WEB! }, data: { username: 'tester', password } })
  const headers = { Origin: process.env.MOKYU_TEST_WEB!, 'X-CSRF-Token': (await login.json()).csrf_token }
  await request.put('/api/v1/account', { headers, data: { display_name: '', locale: 'en', theme: 'light', avatar_email: '', avatar_enabled: false } })
  const bucket = (await (await request.get('/api/v1/buckets')).json()).find((b: any) => b.name === 'media')
  const filename = 'ui-upload-' + randomUUID().slice(0, 8) + '.bin'
  const buffer = Buffer.alloc(32 * 1024 * 1024 + 73, 61)
  const payload = { name: filename, mimeType: 'application/octet-stream', buffer }
  const errors: string[] = []
  page.on('pageerror', error => errors.push(error.message))
  page.on('console', message => { if (message.type() === 'error' && /Content Security Policy|Refused to/i.test(message.text())) errors.push(message.text()) })
  await page.goto('/login')
  await page.getByRole('textbox', { name: en.username, exact: true }).fill('tester')
  await page.getByRole('textbox', { name: en.password, exact: true }).fill(password)
  await page.getByRole('button', { name: en.signIn, exact: true }).click()
  await expect(page).toHaveURL(/\/overview$/); await page.goto('/media')
  await page.goto('/media/' + bucket.id)
  await page.getByRole('button', { name: en.uploadTitle, exact: true }).click()
  const dialog = page.getByRole('dialog', { name: en.uploadTitle, exact: true })
  await dialog.locator('input[type=file]').setInputFiles(payload)
  const beforeFirstPart: string[] = []
  let sentPart = false
  page.on('request', req => {
    const path = new URL(req.url()).pathname
    if (req.method() === 'PUT' && /\/uploads\/[^/]+\/parts\/\d+$/.test(path)) sentPart = true
    if (!sentPart && req.method() === 'GET' && /\/uploads\/[^/]+(?:\/parts)?$/.test(path)) beforeFirstPart.push(path)
  })
  let release!: () => void, entered!: () => void, count = 0
  const held = new Promise<void>(resolve => { release = resolve })
  const both = new Promise<void>(resolve => { entered = resolve })
  await page.route('**/api/v1/uploads/*/parts/*', async route => { if (++count === 2) entered(); await held; await route.continue() })
  await dialog.getByRole('button', { name: en.startUpload, exact: true }).click()
  await both
  expect(beforeFirstPart).toEqual([])
  const row = page.locator('.transfer-row').filter({ hasText: filename })
  const expiryLabel = en.transferExpires.split('{date}')[0]
  await expect(row.locator('.transfer-estimate')).toContainText(en.transferTimeLeft.split('{time}')[0].trim())
  await expect(row).not.toContainText(expiryLabel)
  await row.getByRole('button', { name: en.pauseUpload, exact: true }).click()
  release()
  await expect(row).toHaveAttribute('data-state', 'paused', { timeout: 30000 })
  await expect(row.locator('.transfer-estimate')).toHaveCount(0)
  await expect(row).toContainText(expiryLabel)
  expect(count).toBe(2)
  expect(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth)).toBe(true)
  await page.screenshot({ path: '/results/step10-transfers.png', fullPage: true })
  await page.unroute('**/api/v1/uploads/*/parts/*')
  const transfer = (await (await request.get('/api/v1/uploads?bucket=' + bucket.id)).json()).items.find((t: any) => t.object_key === filename)
  expect(transfer.received_bytes).toBe(String(32 * 1024 * 1024))
  await page.reload()
  await expect(row.getByRole('button', { name: en.reselectFile, exact: true })).toBeVisible()
  const wrong = Buffer.from(buffer); wrong[0] = 62
  const wrongChooser = page.waitForEvent('filechooser')
  await row.getByRole('button', { name: en.reselectFile, exact: true }).click()
  await (await wrongChooser).setFiles({ ...payload, buffer: wrong })
  await expect(row.getByRole('alert')).toHaveText(en.error_ResumeMismatch)
  let completed = false
  await page.route('**/api/v1/uploads/*/complete', async route => {
    const response = await route.fetch()
    expect(response.ok()).toBe(true)
    completed = true
    await route.abort()
  }, { times: 1 })
  const chooser = page.waitForEvent('filechooser')
  await row.getByRole('button', { name: en.reselectFile, exact: true }).click()
  await (await chooser).setFiles(payload)
  await expect(row).not.toBeVisible({ timeout: 30000 })
  const saved = await (await request.get('/api/v1/uploads/' + transfer.id)).json()
  expect(completed).toBe(true)
  expect([saved.status, saved.remote_state]).toEqual(['completed', 'stored'])
  const objects = await request.get(`/api/v1/buckets/${bucket.id}/objects?` + new URLSearchParams({ q: filename, mode: 'exact' }))
  const [item] = (await objects.json()).items
  const download = await request.get(`/api/v1/buckets/${bucket.id}/object/content?` + new URLSearchParams({ key: filename, version: item.id }))
  expect(download.status()).toBe(200)
  expect((await download.body()).equals(buffer)).toBe(true)
  const incomplete = await (await request.post(`/api/v1/buckets/${bucket.id}/uploads`, { headers, data: { client_id: randomUUID(), key: filename + '-cancel', file_name: filename + '-cancel', size: '1' } })).json()
  await page.getByRole('button', { name: en.refresh, exact: true }).click()
  const cancelled = page.locator('.transfer-row').filter({ hasText: filename + '-cancel' })
  await cancelled.getByRole('button', { name: en.cancelUpload, exact: true }).click()
  await page.getByRole('dialog', { name: en.cancelUpload }).getByRole('button', { name: en.cancelUpload, exact: true }).click()
  await expect(cancelled).not.toBeVisible()
  expect((await (await request.get('/api/v1/uploads/' + incomplete.id)).json()).status).toBe('aborted')
  expect(errors).toEqual([])
})

test('small uploads share two slots and preserve order for the same object', async ({ page }) => {
  test.setTimeout(90000)
  const origin = process.env.MOKYU_TEST_WEB!
  const password = (process.env.MOKYU_TEST_PASSWORD || readFileSync(process.env.MOKYU_TEST_PASSWORD_FILE!, 'utf8')).trim()
  const login = await page.request.post('/api/v1/auth/login', { headers: { Origin: origin }, data: { username: 'tester', password } })
  const headers = { Origin: origin, 'X-CSRF-Token': (await login.json()).csrf_token }
  await page.request.put('/api/v1/account', { headers, data: { locale: 'en', theme: 'light', display_name: '', avatar_email: '', avatar_enabled: false } })
  const bucket = (await (await page.request.get('/api/v1/buckets')).json()).find((b: { name: string }) => b.name === 'media')
  await page.goto('/media/' + bucket.id)
  const prefix = randomUUID() + '-'
  const file = (key: string, byte: number, size = 64) => ({ name: prefix + key, mimeType: 'application/octet-stream', buffer: Buffer.alloc(size, byte) })
  const a = file('first', 1), b = file('second', 2), later = file('first', 3)
  const large = file('large', 4, 17 * 1024 * 1024), last = file('last', 5)
  async function enqueue(files: (typeof a)[], overwrite = false) {
    await page.getByRole('button', { name: en.uploadTitle, exact: true }).click()
    const dialog = page.getByRole('dialog', { name: en.uploadTitle, exact: true })
    await dialog.locator('input[type=file]').setInputFiles(files)
    if (overwrite) await dialog.getByRole('checkbox', { name: en.uploadOverwrite, exact: true }).click()
    await dialog.getByRole('button', { name: en.startUpload, exact: true }).click()
  }
  const creates: string[] = []
  page.on('request', req => {
    if (req.method() === 'POST' && req.url().endsWith('/buckets/' + bucket.id + '/uploads')) creates.push(req.postDataJSON().key)
  })
  const holdParts = async () => {
    let release!: () => void
    const gate = new Promise<void>(resolve => { release = resolve })
    const parts: string[] = []
    await page.route('**/api/v1/uploads/*/parts/*', async route => { parts.push(route.request().url()); await gate; await route.continue() })
    return { release, parts }
  }
  const row = (name: string) => page.locator('.transfer-row').filter({ hasText: name })
  const first = await holdParts()
  await enqueue([a, b])
  await expect.poll(() => first.parts.length).toBe(2)
  expect(new Set(first.parts.map(url => url.split('/').at(-3))).size).toBe(2)
  await row(a.name).getByRole('button', { name: en.pauseUpload, exact: true }).click()
  first.release()
  await expect(row(a.name)).toHaveAttribute('data-state', 'paused')
  await expect(row(b.name)).toHaveCount(0)
  await page.unroute('**/api/v1/uploads/*/parts/*')
  const mixed = await holdParts()
  await enqueue([later, large, last], true)
  await expect.poll(() => mixed.parts.length).toBe(2)
  expect(creates.slice(0, 2).sort()).toEqual([a.name, b.name].sort())
  expect(creates.slice(2)).toEqual([large.name])
  expect(new Set(mixed.parts.map(url => url.split('/').at(-3))).size).toBe(1)
  mixed.release()
  await expect(row(last.name)).toHaveCount(0)
  let checking!: () => void, leave!: () => void
  const checkingCompletion = new Promise<void>(resolve => { checking = resolve })
  const leftTransfers = new Promise<void>(resolve => { leave = resolve })
  await page.route('**/api/v1/uploads/*/complete', async route => {
    expect((await route.fetch()).ok()).toBe(true)
    await page.route('**/api/v1/uploads/*', async detail => {
      const reply = await detail.fetch()
      checking()
      await leftTransfers
      await detail.fulfill({ json: { ...await reply.json(), status: 'completing' } })
    }, { times: 1 })
    await route.abort()
  }, { times: 1 })
  await row(a.name).and(page.locator('[data-state=paused]')).getByRole('button', { name: en.resumeUpload, exact: true }).click()
  await checkingCompletion
  await page.getByRole('link', { name: en.overview, exact: true }).click()
  const completed = page.waitForResponse(r => r.url().endsWith('/complete') && r.ok())
  leave()
  await completed
  expect(creates.slice(2)).toEqual([large.name, last.name, later.name])
  const path = '/api/v1/buckets/' + bucket.id
  const found = await page.request.get(path + '/objects?' + new URLSearchParams({ q: later.name, mode: 'exact' }))
  const [saved] = (await found.json()).items
  const response = await page.request.get(path + '/object/content?' + new URLSearchParams({ key: later.name, version: saved.id }))
  expect(response.ok()).toBe(true)
  expect(await response.body()).toEqual(later.buffer)
  await page.unroute('**/api/v1/uploads/*/parts/*')
  await page.getByRole('link', { name: en.transfers, exact: true }).click()
  const closing = await holdParts()
  await enqueue([file('logout-a', 1), file('logout-b', 2), file('logout-queued', 3)])
  await expect.poll(() => closing.parts.length).toBe(2)
  await page.getByRole('button', { name: en.accountMenu }).click()
  await page.getByRole('menuitem', { name: en.signOut }).click()
  await expect(page).toHaveURL(/\/login$/)
  closing.release()
  await page.unrouteAll({ behavior: 'wait' })
  expect(creates).not.toContain(prefix + 'logout-queued')
})
