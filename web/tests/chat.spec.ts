import { expect, test } from '@playwright/test'
import { readFile } from 'node:fs/promises'

test.beforeEach(async ({ page }) => {
  page.on('pageerror', (error) => {
    throw error
  })
  await page.goto('/')
  await expect(page.getByLabel('Message', { exact: true })).toBeVisible()
})
test('persistent is mutually exclusive and resets after sending, including after refresh', async ({
  page,
}) => {
  await page.getByTitle('Reasoning effort').click()
  await page.getByRole('button', { name: /Persistent/ }).click()
  await expect(page.getByText('Persistent for this message')).toBeVisible()
  await page.getByLabel('Message', { exact: true }).fill('wait until stopped')
  const request = page.waitForRequest(
    (req) => req.url().endsWith('/api/turns') && req.method() === 'POST',
  )
  await page.getByTitle('Send message').click()
  expect((await request).postDataJSON().options).toMatchObject({ effort: 'auto', persistent: true })
  await expect(page.getByTitle('Stop response')).toBeVisible()
  await page.reload()
  await expect(page.getByTitle('Reasoning effort')).toHaveText('Medium')
  await expect(page.locator('.tag')).toHaveText('Persistent')
  await page.getByTitle('Stop response').click()
  await expect(page.getByText('Stopped', { exact: true })).toBeVisible()
  await page.getByTitle('Choose model').click()
  await page.getByRole('button', { name: /GPT-6.1 Terra/ }).click()
  await page.getByTitle('Reasoning effort').click()
  await expect(page.locator('.popover')).not.toContainText('Persistent')
  await expect(page.locator('.popover')).toContainText('None')
  await page.keyboard.press('Escape')
  await page.getByTitle('Response settings').click()
  await expect(page.getByRole('switch', { name: 'Pro mode' })).toBeVisible()
})
test('attachments, Markdown, file context, local downloads and search', async ({ page }) => {
  await page
    .getByLabel('Choose files')
    .setInputFiles({ name: 'worksheet.csv', mimeType: 'text/csv', buffer: Buffer.from('a,b\n1,2') })
  await expect(page.locator('.pending')).toContainText('worksheet.csv')
  await page.getByLabel('Message', { exact: true }).fill('Summarize worksheet by month')
  await page.getByTitle('Send message').click()
  await expect(page.locator('table')).toContainText('10,620')
  const download = page.waitForEvent('download')
  await page.getByText('Download the summary').click()
  const file = await download
  expect(file.suggestedFilename()).toBe('summary.csv')
  expect(await readFile(await file.path(), 'utf8')).toContain('March,10620')
  await page.getByTitle('Chat files').click()
  const include = page.getByRole('switch', { name: 'Include worksheet.csv' })
  await include.click()
  await expect(include).toHaveAttribute('aria-checked', 'false')
  await page.keyboard.press('Escape')
  await page.getByText('New chat', { exact: false }).first().click()
  await page.getByRole('button', { name: 'Search chats' }).click()
  await page.getByPlaceholder('Search titles and messages').fill('Summarize worksheet')
  await page.locator('.result').first().click()
  await expect(page.locator('table')).toBeVisible()
})
test('project files, settings and draft preservation', async ({ page }) => {
  await page.getByRole('button', { name: 'New project' }).click()
  const modal = page.getByRole('dialog')
  await modal.getByPlaceholder('Project name').fill('Team notes')
  await modal.getByLabel('Instructions').fill('Write in French.')
  await modal
    .getByLabel('Choose files')
    .setInputFiles({ name: 'manual.md', mimeType: 'text/markdown', buffer: Buffer.from('Notes') })
  await modal.getByRole('button', { name: 'Create project' }).click()
  await expect(page.getByRole('heading', { name: 'Team notes' })).toBeVisible()
  await expect(page.getByTitle('Chat files')).toHaveText('1')
  await page.getByLabel('Message', { exact: true }).fill('my draft')
  await page.reload()
  await expect(page.getByLabel('Message', { exact: true })).toHaveValue('my draft')
  await page.getByRole('button', { name: 'Settings', exact: true }).click()
  await page.getByRole('button', { name: 'Dark', exact: true }).click()
  await expect(page.locator('html')).toHaveAttribute('data-theme', 'dark')
})
test('touch layout, keyboard and small-screen menus', async ({ browser }) => {
  const page = await browser.newPage({
    hasTouch: true,
    isMobile: true,
    viewport: { width: 375, height: 740 },
  })
  await page.goto('http://127.0.0.1:8511/')
  await page.getByTitle('Open sidebar').tap()
  await page.getByTitle('Close sidebar').tap()
  await page.getByTitle('Reasoning effort').tap()
  await page.getByRole('button', { name: /Persistent/ }).tap()
  await expect(page.getByText('Persistent for this message')).toBeVisible()
  expect(await page.evaluate(() => document.body.scrollWidth <= innerWidth)).toBe(true)
  await page.close()
})

test('map a deployment alias and keep the actual Azure deployment name', async ({ page }) => {
  await page.getByTitle('Choose model').click()
  await page.getByRole('button', { name: /production-east/ }).click()
  await page.getByText('Choose profile').click()
  await page.getByLabel('Underlying model', { exact: true }).selectOption('gpt-6.3-astra')
  await page.getByText('Save profile').click()
  await expect(page.getByTitle('Choose model')).toContainText('production-east')
  await page.getByTitle('Reasoning effort').click()
  await expect(page.locator('.popover')).toContainText('Persistent')
})

test('streamed text, math, highlighted code and no automatic remote images', async ({ page }) => {
  const external: string[] = []
  page.on('request', (request) => {
    if (request.url().includes('example.org')) external.push(request.url())
  })
  await page.getByLabel('Message', { exact: true }).fill('Show math and code')
  await page.getByTitle('Send message').click()
  await expect(page.locator('.markdown')).toContainText('First and second')
  await expect(page.locator('.markdown .katex')).toBeVisible()
  await expect(page.locator('.markdown .code pre')).toHaveText('print(42)')
  await expect(page.getByTitle('Stop response')).toHaveCount(0)
  expect(external).toHaveLength(0)
})
