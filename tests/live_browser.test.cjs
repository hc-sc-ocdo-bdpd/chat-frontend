// Actual browser -> actual FastAPI -> real OpenAI SDK -> simulated Azure.
// Run with the same Playwright setup as frontend_browser.test.cjs.
const { test } = require('node:test');
const assert = require('node:assert/strict');
const { spawn } = require('node:child_process');
const { mkdtemp, readFile, rm } = require('node:fs/promises');
const { tmpdir } = require('node:os');
const { join, resolve } = require('node:path');
const { createServer } = require('node:net');
const { chromium } = require('playwright');

async function freePort() {
  const s = createServer();
  await new Promise(r => s.listen(0, '127.0.0.1', r));
  const port = s.address().port;
  await new Promise(r => s.close(r));
  return port;
}
async function until(check) {
  const deadline = Date.now() + 15000;
  while (Date.now() < deadline) {
    try { if (await check()) return; } catch (_) {}
    await new Promise(r => setTimeout(r, 100));
  }
  throw new Error('Timed out waiting for fixture');
}

for (const startMode of ['never', 'auto']) {
test(`real downloads, connection recovery, and process restart retain chat and files (${startMode})`, async () => {
  const directory = await mkdtemp(join(tmpdir(), 'chat-live-'));
  const port = await freePort();
  const base = `http://127.0.0.1:${port}`;
  let server, browser, logs = '';
  async function launch(stall = false) {
    server = spawn(process.env.PYTHON || 'python', [resolve(__dirname, 'browser_api_fixture.py'), String(port)], {
      cwd: resolve(__dirname, '..'), env: { ...process.env, APP_DATA_DIR: directory,
        APP_DURABLE_START_MODE: startMode, FIXTURE_STALL: stall ? '1' : '0' },
      stdio: ['ignore', 'pipe', 'pipe'],
    });
    server.stdout.on('data', chunk => logs += chunk);
    server.stderr.on('data', chunk => logs += chunk);
    await until(async () => (await fetch(`${base}/api/health`)).ok);
  }
  async function stop() {
    if (!server || server.exitCode !== null) return;
    const exited = new Promise(r => server.once('exit', r));
    server.kill('SIGKILL'); // Deliberate crash of our isolated test process.
    await exited;
  }
  try {
    await launch();
    browser = await chromium.launch({ executablePath: process.env.PLAYWRIGHT_CHROMIUM_EXECUTABLE_PATH || undefined,
      args: process.env.PLAYWRIGHT_CHROMIUM_ARGS ? JSON.parse(process.env.PLAYWRIGHT_CHROMIUM_ARGS) : ['--no-sandbox'] });
    const page = await browser.newPage();
    const errors = [];
    page.on('pageerror', error => errors.push(error.message));
    await page.route('https://cdn.jsdelivr.net/**', route => route.fulfill({ body: '' }));
    await page.goto(base);
    const link = page.locator('.message-download-link').first();
    await link.waitFor();
    let pending = page.waitForEvent('download');
    await link.click();
    const original = await pending;
    const zip = await readFile(await original.path());
    assert.equal(zip.subarray(0, 4).toString('hex'), '504b0304');
    assert.equal(original.suggestedFilename(), 'report.zip');
    let requests = await (await fetch(`${base}/test/requests`)).json();
    assert.ok(requests.length > 0 && requests.every(r => r.method === 'GET'));
    await page.locator('#new-chat').click();
    await page.locator('#messages .welcome').waitFor();
    await page.locator('#message-input').fill('Generate a file after a simulated stream error');
    await page.locator('#message-input').press('Enter');
    await until(async () => (await page.locator('.streaming-answer').textContent()).includes('Saved partial text'));
    assert.equal(await page.locator('.streaming-message').count(), 1);
    await page.locator('.message-download-link').waitFor();
    await until(async () => !(await page.locator('.streaming-message').count()));
    requests = await (await fetch(`${base}/test/requests`)).json();
    assert.equal(requests.filter(r => r.method === 'POST' && r.path.endsWith('/responses')).length, 1);
    assert.equal(requests.find(r => r.method === 'POST' && r.path.endsWith('/responses')).stream, true);
    assert.ok(requests.some(r => r.method === 'GET' && r.path.endsWith('/responses/resp-running')));
    pending = page.waitForEvent('download');
    await page.locator('.message-download-link').click();
    assert.deepEqual(await readFile(await (await pending).path()), zip);

    // A crash in a new active request must attach to its saved Azure ID.
    await stop();
    await launch(true);
    await page.reload();
    await page.locator('#new-chat').click();
    await page.locator('#messages .welcome').waitFor();
    await page.locator('#message-input').fill('Keep working while the app restarts');
    await page.locator('#message-input').press('Enter');
    await until(async () => {
      const rows = await (await fetch(`${base}/test/checkpoint`)).json();
      return rows.some(r => r.response_id === 'resp-running');
    });
    const cid = await page.evaluate(() => state.activeConversationId);
    const checkpoint = await (await fetch(`${base}/test/checkpoint`)).json();
    assert.ok(checkpoint.some(row => row.conversation_id === cid && row.response_id === 'resp-running'),
      `The request must belong to the visible chat: ${JSON.stringify({ cid, checkpoint })}`);
    await stop();
    await launch();
    // Leave this browser tab open: its reconnect path must finish the same chat.
    await until(async () => {
      const chat = await (await fetch(`${base}/api/conversations/${cid}`)).json();
      return chat.messages.some(m => m.role === 'assistant');
    });
    await until(async () => await page.locator('.message-download-link').count() > 0 && !await page.locator('.streaming-message').count());
    const chat = await (await fetch(`${base}/api/conversations/${cid}`)).json();
    assert.equal(chat.messages.filter(m => m.role === 'assistant').length, 1);
    assert.equal(chat.messages.at(-1).metadata.provider_status, 'completed');
    requests = await (await fetch(`${base}/test/requests`)).json();
    assert.equal(requests.filter(r => r.method === 'POST' && r.path.endsWith('/responses')).length, 0);
    pending = page.waitForEvent('download');
    await page.locator('.message-download-link').click();
    assert.deepEqual(await readFile(await (await pending).path()), zip);
    assert.deepEqual(errors, []);
  } catch (error) {
    throw new Error(`${error.stack}\nFixture logs:\n${logs}`, { cause: error });
  } finally {
    await browser?.close();
    await stop();
    await rm(directory, { recursive: true, force: true });
  }
});
}

test('citation downloads work with empty container listings and remain available with Azure offline', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'chat-citation-'));
  const port = await freePort();
  const base = `http://127.0.0.1:${port}`;
  let server, browser, logs = '';
  async function start(offline = false) {
    server = spawn(process.env.PYTHON || 'python', [resolve(__dirname, 'browser_api_fixture.py'), String(port)], {
      cwd: resolve(__dirname, '..'), env: { ...process.env, APP_DATA_DIR: directory,
        FIXTURE_CITATION_ONLY: '1', FIXTURE_OFFLINE: offline ? '1' : '0' }, stdio: ['ignore', 'pipe', 'pipe'],
    });
    server.stdout.on('data', chunk => logs += chunk);
    server.stderr.on('data', chunk => logs += chunk);
    await until(async () => (await fetch(`${base}/api/health`)).ok);
  }
  async function stop() {
    if (!server || server.exitCode !== null) return;
    const exited = new Promise(resolve => server.once('exit', resolve));
    server.kill('SIGKILL');
    await exited;
  }
  try {
    await start();
    browser = await chromium.launch({ executablePath: process.env.PLAYWRIGHT_CHROMIUM_EXECUTABLE_PATH || undefined,
      args: process.env.PLAYWRIGHT_CHROMIUM_ARGS ? JSON.parse(process.env.PLAYWRIGHT_CHROMIUM_ARGS) : ['--no-sandbox'] });
    const page = await browser.newPage();
    await page.route('https://cdn.jsdelivr.net/**', route => route.fulfill({ body: '' }));
    await page.goto(base);
    let pending = page.waitForEvent('download');
    await page.locator('.message-download-link').click();
    const original = await readFile(await (await pending).path());
    const requests = await (await fetch(`${base}/test/requests`)).json();
    assert.ok(requests.every(row => row.method === 'GET'));
    assert.ok(!requests.some(row => row.path.endsWith('/containers/cntr-existing/files')));
    await stop();
    await start(true);
    await page.reload();
    pending = page.waitForEvent('download');
    await page.locator('.message-download-link').click();
    assert.deepEqual(await readFile(await (await pending).path()), original);
    assert.deepEqual(await (await fetch(`${base}/test/requests`)).json(), []);
  } catch (error) {
    throw new Error(`${error.stack}\nFixture logs:\n${logs}`, { cause: error });
  } finally {
    await browser?.close();
    await stop();
    await rm(directory, { recursive: true, force: true });
  }
});

test('multiple ZIP inputs and terminal provider failure do not save unlinked container files', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'chat-multifile-'));
  const port = await freePort();
  const base = `http://127.0.0.1:${port}`;
  let server, browser, logs = '';
  async function start(offline = false) {
    server = spawn(process.env.PYTHON || 'python', [resolve(__dirname, 'browser_api_fixture.py'), String(port)], {
      cwd: resolve(__dirname, '..'), env: { ...process.env, APP_DATA_DIR: directory,
        FIXTURE_MULTIFILE: '1', FIXTURE_OFFLINE: offline ? '1' : '0' }, stdio: ['ignore', 'pipe', 'pipe'],
    });
    server.stdout.on('data', chunk => logs += chunk);
    server.stderr.on('data', chunk => logs += chunk);
    await until(async () => (await fetch(`${base}/api/health`)).ok);
  }
  async function stop() {
    if (!server || server.exitCode !== null) return;
    const exited = new Promise(resolve => server.once('exit', resolve));
    server.kill('SIGKILL');
    await exited;
  }
  try {
    await start();
    browser = await chromium.launch({ executablePath: process.env.PLAYWRIGHT_CHROMIUM_EXECUTABLE_PATH || undefined,
      args: process.env.PLAYWRIGHT_CHROMIUM_ARGS ? JSON.parse(process.env.PLAYWRIGHT_CHROMIUM_ARGS) : ['--no-sandbox'] });
    const page = await browser.newPage();
    await page.route('https://cdn.jsdelivr.net/**', route => route.fulfill({ body: '' }));
    await page.goto(base);
    await until(async () => (await page.locator('.message-download-link').getAttribute('href')).includes('/generated-files/'));
    await page.locator('#new-chat').click();
    await page.locator('#messages .welcome').waitFor();
    const files = await Promise.all([0, 1].map(async part => ({ name: `input-${part}.zip`,
      mimeType: 'application/zip', buffer: Buffer.from(await (await fetch(`${base}/test/inputs/${part}`)).arrayBuffer()) })));
    await page.locator('#file-input').setInputFiles(files);
    await until(async () => (await page.locator('.pending-file').count()) === 2);
    await page.locator('#message-input').fill('Process the two archives');
    await page.locator('#message-input').press('Enter');
    await until(async () => (await page.locator('.message-row.assistant').count()) > 0
      && (await page.locator('.streaming-message').count()) === 0);
    assert.equal(await page.locator('.message-row.assistant .generated-file:visible').count(), 0);
    assert.equal(await page.locator('.workspace-files').count(), 0);
    const diagnosticUrl = await page.getByText('Request diagnostics', { exact: true }).getAttribute('href');
    const diagnostic = await (await fetch(base + diagnosticUrl)).json();
    assert.equal(diagnostic.app_status, 'failed');
    assert.equal(diagnostic.failure.support_request_id, 'wfr_fixture');
    assert.equal(diagnostic.saved_file_count, 0);
    const creates = (await (await fetch(`${base}/test/requests`)).json()).filter(r => r.method === 'POST' && r.path.endsWith('/responses'));
    assert.equal(creates.length, 1);
    assert.equal(creates[0].provider_file_count, 2);
    const requests = await (await fetch(`${base}/test/requests`)).json();
    // The initial saved-link conversation legitimately checked its one linked
    // report. The failed multi-file request added no container enumeration.
    assert.equal(requests.filter(r => r.path.endsWith('/containers/cntr-existing/files')).length, 1);
    await stop();
    await start(true);
    await page.reload();
    assert.deepEqual(await (await fetch(`${base}/test/requests`)).json(), []);
  } catch (error) {
    throw new Error(`${error.stack}\nFixture logs:\n${logs}`, { cause: error });
  } finally {
    await browser?.close();
    await stop();
    await rm(directory, { recursive: true, force: true });
  }
});

test('delayed file publication is saved automatically after process restart and updates the open chat', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'chat-delayed-'));
  const port = await freePort();
  const base = `http://127.0.0.1:${port}`;
  let server, browser, logs = '';
  async function start() {
    server = spawn(process.env.PYTHON || 'python', [resolve(__dirname, 'browser_api_fixture.py'), String(port)], {
      cwd: resolve(__dirname, '..'), env: { ...process.env, APP_DATA_DIR: directory,
        FIXTURE_LATE_FILE: '1', FIXTURE_CITATION_ONLY: '1' }, stdio: ['ignore', 'pipe', 'pipe'],
    });
    server.stdout.on('data', chunk => logs += chunk);
    server.stderr.on('data', chunk => logs += chunk);
    await until(async () => (await fetch(`${base}/api/health`)).ok);
  }
  async function stop() {
    if (!server || server.exitCode !== null) return;
    const exited = new Promise(resolve => server.once('exit', resolve));
    server.kill('SIGKILL');
    await exited;
  }
  try {
    await start();
    browser = await chromium.launch({ executablePath: process.env.PLAYWRIGHT_CHROMIUM_EXECUTABLE_PATH || undefined,
      args: process.env.PLAYWRIGHT_CHROMIUM_ARGS ? JSON.parse(process.env.PLAYWRIGHT_CHROMIUM_ARGS) : ['--no-sandbox'] });
    const page = await browser.newPage();
    await page.route('https://cdn.jsdelivr.net/**', route => route.fulfill({ body: '' }));
    await page.goto(base);
    await page.locator('.file-capture-progress').waitFor();
    assert.equal(await page.locator('.message-download-link').getAttribute('href'), '#');
    await stop();
    await start();
    await page.reload();
    await page.locator('.file-capture-progress').waitFor();
    await fetch(`${base}/test/files-ready`, { method: 'POST' });
    await until(async () => (await page.locator('.message-download-link').getAttribute('href')).includes('/generated-files/'));
    assert.equal(await page.locator('.file-capture-progress').count(), 0);
    const pending = page.waitForEvent('download');
    await page.locator('.message-download-link').click();
    const bytes = await readFile(await (await pending).path());
    assert.equal(bytes.subarray(0, 4).toString('hex'), '504b0304');
    const calls = await (await fetch(`${base}/test/requests`)).json();
    assert.ok(calls.length > 0 && calls.every(call => call.method === 'GET'));
  } catch (error) {
    throw new Error(`${error.stack}\nFixture logs:\n${logs}`, { cause: error });
  } finally {
    await browser?.close();
    await stop();
    await rm(directory, { recursive: true, force: true });
  }
});
