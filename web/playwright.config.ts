import { defineConfig } from '@playwright/test'
export default defineConfig({
  testDir: './tests',
  workers: 1,
  timeout: 25000,
  use: {
    baseURL: 'http://127.0.0.1:8511',
    launchOptions: { executablePath: process.env.CHROMIUM_PATH || undefined },
    trace: 'retain-on-failure',
  },
  webServer: {
    cwd: '..',
    command: 'python tests/fixture.py',
    url: 'http://127.0.0.1:8511/api/health',
    reuseExistingServer: false,
  },
})
