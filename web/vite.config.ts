import { defineConfig } from 'vite'
export default defineConfig({
  build: {
    outDir: '../vendor/ui',
    emptyOutDir: true,
    license: { fileName: 'THIRD-PARTY-NOTICES.md' },
  },
  server: { proxy: { '/api': 'http://127.0.0.1:8510' } },
})
