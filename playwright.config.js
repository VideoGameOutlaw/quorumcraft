const { defineConfig } = require('@playwright/test');

module.exports = defineConfig({
  testDir: './web',
  timeout: 120000,
  expect: { timeout: 20000 },
  fullyParallel: false,
  workers: 1,
  reporter: [['list']],
  use: {
    baseURL: 'http://127.0.0.1:5301',
    viewport: { width: 900, height: 600 },
    launchOptions: {
      args: ['--use-angle=swiftshader', '--enable-unsafe-swiftshader']
    }
  },
  webServer: {
    command: 'node scripts/serve.mjs 5301 docs',
    url: 'http://127.0.0.1:5301/index.html',
    reuseExistingServer: true,
    timeout: 120000
  }
});
