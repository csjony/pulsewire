// Saves the Grafana dashboard as CI's load test left it.
// Usage: node shots.mjs <grafana-url> <out-dir>
import { chromium } from 'playwright';

const [base, out] = process.argv.slice(2);
const browser = await chromium.launch();
const page = await browser.newPage({ viewport: { width: 1600, height: 900 }, deviceScaleFactor: 2 });
await page.goto(`${base}/d/pulsewire-overview/pulsewire-overview?orgId=1&from=now-6m&to=now&kiosk&theme=light`);
await page.waitForLoadState('networkidle');
await page.waitForTimeout(4000);
await page.screenshot({ path: `${out}/grafana.png` });
await browser.close();
