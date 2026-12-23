// Saves the Grafana dashboard as CI's load test left it, then checks the
// built demo page renders and takes its screenshots.
// Usage: node shots.mjs <grafana-url> <page-url> <out-dir>
import { chromium } from "playwright";

const [grafana, site, out] = process.argv.slice(2);
const browser = await chromium.launch();
const page = await browser.newPage({ viewport: { width: 1600, height: 900 }, deviceScaleFactor: 2 });
await page.goto(`${grafana}/d/pulsewire-overview/pulsewire-overview?orgId=1&from=now-6m&to=now&kiosk&theme=dark`);
await page.waitForLoadState("networkidle");
await page.waitForTimeout(4000);
await page.screenshot({ path: `${out}/grafana.png` });

const errors = [];
const demo = await browser.newPage({ viewport: { width: 1360, height: 900 }, colorScheme: "dark", deviceScaleFactor: 2 });
demo.on("pageerror", (e) => errors.push(`page error: ${e.message}`));
await demo.goto(site, { waitUntil: "networkidle" });
await demo.waitForFunction(() => document.body.dataset.ready === "1", null, { timeout: 20_000 }).catch(() => errors.push("the page did not finish rendering"));
const shot = async (id, name) => {
  await demo.evaluate((el) => document.getElementById(el).scrollIntoView({ block: "start" }), id);
  await demo.evaluate(() => window.scrollBy(0, -16));
  await demo.waitForTimeout(250);
  await demo.screenshot({ path: `${out}/${name}.png` });
};
await demo.screenshot({ path: `${out}/overview.png` });
await shot("timeline", "timeline");
await demo.locator("#tabs button", { hasText: "Checkouts" }).click();
await shot("queries", "queries");

await browser.close();
if (errors.length) {
  console.error(errors.join("\n"));
  process.exit(1);
}
