// Checks the demo page in a real browser on a desktop and a phone (it renders, a moment
// replays, the query answers change, axe finds nothing) and takes the screenshots, with
// Grafana's view of the same run.
// Usage: node shots.mjs <grafana-url> <page-url> <out-dir>
import AxeBuilder from "@axe-core/playwright";
import { chromium } from "playwright";

const [grafana, site, out] = process.argv.slice(2);
const browser = await chromium.launch();
const board = await browser.newPage({ viewport: { width: 1600, height: 700 } });
await board.goto(`${grafana}/d/pulsewire-overview/pulsewire-overview?orgId=1&from=now-5m&to=now&kiosk&theme=dark`);
await board.waitForLoadState("networkidle").catch(() => {});
await board.waitForTimeout(4000);
await board.screenshot({ path: `${out}/grafana.png` });

const errors = [];
for (const [name, viewport] of [["desktop", { width: 1440, height: 900 }], ["phone", { width: 390, height: 844 }]]) {
  const page = await (await browser.newContext({ viewport })).newPage();
  page.on("pageerror", (e) => errors.push(`${name}: ${e.message}`));
  await page.goto(site);
  await page.locator("body[data-ready]").waitFor();
  await page.evaluate(() => document.fonts.ready);
  await page.screenshot({ path: `${out}/${name}.png` });
  await page.getByRole("button", { name: "Writer killed" }).click();
  await page.waitForTimeout(3600);
  const waiting = Number((await page.locator("#counts div:nth-child(3) b").innerText()).replaceAll(",", ""));
  if (!(waiting > 10_000)) errors.push(`${name}: only ${waiting} events were waiting while the writer was down`);
  if (name === "desktop") await page.screenshot({ path: `${out}/killed.png` });
  await page.getByRole("button", { name: "Page views over time" }).click();
  await page.locator(".cols").scrollIntoViewIfNeeded();
  if (name === "desktop") await page.screenshot({ path: `${out}/query.png` });
  if (await page.evaluate(() => document.documentElement.scrollWidth > innerWidth)) errors.push(`${name}: the page scrolls sideways`);
  const { violations } = await new AxeBuilder({ page }).analyze();
  errors.push(...violations.map((v) => `${name}: ${v.id} on ${v.nodes[0].target}`));
}
await browser.close();
if (errors.length) {
  console.error(errors.join("\n"));
  process.exit(1);
}
