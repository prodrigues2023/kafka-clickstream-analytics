// Drives the console in a real browser: change the rate, see throughput follow, reconcile.
// Needs the running stack and the `playwright` package. Writes screenshots to docs/images.
import { mkdirSync } from 'node:fs';
import { chromium } from 'playwright';

const url = process.env.API ?? 'http://localhost:8080';
const note = (title, message) => {
  console.log(`${title}: ${message}`);
  if (process.env.GITHUB_ACTIONS) console.log(`::notice title=${title}::${message}`);
};

const browser = await chromium.launch();
const page = await browser.newPage({ viewport: { width: 1280, height: 900 } });
await page.goto(url);

const achievedAbove = (rate) => page.waitForFunction(
  (min) => Number(document.getElementById('achieved').textContent.replaceAll(',', '')) > min,
  rate, { timeout: 60_000 });

await page.locator('#rate').fill('1000');
await page.click('#start');
await achievedAbove(800);
note('console rate', `at 1,000 requested: ${await page.textContent('#achieved')} acknowledged/s`);

await page.locator('#rate').fill('3000');
await achievedAbove(2400);
note('console rate', `at 3,000 requested: ${await page.textContent('#achieved')} acknowledged/s`);

for (const type of ['duplicates', 'malformed', 'bot']) await page.click(`button[data-type="${type}"]`);
await page.waitForTimeout(35_000);
mkdirSync('docs/images', { recursive: true });
await page.screenshot({ path: 'docs/images/console-running.png', fullPage: true });

await page.click('#stop');
await page.waitForSelector('#reconcile:enabled', { timeout: 30_000 });
let verdict = '';
for (let attempt = 0; attempt < 40 && verdict !== 'PASS'; attempt++) {
  await page.click('#reconcile');
  await page.waitForSelector('#verdict .badge', { timeout: 60_000 });
  verdict = await page.textContent('#verdict .badge');
  if (verdict !== 'PASS') await page.waitForTimeout(3000);
}
// The cards refresh on their own timer; wait so they agree with the verdict.
await page.waitForFunction(() => document.getElementById('lag').textContent === '0', null, { timeout: 30_000 });
await page.screenshot({ path: 'docs/images/console-reconciled.png', fullPage: true });
await browser.close();

note('console reconciliation', verdict);
if (verdict !== 'PASS') process.exit(1);
