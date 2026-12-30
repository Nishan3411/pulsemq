// Checks a running dashboard in a real browser: errors on every page, overflow at every supported size,
// accessibility rules in both themes, and the main tasks.
//   BASE=http://127.0.0.1:7160 npm run check
// It creates and deletes the topics "browser-check" and "playground". The cluster needs a topic "orders" that
// the group "shipping" reads, as the shop example (examples/ecommerce) makes them.
import { AxeBuilder } from '@axe-core/playwright';
import { chromium } from '@playwright/test';

const base = process.env.BASE ?? 'http://127.0.0.1:7160', problems = [];
const sizes = [[1920, 1080], [1728, 1117], [1512, 982], [1440, 900], [1366, 768], [1280, 800], [1024, 768], [768, 1024], [430, 932], [390, 844], [375, 812]];
const browser = await chromium.launch({ executablePath: process.env.CHROMIUM || undefined });
const open = async (path, options = {}) => {
  const page = await (await browser.newContext({ viewport: { width: 1440, height: 900 }, reducedMotion: 'reduce', ...options })).newPage();
  page.setDefaultTimeout(15000);
  page.on('pageerror', (e) => problems.push(`${path}: ${e.message}`));
  page.on('console', (m) => { if (m.type() === 'error' && !/ 4\d\d /.test(m.text())) problems.push(`${path}: ${m.text().slice(0, 300)}`); });
  await page.goto(base + path);
  await page.waitForFunction(() => document.querySelector('main h1, main h2') && !document.querySelector('.loading')).catch(() => problems.push(`${path}: still loading after 15 seconds`));
  return page;
};
const axe = async (page, where) => {
  await page.evaluate(() => scrollTo(0, 0)); // the top bar must not lie over what is measured
  const { violations } = await new AxeBuilder({ page }).withTags(['wcag2a', 'wcag2aa', 'wcag21aa', 'wcag22aa']).analyze();
  for (const v of violations) problems.push(`${where}: ${v.id}, ${v.help}: ${v.nodes.slice(0, 3).map((n) => `${n.target.join(' ')} ${n.any[0]?.message ?? ''}`).join(' | ')}`);
};
const pages = ['/', '/play', '/topics', '/topics/orders', '/topics/orders/1', '/topics/none', '/messages', '/messages?topic=orders&offset=5', '/messages?topic=orders&find=customer-3', '/producers', '/groups', '/groups/shipping', '/queues', '/queues?group=shipping&topic=orders&partition=0', '/lag', '/dlq', '/dlq/none', '/brokers', '/performance', '/config', '/clients', '/nowhere'];
const queue = [...pages];
const looks = async () => {
  for (let path = queue.shift(); path; path = queue.shift()) {
    const page = await open(path);
    await page.waitForTimeout(500);
    await axe(page, path);
    await page.evaluate(() => { document.documentElement.dataset.theme = 'light'; });
    await page.waitForTimeout(250);
    await axe(page, `${path} light`);
    for (const [width, height] of sizes) {
      await page.setViewportSize({ width, height });
      await page.waitForTimeout(80);
      const over = await page.evaluate(() => document.documentElement.scrollWidth - document.documentElement.clientWidth);
      if (over > 0) problems.push(`${path} at ${width}: ${over}px too wide`);
    }
    await axe(page, `${path} phone`);
    await page.context().close();
  }
};

let done = 0;
const step = async (name, f) => { try { await f(); done++; } catch (e) { problems.push(`${name}: ${e.message.split('\n').slice(0, 4).join(' ')}`); } };
const expect = (ok, text) => { if (!ok) throw new Error(text); };
const toast = (p, text) => p.locator('.toast[data-on]', { hasText: text });
const go = (p, name) => p.locator('#nav').getByRole('link', { name: new RegExp(`^${name}`) }).click();

const topics = async () => {
  const p = await open('/topics');
  await step('create a topic, publish to it, read the message', async () => {
    await p.getByRole('button', { name: 'Create topic' }).click();
    const box = p.getByRole('dialog');
    await axe(p, 'the create dialog');
    await box.getByLabel('Name').fill('browser-check');
    await box.getByLabel('Partitions').fill('2');
    await box.getByRole('button', { name: 'Create topic' }).click();
    await p.getByRole('heading', { name: 'browser-check', level: 1 }).waitFor();
    await p.getByRole('button', { name: 'Publish' }).click();
    await box.getByLabel('Value').fill('{"colour": "lime"}');
    await box.getByLabel('Key').fill('k-1');
    await axe(p, 'the publish dialog');
    await box.getByRole('button', { name: 'Publish' }).click();
    const drawer = p.getByRole('complementary', { name: 'Message 0' }); // offsets start at 0, or at 1 behind the leader's first record
    await p.locator('.drawer .json', { hasText: 'lime' }).waitFor();
    await p.getByText('No consumer group reads this topic.').waitFor();
    await axe(p, 'an open message');
    await p.keyboard.press('Escape');
    await drawer.waitFor({ state: 'detached' });
  });
  await step('search the stored values', async () => {
    await p.getByRole('link', { name: 'Read messages' }).click();
    await p.getByLabel('Find in key, value and headers').fill('LIME');
    await p.keyboard.press('Enter');
    await p.getByText('1 match in the newest').waitFor();
    expect(new URL(p.url()).searchParams.get('find') === 'LIME', 'the address does not hold the search');
  });
  await step('delete the topic, but only after typing its name', async () => {
    await p.goto(`${base}/topics/browser-check`);
    await p.getByRole('button', { name: 'More actions' }).click();
    await p.getByRole('menuitem', { name: 'Delete topic' }).click();
    const sure = p.getByRole('dialog').getByRole('button', { name: 'Delete topic' });
    expect(await sure.isDisabled(), 'one click would have been enough');
    await p.getByLabel('Type browser-check to confirm').fill('browser-check');
    await sure.click();
    await toast(p, 'browser-check was deleted').waitFor();
  });
};
const play = async () => {
  const p = await open('/play'), waiting = async () => Number(((await p.locator('.lab-main .section header p').first().innerText()).match(/^[\d,]+/) ?? ['0'])[0].replace(',', ''));
  const until = async (f, text) => { for (let i = 0; i < 60; i++) { if (f(await waiting())) return; await p.waitForTimeout(250); } throw new Error(text); };
  await step('playground: pause, watch it grow, continue', async () => {
    await p.getByRole('button', { name: 'Start' }).click();
    await p.locator('.workers small', { hasText: /^[3-9] done/ }).waitFor();
    await p.getByLabel(/^Publishes/).fill('15');
    await p.getByRole('button', { name: 'Pause' }).click();
    await until((n) => n > 20, 'the queue does not grow');
    await axe(p, 'the playground with a queue');
    await p.getByLabel(/^Publishes/).fill('3');
    await p.getByLabel(/^Each message takes/).fill('0');
    await p.getByRole('button', { name: 'Continue' }).click();
    await until((n) => n < 3, 'the queue does not shrink');
  });
  await step('playground: a crash is noticed and a restart takes over', async () => {
    await p.getByRole('button', { name: 'Crash' }).click();
    await p.getByRole('button', { name: 'Restart' }).click();
    await p.locator('.workers li:not([data-doing=joining], [data-doing=crashed])').first().waitFor();
    await p.locator('.events .done').first().waitFor();
  });
  await step('a message that always fails: retried, set aside, sent back, discarded', async () => {
    await p.getByRole('button', { name: 'Send a broken message' }).click();
    await p.locator('.events .retry').first().waitFor();
    await p.locator('.events .dead').first().waitFor();
    await p.getByRole('button', { name: 'Send a broken message' }).click();
    await p.getByRole('link', { name: '2 dead letters' }).click();
    await p.getByText('This message is broken on purpose').first().waitFor();
    await axe(p, 'dead letters');
    await p.getByRole('checkbox', { name: /^Select offset/ }).first().check();
    await p.getByRole('button', { name: 'Send back 1' }).click();
    await toast(p, '1 message went back to playground').waitFor();
    await p.getByRole('checkbox', { name: /^Select all/ }).check();
    await p.getByRole('button', { name: 'Discard' }).click();
    await p.getByRole('dialog').getByRole('button', { name: 'Discard' }).click();
    await p.getByRole('heading', { name: 'Nothing is waiting here' }).waitFor();
  });
  await step('a position is moved, and moved back', async () => {
    await p.goto(`${base}/groups/playground-workers`);
    const move = p.getByRole('button', { name: 'Move position' });
    await move.click({ trial: true }); // possible once the consumer of the last step has left
    await p.waitForTimeout(1500); // the numbers are up to a second old
    const was = await p.locator('tbody tr').first().locator('td').first().innerText();
    await move.click();
    await axe(p, 'the move dialog');
    await p.getByRole('dialog').getByRole('button', { name: 'Move position' }).click();
    await toast(p, 'continues from the oldest message').waitFor();
    await p.waitForFunction((w) => document.querySelector('tbody td').innerText !== w, was);
    await p.getByRole('button', { name: 'Undo' }).click();
    await p.waitForFunction((w) => document.querySelector('tbody td').innerText === w, was);
  });
  await step('playground: nothing stays behind', async () => {
    await p.goto(`${base}/play`);
    await p.getByRole('button', { name: /^Remove what is left/ }).click();
    await p.getByRole('button', { name: /^Remove what is left/ }).waitFor({ state: 'detached' });
    const { topics: left, groups } = await (await p.request.get(`${base}/api/cluster`)).json();
    expect(!left.some((t) => t.name.startsWith('playground')) && !(groups ?? []).some((g) => g.name.startsWith('playground')), 'a topic or a group is left');
  });
};
const ways = async () => {
  const p = await open('/');
  await step('from a belt to a group to its queue to a message', async () => {
    await p.locator('.belt').getByRole('link', { name: 'shipping' }).first().click();
    await p.getByRole('heading', { name: 'shipping', level: 1 }).waitFor();
    await p.getByRole('link', { name: 'orders 1' }).click();
    await p.getByRole('list', { name: 'Copies of this partition' }).locator('li').nth(1).getByRole('button').click();
    await p.getByRole('link', { name: 'Read messages' }).click();
    await p.locator('tbody button').first().click();
    await p.locator('.drawer').getByText('Who has handled it').waitFor();
    await p.locator('.drawer .status').first().waitFor();
    await p.keyboard.press('Escape');
    expect(await p.evaluate(() => document.activeElement?.closest('tbody') !== null), 'the focus did not return to the row');
  });
  await step('the palette finds a group and the keyboard opens it', async () => {
    await p.locator('body').press('ControlOrMeta+k');
    await p.getByRole('dialog').getByRole('combobox').fill('group payment');
    await axe(p, 'the palette');
    await p.keyboard.press('Enter');
    await p.getByRole('heading', { name: 'payment', level: 1 }).waitFor();
  });
  await step('hold the picture', async () => {
    await p.getByRole('button', { name: 'Live' }).click();
    await go(p, 'Topics');
    const cell = p.locator('tbody tr', { hasText: 'orders' }).first(), was = await cell.innerText();
    await p.waitForTimeout(2500);
    expect((await cell.innerText()) === was, 'numbers move although the picture is held');
    await p.getByRole('button', { name: /^Held/ }).click();
    await p.waitForFunction((w) => document.querySelector('tbody tr').innerText !== w, was);
  });
  await step('every client example copies', async () => {
    await go(p, 'Client code');
    for (const name of ['Python', 'Node.js', 'Go', 'Java', 'HTTP', 'Command line']) {
      await p.getByRole('button', { name, exact: true }).click();
      expect((await p.locator('main pre').first().innerText()).includes('orders'), `${name} does not use the chosen topic`);
    }
  });
  await step('preferences stay after a reload', async () => {
    await p.getByRole('button', { name: 'Preferences' }).click();
    await axe(p, 'the preferences');
    await p.getByRole('button', { name: 'Light', exact: true }).click();
    await p.getByRole('button', { name: 'Compact' }).click();
    await p.reload();
    await p.waitForFunction(() => document.documentElement.dataset.theme === 'light' && document.documentElement.dataset.density === 'compact');
  });
};
const phone = async () => {
  const p = await open('/', { viewport: { width: 390, height: 844 }, hasTouch: true, isMobile: true });
  await step('phone: menu, messages, one message', async () => {
    await p.getByRole('button', { name: 'Pages', exact: true }).tap();
    await axe(p, 'the menu on a phone');
    await p.locator('#nav').getByRole('link', { name: 'Messages' }).tap();
    await p.locator('tbody button').first().tap();
    await p.locator('.drawer').getByText('Who has handled it').waitFor();
    await axe(p, 'a message on a phone');
    await p.getByRole('button', { name: 'Close message' }).tap();
    await p.locator('.drawer').waitFor({ state: 'detached' });
  });
};
const began = Date.now();
await Promise.all([looks(), looks(), looks(), topics(), play(), ways(), phone()]);
await browser.close();
console.log(problems.length ? [...new Set(problems)].join('\n') : `${pages.length} views at ${sizes.length} sizes, accessibility rules in both themes and ${done} tasks: no problems.`);
console.log(`${Math.round((Date.now() - began) / 1000)} s`);
process.exit(problems.length ? 1 : 0);
