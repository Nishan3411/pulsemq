import { expect } from "@playwright/test";

export const pages = ["/", "/measurements/", "/docs/"];

/** Drive the simulator, compare the recorded failures, switch the language, read the measurements. */
export async function task(page) {
  await page.getByRole("link", { name: "Try it" }).click();
  const lab = page.locator("#try"), waiting = (g) => lab.locator("li", { hasText: g }).locator("b").innerText().then((t) => parseInt(t, 10));
  await lab.getByRole("button", { name: "Stop notification" }).click();
  await expect(lab.getByRole("status")).toContainText("The others go on.");
  await expect.poll(() => waiting("notification"), { timeout: 15000 }).toBeGreaterThan(20);
  expect(await waiting("payment")).toBeLessThan(8);
  await lab.getByRole("slider").fill("2");
  await lab.getByRole("button", { name: "Start notification" }).click();
  await expect.poll(() => waiting("notification"), { timeout: 15000 }).toBeLessThan(8);
  await lab.getByRole("button", { name: "Break a message" }).click();
  const back = lab.getByRole("button", { name: /^Send back/ });
  await expect(back).toBeEnabled({ timeout: 20000 });
  while (await back.isEnabled()) { await back.click(); await page.waitForTimeout(400); }

  const plug = page.locator("#plug"), silent = plug.locator("dd").first(), lost = plug.locator("dd").last();
  for (const name of ["Freeze it", "Stop it properly", "Kill it"]) { await plug.getByRole("button", { name }).click(); await expect(lost).toHaveText(/^00 of/); }
  await expect(silent).toContainText("three runs");
  await plug.getByRole("button", { name: "Play in real time" }).click();
  await page.waitForTimeout(600);
  expect(Number(await plug.locator("output").first().innerText())).toBeLessThan(100);
  await plug.getByRole("button", { name: "Show all" }).click();
  expect(Number(await plug.locator("output").first().innerText())).toBeGreaterThan(200);

  const code = page.locator(".code");
  for (const [name, text] of [["Go", "client.New("], ["Java", "try (Client"], ["HTTP", "curl -X POST"], ["Command line", "pulsemq produce orders"]]) { await code.getByRole("button", { name, exact: true }).click(); await expect(code.locator("pre").first()).toContainText(text); }
  await page.getByRole("link", { name: "All measurements" }).click();
  await expect(page.getByRole("heading", { level: 1 })).toHaveText("Measured, and how.");
}
