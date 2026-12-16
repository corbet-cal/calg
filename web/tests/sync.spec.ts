import { expect, test, type Page } from "@playwright/test";

const shots = process.env.SHOT_DIR;
const shot = (page: Page, project: string, name: string) =>
  shots ? page.screenshot({ path: `${shots}/${project}-${name}.png`, fullPage: true }) : undefined;

test.beforeEach(async ({ page, request }) => {
  await request.post("/__reset");
  await page.goto("/");
  await expect(page.getByRole("heading", { name: "Calendar sync" })).toBeVisible();
});

const tab = (page: Page, name: string) => page.getByRole("tab", { name }).click();
const dialog = (page: Page) => page.getByRole("dialog");

test("Confirm a proposed connection goes through the preview", async ({ page }, info) => {
  const row = page.locator('tr[data-conn="fastmail"]');
  await expect(row.getByTestId("state-fastmail")).toHaveText("proposed");
  await row.getByRole("button", { name: "Confirm" }).click();

  await expect(dialog(page)).toBeVisible();
  await expect(dialog(page)).toContainText("Nothing has been written yet");
  await expect(dialog(page)).toContainText("conflict: Interview with Acme");
  // until the winner is chosen the loser is named only as "if <side> wins"
  await expect(dialog(page).getByTestId("conflict")).toContainText("If our server wins, the outside copy loses.");
  await expect(dialog(page).getByTestId("conflict")).toContainText("If the outside account wins, the server's copy loses.");
  const execute = dialog(page).getByRole("button", { name: "Execute" });
  await expect(execute).toBeDisabled(); // the first run needs a winner
  await shot(page, info.project.name, "preview");
  await dialog(page).getByLabel("The outside account wins").check();
  await expect(dialog(page).getByTestId("conflict")).toContainText("The server's copy loses.");
  await dialog(page).getByLabel("Our server wins").check();
  await expect(dialog(page).getByTestId("conflict")).toContainText("The outside copy loses. It said: Interview, 10:00");
  await execute.click();

  await expect(dialog(page)).toBeHidden();
  await expect(row.getByTestId("state-fastmail")).toHaveText("live");
  await tab(page, "Traffic");
  await expect(page.getByRole("row", { name: /First import/ }).first()).toBeVisible();
});

test("a plan that moved is shown again before it runs", async ({ page, request }) => {
  await request.post("/__stale");
  await page.locator('tr[data-conn="fastmail"]').getByRole("button", { name: "Confirm" }).click();
  await dialog(page).getByLabel("The outside account wins").check();
  await dialog(page).getByRole("button", { name: "Execute" }).click();
  await expect(dialog(page)).toContainText("The plan changed while you were reading");
  await expect(dialog(page).getByRole("button", { name: "Execute" })).toBeDisabled(); // asks for the winner again
  await dialog(page).getByLabel("Our server wins").check();
  await dialog(page).getByRole("button", { name: "Execute" }).click();
  await expect(page.getByTestId("state-fastmail")).toHaveText("live");
});

test("ticks: off and on, proposals marked, a cell without a pair", async ({ page }, info) => {
  await tab(page, "What goes where");
  const net = page.getByRole("checkbox", { name: "networking with iCloud" });
  await expect(net).toBeChecked();
  await net.uncheck();
  await expect(net).not.toBeChecked();
  await net.check();
  await expect(net).toBeChecked();

  // proposed pairs carry a star and do nothing yet
  await expect(page.locator('tr[data-cal="networking"] td').nth(1)).toContainText("*");
  // acct has no pair with Fastmail yet: ticking creates one
  const acct = page.getByRole("checkbox", { name: "acct with Fastmail" });
  await expect(acct).not.toBeChecked();
  await acct.check();
  await expect(acct).toBeChecked();
  await shot(page, info.project.name, "grid");
});

test("a declared pair is locked and explained; a held pair offers Review", async ({ page }) => {
  await tab(page, "What goes where");
  await expect(page.getByRole("checkbox", { name: "med with iCloud" })).toBeDisabled();
  await expect(page.getByRole("checkbox", { name: "med with iCloud" })).toBeChecked();
  await expect(page.getByRole("img", { name: /declared: .*medical appointments/ })).toBeVisible();
  await expect(page.getByRole("heading", { name: "Declared setups" })).toBeVisible();
  await expect(page.locator("ul.why")).toContainText("medical appointments must always show on your phone");

  const order = page.locator('tr[data-cal="order"]');
  await expect(order).toContainText("held: A run would remove 14 events");
  await order.getByRole("button", { name: "Review" }).click();
  await expect(dialog(page)).toContainText("-14");
  await dialog(page).getByRole("button", { name: "Execute" }).click();
  await expect(dialog(page)).toBeHidden();
  await expect(order).not.toContainText("held");
});

test("Stop, Resume through a preview, and STOP ALL", async ({ page }) => {
  const icloud = page.locator('tr[data-conn="icloud"]');
  await expect(page.getByText("a change already being sent completes")).toBeVisible();
  await icloud.getByRole("button", { name: "Stop" }).click();
  await expect(icloud.getByTestId("state-icloud")).toHaveText("stopped");
  await icloud.getByRole("button", { name: "Resume" }).click();
  await expect(dialog(page)).toContainText("Nothing has been written yet");
  await dialog(page).getByRole("button", { name: "Execute" }).click();
  await expect(icloud.getByTestId("state-icloud")).toHaveText("live");

  await page.getByRole("button", { name: "STOP ALL" }).click();
  await expect(page.getByTestId("state-icloud")).toHaveText("stopped");
  await expect(page.getByTestId("state-fastmail")).toHaveText("stopped");
  await expect(page.getByRole("button", { name: "STOP ALL" })).toBeDisabled();
});

test("traffic: a row arrives by itself and a failing row updates in place", async ({ page, request }) => {
  await tab(page, "Traffic");
  await expect(page.locator(".pill")).toHaveText("live");
  const fail = page.getByRole("row", { name: /Quarterly review/ });
  await expect(fail).toContainText("FAIL");
  await expect(fail).toContainText("read-only");
  const before = await page.locator("table.traffic tbody tr").count();

  await request.post("/__emit", { data: { title: "Arrived while open" } });
  await expect(page.getByRole("row", { name: /Arrived while open/ })).toContainText("ok");
  await expect(page.locator("table.traffic tbody tr")).toHaveCount(before + 1);

  await request.post("/__emit", { data: { update: true } });
  await expect(fail).not.toContainText("FAIL");
  await expect(page.locator("table.traffic tbody tr")).toHaveCount(before + 1); // updated, not added
});

test("a gone sign-in is shown, nothing is hidden, and signing in again clears it", async ({ page, request }, info) => {
  await expect(page.getByTestId("signin")).toHaveCount(0);
  await request.post("/__signin");
  await page.reload();
  const note = page.getByTestId("signin");
  await expect(note).toBeVisible();
  await expect(note).toContainText("no longer accepts your sign-in");
  await expect(note).toContainText("Nothing is deleted");
  // the connections and their pairs are still there
  await expect(page.getByRole("tab", { name: "Connections" })).toBeVisible();
  await expect(page.getByRole("button", { name: "STOP ALL" })).toBeVisible();
  await shot(page, info.project.name, "signin");
  await note.getByRole("link", { name: "Sign in again" }).click();
  await expect(page.getByRole("heading", { name: "Calendar sync" })).toBeVisible();
  await expect(page.getByTestId("signin")).toHaveCount(0);
});
