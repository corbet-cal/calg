import { expect, test, type Page } from "@playwright/test";

const shots = process.env.SHOT_DIR;
const shot = (page: Page, project: string, name: string) =>
  shots ? page.screenshot({ path: `${shots}/${project}-${name}.png`, fullPage: true }) : undefined;

test.beforeEach(async ({ page, request }) => {
  await request.post("/__reset");
  await page.goto("/");
  await expect(page.getByRole("heading", { name: "Your calendars, the same everywhere" })).toBeVisible();
});

const tab = (page: Page, name: string) => page.getByRole("tab", { name }).click();
const dialog = (page: Page) => page.getByRole("dialog");

test("Check and switch on goes through the preview", async ({ page }, info) => {
  const row = page.locator('tr[data-conn="fastmail"]');
  await expect(row.getByTestId("state-fastmail")).toHaveText("waiting for you");
  await shot(page, info.project.name, "accounts");
  await row.getByRole("button", { name: "Check and switch on" }).click();

  await expect(dialog(page)).toBeVisible();
  await expect(dialog(page)).toContainText("Nothing has changed yet");
  await expect(dialog(page)).toContainText("Changed on both sides: Interview with Acme");
  // until the winner is chosen the loser is named only as "if <side> wins"
  await expect(dialog(page).getByTestId("conflict")).toContainText("If you keep our server's, the Fastmail version is replaced.");
  await expect(dialog(page).getByTestId("conflict")).toContainText("If you keep Fastmail's, the version on our server is replaced.");
  const execute = dialog(page).getByRole("button", { name: "Do it" });
  await expect(execute).toBeDisabled(); // the first run needs a winner
  if (shots) {
    // tall enough for the whole dialog in the picture, with one list of events open
    await page.setViewportSize({ width: 1280, height: 1300 });
    await dialog(page).locator("summary").first().click();
  }
  await shot(page, info.project.name, "preview");
  await dialog(page).getByLabel("Keep Fastmail's").check();
  await expect(dialog(page).getByTestId("conflict")).toContainText("The version on our server is replaced.");
  await dialog(page).getByLabel("Keep our server's").check();
  await expect(dialog(page).getByTestId("conflict")).toContainText("The Fastmail version is replaced. It said: Interview, 10:00.");
  await execute.click();

  await expect(dialog(page)).toBeHidden();
  await expect(row.getByTestId("state-fastmail")).toHaveText("on");
  await tab(page, "What happened");
  await expect(page.getByRole("row", { name: /First import/ }).first()).toBeVisible();
});

test("a preview that moved is shown again before it runs", async ({ page, request }) => {
  await request.post("/__stale");
  await page.locator('tr[data-conn="fastmail"]').getByRole("button", { name: "Check and switch on" }).click();
  await dialog(page).getByLabel("Keep Fastmail's").check();
  await dialog(page).getByRole("button", { name: "Do it" }).click();
  await expect(dialog(page)).toContainText("Something changed while you were reading");
  await expect(dialog(page).getByRole("button", { name: "Do it" })).toBeDisabled(); // asks for the winner again
  await dialog(page).getByLabel("Keep our server's").check();
  await dialog(page).getByRole("button", { name: "Do it" }).click();
  await expect(page.getByTestId("state-fastmail")).toHaveText("on");
});

test("ticks: off and on, proposals marked, a cell without a pair", async ({ page }, info) => {
  await tab(page, "Which calendars");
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

test("a calendar set up for you is locked and explained; a paused one offers Look at it", async ({ page }) => {
  await tab(page, "Which calendars");
  await expect(page.getByRole("checkbox", { name: "med with iCloud" })).toBeDisabled();
  await expect(page.getByRole("checkbox", { name: "med with iCloud" })).toBeChecked();
  await expect(page.getByRole("img", { name: /set up for you: .*medical appointments/i })).toBeVisible();
  await expect(page.getByRole("heading", { name: "Set up for you" })).toBeVisible();
  await expect(page.locator("ul.why")).toContainText("Medical appointments must always show on your phone");

  const order = page.locator('tr[data-cal="order"]');
  await expect(order).toContainText("paused: This would remove 14 events on our server, more than your limit of 10");
  await order.getByRole("button", { name: "Look at it" }).click();
  await expect(dialog(page)).toContainText("14 removed");
  await dialog(page).getByRole("button", { name: "Do it" }).click();
  await expect(dialog(page)).toBeHidden();
  await expect(order).not.toContainText("paused");
});

test("Stop, switch on again through a preview, and STOP EVERYTHING", async ({ page }) => {
  const icloud = page.locator('tr[data-conn="icloud"]');
  await expect(page.getByText("Stop halts it at once; nothing is deleted.")).toBeVisible();
  await icloud.getByRole("button", { name: "Stop" }).click();
  await expect(icloud.getByTestId("state-icloud")).toHaveText("stopped");
  await icloud.getByRole("button", { name: "Check and switch on again" }).click();
  await expect(dialog(page)).toContainText("Nothing has changed yet");
  await dialog(page).getByRole("button", { name: "Do it" }).click();
  await expect(icloud.getByTestId("state-icloud")).toHaveText("on");

  await page.getByRole("button", { name: "STOP EVERYTHING" }).click();
  await expect(page.getByTestId("state-icloud")).toHaveText("stopped");
  await expect(page.getByTestId("state-fastmail")).toHaveText("stopped");
  await expect(page.getByRole("button", { name: "STOP EVERYTHING" })).toBeDisabled();
});

test("what happened: a row arrives by itself and a failing row updates in place", async ({ page, request }, info) => {
  await tab(page, "What happened");
  await shot(page, info.project.name, "what-happened");
  await expect(page.locator(".pill")).toHaveText("up to date");
  const fail = page.getByRole("row", { name: /Quarterly review/ });
  await expect(fail).toContainText("failed");
  await expect(page.getByRole("row", { name: /First import/ })).toContainText("iCloud → our server");
  await expect(fail).toContainText("read-only");
  const before = await page.locator("table.traffic tbody tr").count();

  await request.post("/__emit", { data: { title: "Arrived while open" } });
  await expect(page.getByRole("row", { name: /Arrived while open/ })).toContainText("ok");
  await expect(page.locator("table.traffic tbody tr")).toHaveCount(before + 1);

  await request.post("/__emit", { data: { update: true } });
  await expect(fail).not.toContainText("failed");
  await expect(page.locator("table.traffic tbody tr")).toHaveCount(before + 1); // updated, not added
});

test("a gone sign-in is shown, nothing is hidden, and signing in again clears it", async ({ page, request }, info) => {
  await expect(page.getByTestId("signin")).toHaveCount(0);
  await request.post("/__signin");
  await page.reload();
  const note = page.getByTestId("signin");
  await expect(note).toBeVisible();
  await expect(note).toContainText("Your sign-in has run out");
  await expect(note).toContainText("Nothing is deleted");
  // the accounts and their calendars are still there
  await expect(page.getByRole("tab", { name: "Accounts" })).toBeVisible();
  await expect(page.getByRole("button", { name: "STOP EVERYTHING" })).toBeVisible();
  await shot(page, info.project.name, "signin");
  await note.getByRole("link", { name: "Sign in again" }).click();
  await expect(page.getByRole("heading", { name: "Your calendars, the same everywhere" })).toBeVisible();
  await expect(page.getByTestId("signin")).toHaveCount(0);
});
