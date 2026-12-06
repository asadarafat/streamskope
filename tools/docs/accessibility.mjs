/* global document */
import { expect } from "@playwright/test";

export async function prepareAccessibilityAudit(page) {
  await page.locator('dialog[aria-modal="true"]').waitFor({ state: "attached" });
  // Inspect a settled animation frame; every actual accessibility finding fails.
  await page.waitForFunction(() => {
    const modal = [...document.querySelectorAll("body > div")]
      .map((host) => host.shadowRoot?.querySelector('dialog[aria-modal="true"]'))
      .find(Boolean);
    return (
      modal &&
      modal
        .getAnimations({ subtree: true })
        .every((animation) => animation.playState !== "running") &&
      [...document.querySelectorAll(".md-sidebar--primary, .md-overlay, .md-dialog")].every(
        (element) =>
          element
            .getAnimations({ subtree: true })
            .every((animation) => animation.playState !== "running"),
      )
    );
  });
}

export async function checkSearchKeyboard(page, accessible) {
  const input = page.getByRole("combobox", { name: "Search", exact: true });
  const results = page.getByRole("listbox", { name: "Search results" });
  await input.fill("Secret retrieval");
  await expect(results.getByRole("option").first()).toBeVisible();
  await expect(input).toHaveAttribute("aria-expanded", "true");
  await expect(input).toHaveAttribute("aria-controls", await results.getAttribute("id"));
  const first = await input.getAttribute("aria-activedescendant");
  await input.press("ArrowDown");
  await expect(input).not.toHaveAttribute("aria-activedescendant", first);
  await expect(input).toHaveAttribute(
    "aria-activedescendant",
    await results.getByRole("option", { selected: true }).getAttribute("id"),
  );
  await accessible();

  const filterButton = page.getByRole("button", { name: "Filters", exact: true });
  await filterButton.focus();
  await page.keyboard.press("Enter");
  await expect(filterButton).toHaveAttribute("aria-expanded", "true");
  const filters = page.locator(`[id="${await filterButton.getAttribute("aria-controls")}"]`);
  await expect(filters).toBeVisible();
  await expect(filters).toHaveAttribute("aria-hidden", "false");
  await expect(filters).not.toHaveAttribute("inert");
  await accessible();
  // With no tag filters, the last real control wraps to Close search.
  await filterButton.focus();
  await page.keyboard.press("Tab");
  const close = page.getByRole("button", { name: "Close search" });
  await expect(close).toBeFocused();
  await page.keyboard.press("Shift+Tab");
  await expect(filterButton).toBeFocused();
  await page.keyboard.press("Enter");
  await expect(filterButton).toHaveAttribute("aria-expanded", "false");
  await expect(filters).toHaveAttribute("aria-hidden", "true");
  await expect(filters).toHaveCSS("opacity", "0");
  await expect(filters).toHaveAttribute("inert", "");

  await input.fill("no-such-document-4f0719");
  await expect(results.getByRole("option")).toHaveCount(0);
  await expect(input).toHaveAttribute("aria-expanded", "false");
  await expect(input).not.toHaveAttribute("aria-activedescendant", /.+/);
  await accessible();
  await close.focus();
  await page.keyboard.press("Enter");
  await expect(input).toHaveCount(0);
}
