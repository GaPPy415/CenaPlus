import { describe, it, expect, beforeEach } from "vitest";
import { render, screen, fireEvent, waitFor } from "@testing-library/react";
import { ThemeProvider } from "next-themes";

import ThemeToggle from "@/components/ThemeToggle";

describe("ThemeToggle", () => {
  beforeEach(() => {
    document.documentElement.classList.remove("light", "dark");
  });

  it("shows moon for switching to dark mode and sun for switching to light mode", async () => {
    const { container } = render(
      <ThemeProvider attribute="class" defaultTheme="light" enableSystem={false}>
        <ThemeToggle />
      </ThemeProvider>
    );

    const moon = container.querySelector("svg.lucide-moon");
    const sun = container.querySelector("svg.lucide-sun");

    expect(moon).not.toBeNull();
    expect(sun).not.toBeNull();

    // Light mode: Moon is visible (action: switch to dark), Sun is hidden.
    expect(moon?.getAttribute("class")).toContain("scale-100");
    expect(moon?.getAttribute("class")).toContain("dark:scale-0");

    // Dark mode: Sun is visible (action: switch to light), Moon is hidden.
    expect(sun?.getAttribute("class")).toContain("scale-0");
    expect(sun?.getAttribute("class")).toContain("dark:scale-100");

    const button = screen.getByRole("button", { name: "Промени тема" });

    fireEvent.click(button);
    await waitFor(() => {
      expect(document.documentElement.classList.contains("dark")).toBe(true);
    });

    fireEvent.click(button);
    await waitFor(() => {
      expect(document.documentElement.classList.contains("dark")).toBe(false);
    });
  });
});
