import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { fireEvent, render, screen } from "@testing-library/react";
import { ViewModeToggle } from "@/components/CatalogControls";
import { useViewMode, VIEW_MODE_STORAGE_KEY } from "@/lib/catalog";

const createMemoryStorage = (): Storage => {
  const store = new Map<string, string>();
  return {
    get length() {
      return store.size;
    },
    clear: () => store.clear(),
    getItem: (k: string) => store.get(k) ?? null,
    key: (i: number) => Array.from(store.keys())[i] ?? null,
    removeItem: (k: string) => {
      store.delete(k);
    },
    setItem: (k: string, v: string) => {
      store.set(k, String(v));
    },
  };
};

const mockMatchMedia = (matchesMobile: boolean) => {
  Object.defineProperty(window, "matchMedia", {
    writable: true,
    value: (query: string) => ({
      matches: query === "(max-width: 639px)" ? matchesMobile : false,
      media: query,
      onchange: null,
      addListener: () => {},
      removeListener: () => {},
      addEventListener: () => {},
      removeEventListener: () => {},
      dispatchEvent: () => {},
    }),
  });
};

const ViewModeHarness = () => {
  const [viewMode, setViewMode] = useViewMode();
  return (
    <div>
      <span data-testid="current-view">{viewMode}</span>
      <ViewModeToggle viewMode={viewMode} onChange={setViewMode} />
    </div>
  );
};

describe("useViewMode and ViewModeToggle", () => {
  beforeEach(() => {
    vi.stubGlobal("localStorage", createMemoryStorage());
    mockMatchMedia(false);
  });

  afterEach(() => {
    vi.unstubAllGlobals();
    mockMatchMedia(false);
  });

  it("defaults to grid on desktop when nothing is stored", () => {
    mockMatchMedia(false);
    render(<ViewModeHarness />);

    expect(screen.getByTestId("current-view")).toHaveTextContent("grid");
    expect(screen.getByRole("button", { name: "Мрежен приказ" })).toHaveAttribute(
      "aria-pressed",
      "true",
    );
    expect(screen.getByRole("button", { name: "Листа" })).toHaveAttribute(
      "aria-pressed",
      "false",
    );
  });

  it("defaults to list on mobile (<640px) when nothing is stored", () => {
    mockMatchMedia(true);
    render(<ViewModeHarness />);

    expect(screen.getByTestId("current-view")).toHaveTextContent("list");
    expect(screen.getByRole("button", { name: "Листа" })).toHaveAttribute(
      "aria-pressed",
      "true",
    );
    expect(screen.getByRole("button", { name: "Мрежен приказ" })).toHaveAttribute(
      "aria-pressed",
      "false",
    );
  });

  it("toggles between grid and list, updates aria-pressed, and persists to localStorage", () => {
    render(<ViewModeHarness />);

    const gridBtn = screen.getByRole("button", { name: "Мрежен приказ" });
    const listBtn = screen.getByRole("button", { name: "Листа" });

    fireEvent.click(listBtn);
    expect(screen.getByTestId("current-view")).toHaveTextContent("list");
    expect(listBtn).toHaveAttribute("aria-pressed", "true");
    expect(gridBtn).toHaveAttribute("aria-pressed", "false");
    expect(localStorage.getItem(VIEW_MODE_STORAGE_KEY)).toBe("list");

    fireEvent.click(gridBtn);
    expect(screen.getByTestId("current-view")).toHaveTextContent("grid");
    expect(gridBtn).toHaveAttribute("aria-pressed", "true");
    expect(listBtn).toHaveAttribute("aria-pressed", "false");
    expect(localStorage.getItem(VIEW_MODE_STORAGE_KEY)).toBe("grid");
  });

  it("prefers stored preference over responsive matchMedia default", () => {
    localStorage.setItem(VIEW_MODE_STORAGE_KEY, "grid");
    mockMatchMedia(true);
    render(<ViewModeHarness />);

    expect(screen.getByTestId("current-view")).toHaveTextContent("grid");
    expect(screen.getByRole("button", { name: "Мрежен приказ" })).toHaveAttribute(
      "aria-pressed",
      "true",
    );
  });
});
