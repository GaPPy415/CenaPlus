import { describe, it, expect, vi, beforeEach, afterEach } from "vitest";
import { render, screen, fireEvent, waitFor } from "@testing-library/react";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { MemoryRouter, Route, Routes, useLocation } from "react-router-dom";
import { ThemeProvider } from "next-themes";

import { CartProvider } from "@/context/CartContext";
import Header from "@/components/Header";
import Manufacturers from "@/pages/Manufacturers";

const LocationEcho = () => {
  const loc = useLocation();
  return <div data-testid="loc">{`${loc.pathname}${loc.search}`}</div>;
};

const renderWithApp = (initialEntry: string) => {
  const qc = new QueryClient({
    defaultOptions: { queries: { retry: false } },
  });
  return render(
    <QueryClientProvider client={qc}>
      <ThemeProvider attribute="class" defaultTheme="light">
        <CartProvider>
          <MemoryRouter initialEntries={[initialEntry]}>
            <Header />
            <Routes>
              <Route path="/" element={<LocationEcho />} />
              <Route path="/manufacturers" element={<Manufacturers />} />
              <Route path="/manufacturer" element={<LocationEcho />} />
            </Routes>
          </MemoryRouter>
        </CartProvider>
      </ThemeProvider>
    </QueryClientProvider>
  );
};

const MOCK_MANUFACTURERS = {
  total: 2,
  page: 1,
  per_page: 48,
  data: [
    {
      name: "нивеа",
      display_name: "Нивеа",
      logo: "/api/images/abc",
      groups: 882,
      categories: 2,
      markets: 12,
    },
    {
      name: "подравка",
      display_name: "Подравка",
      logo: null,
      groups: 365,
      categories: 8,
      markets: 12,
    },
  ],
};

describe("Header manufacturers dropdown and /manufacturers directory", () => {
  const originalFetch = globalThis.fetch;

  beforeEach(() => {
    globalThis.fetch = vi.fn().mockResolvedValue({
      ok: true,
      status: 200,
      json: async () => MOCK_MANUFACTURERS,
    } as Response);
  });

  afterEach(() => {
    globalThis.fetch = originalFetch;
    vi.restoreAllMocks();
  });

  it("opens top-manufacturers dropdown on button click and navigates to /manufacturers via view-all link", async () => {
    renderWithApp("/");

    const toggleBtn = screen.getByRole("button", { name: "Производители" });
    fireEvent.click(toggleBtn);

    await waitFor(() => {
      expect(screen.getByText("Најголеми производители")).toBeInTheDocument();
      expect(screen.getByText("Нивеа")).toBeInTheDocument();
      expect(screen.getByText("Подравка")).toBeInTheDocument();
    });

    const allLink = screen.getByRole("link", { name: /Прикажи ги сите производители/i });
    fireEvent.click(allLink);

    await waitFor(() => {
      expect(screen.getByRole("heading", { name: "Производители", level: 1 })).toBeInTheDocument();
    });
  });

  it("lists all manufacturers on /manufacturers and opens ManufacturerView on card click", async () => {
    renderWithApp("/manufacturers");

    await waitFor(() => {
      expect(screen.getByText("Нивеа")).toBeInTheDocument();
      expect(screen.getByText("Подравка")).toBeInTheDocument();
    });

    const podravkaCard = screen.getByRole("link", { name: /Подравка/i });
    fireEvent.click(podravkaCard);

    await waitFor(() => {
      expect(screen.getByTestId("loc").textContent).toBe(
        `/manufacturer?manufacturer_name=${encodeURIComponent("подравка")}`
      );
    });
  });
});
