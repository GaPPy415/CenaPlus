import { useState } from "react";
import { afterEach, describe, expect, it, vi } from "vitest";
import {
  cleanup,
  fireEvent,
  render,
  screen,
  waitFor,
} from "@testing-library/react";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { MemoryRouter, Route, Routes, useLocation } from "react-router-dom";
import SearchCombobox from "@/components/SearchCombobox";
import SearchResults from "@/pages/SearchResults";
import { CartProvider } from "@/context/CartContext";

afterEach(() => {
  cleanup();
  vi.restoreAllMocks();
});

const LocationDisplay = () => {
  const loc = useLocation();
  return <div data-testid="location">{`${loc.pathname}${loc.search}`}</div>;
};

const ComboboxHarness = () => {
  const [val, setVal] = useState("");
  return (
    <>
      <SearchCombobox value={val} onValueChange={setVal} variant="header" />
      <LocationDisplay />
    </>
  );
};

describe("SearchCombobox & SearchResults quantity fallback", () => {
  it("fetches live manufacturer, category, and product suggestions and navigates on click", async () => {
    const fetchMock = vi.spyOn(globalThis, "fetch").mockResolvedValue({
      ok: true,
      json: async () => ({
        query: "bim",
        quantity_requested: null,
        manufacturers: [
          { name: "бимилк", display_name: "Бимилк", groups: 105 },
        ],
        categories: [
          { main_category: "Млечни производи", sub_category: "Млеко" },
        ],
        products: [
          {
            group_id: "g-1",
            group_name: "Bimilk – Млеко 2,8% 1l",
            main_category: "Млечни производи",
            sub_category: "Млеко",
            min_price: 69,
            market_count: 6,
            on_sale: true,
            image: null,
          },
        ],
      }),
    } as Response);

    const qc = new QueryClient({
      defaultOptions: { queries: { retry: false } },
    });
    render(
      <QueryClientProvider client={qc}>
        <MemoryRouter initialEntries={["/"]}>
          <ComboboxHarness />
        </MemoryRouter>
      </QueryClientProvider>,
    );

    const input = screen.getByRole("combobox");
    fireEvent.focus(input);
    fireEvent.change(input, { target: { value: "bim" } });

    await waitFor(() => {
      expect(fetchMock).toHaveBeenCalled();
      expect(screen.getByText("Бимилк")).toBeInTheDocument();
      expect(screen.getByText("Млечни производи")).toBeInTheDocument();
      expect(screen.getAllByText("Млеко").length).toBeGreaterThanOrEqual(1);
      expect(screen.getByText("Bimilk – Млеко 2,8% 1l")).toBeInTheDocument();
    });

    fireEvent.click(screen.getByText("Бимилк"));
    await waitFor(() => {
      expect(screen.getByTestId("location").textContent).toContain(
        "/manufacturer?manufacturer_name=%D0%B1%D0%B8%D0%BC%D0%B8%D0%BB%D0%BA",
      );
    });
  });

  it("renders the quantity fallback notice when requested size has no exact matches", async () => {
    vi.spyOn(globalThis, "fetch").mockResolvedValue({
      ok: true,
      json: async () => ({
        total: 1,
        page: 1,
        per_page: 24,
        quantity_requested: "7л",
        quantity_fallback: true,
        data: [
          {
            group_id: "g-1",
            group_name: "Bimilk – Млеко 2,8% 1l",
            main_category: "Млечни производи",
            sub_category: "Млеко",
            similarity: 4.2,
            products: [
              {
                product_id: "p-1",
                name: "Bimilk Млеко 1L",
                price: 69,
                regular_price: null,
                singular_price: "69 ден/л",
                market: "vero",
                in_stock: true,
                image: null,
                link: null,
              },
            ],
          },
        ],
      }),
    } as Response);

    const qc = new QueryClient({
      defaultOptions: { queries: { retry: false } },
    });
    render(
      <QueryClientProvider client={qc}>
        <CartProvider>
          <MemoryRouter
            initialEntries={[
              "/search?q=%D0%BC%D0%BB%D0%B5%D0%BA%D0%BE+7%D0%BB",
            ]}
          >
            <Routes>
              <Route path="/search" element={<SearchResults />} />
            </Routes>
          </MemoryRouter>
        </CartProvider>
      </QueryClientProvider>,
    );

    await waitFor(() => {
      expect(
        screen.getByText(/Не беа најдени релевантни производи во количина од/i),
      ).toBeInTheDocument();
      expect(screen.getByText("7л")).toBeInTheDocument();
    });
  });
});
