import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { fireEvent, render, screen } from "@testing-library/react";
import { MemoryRouter } from "react-router-dom";
import ProductCard from "@/components/ProductCard";
import { CartProvider, CART_STORAGE_KEY } from "@/context/CartContext";
import type { GroupedProduct } from "@/lib/api";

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

const sampleGroup: GroupedProduct = {
  group_id: "group-123",
  group_name: "Млеко Бимилк 1L",
  main_category: "Млечни производи",
  sub_category: "Млеко",
  products: [
    {
      product_id: "p-vero",
      name: "Млеко Бимилк 1L",
      price: 79,
      regular_price: null,
      singular_price: "79 ден./л",
      market: "vero",
      in_stock: true,
      image: "https://example.com/milk.png",
      link: "https://example.com/vero-milk",
    },
    {
      product_id: "p-kam",
      name: "Млеко Бимилк 1L",
      price: 62,
      regular_price: 75,
      singular_price: "62 ден./л",
      market: "kam",
      in_stock: true,
      image: "https://example.com/milk-kam.png",
      link: "https://example.com/kam-milk",
    },
    {
      product_id: "p-spar",
      name: "Млеко Бимилк 1L",
      price: 71,
      regular_price: null,
      singular_price: "71 ден./л",
      market: "spar",
      in_stock: true,
      image: null,
      link: "https://example.com/spar-milk",
    },
  ],
};

const renderCard = (group: GroupedProduct, view: "grid" | "list" = "grid") =>
  render(
    <MemoryRouter>
      <CartProvider>
        <ProductCard group={group} view={view} />
      </CartProvider>
    </MemoryRouter>,
  );

describe("ProductCard", () => {
  beforeEach(() => {
    vi.stubGlobal("localStorage", createMemoryStorage());
  });

  afterEach(() => {
    vi.unstubAllGlobals();
  });

  it("renders compact grid mode with aspect-square image, cheapest price, market count link, and no multi-market price list", () => {
    const { container } = renderCard(sampleGroup, "grid");

    const imageStage = container.querySelector(".image-stage");
    expect(imageStage).toHaveClass("aspect-square");

    expect(screen.getByText("од 62 ден.")).toBeInTheDocument();
    expect(screen.getByText("КАМ")).toBeInTheDocument();

    const marketCountLink = screen.getByRole("link", { name: /3 маркети/i });
    expect(marketCountLink).toHaveAttribute(
      "href",
      "/product?g_id=group-123",
    );

    // Must not render prices for other markets in grid mode
    expect(screen.queryByText(/79 ден\./)).not.toBeInTheDocument();
    expect(screen.queryByText(/71 ден\./)).not.toBeInTheDocument();
    expect(screen.queryByText("Веро")).not.toBeInTheDocument();
    expect(screen.queryByText("SPAR")).not.toBeInTheDocument();
  });

  it("renders horizontal list mode with 1:1 thumbnail, price range, cheapest market, and savings/sale indicators", () => {
    renderCard(sampleGroup, "list");

    const thumbLink = screen.getByRole("link", {
      name: "Детали за Млеко Бимилк 1L",
    });
    expect(thumbLink).toHaveClass("h-20", "w-20");

    expect(screen.getByText("62 – 79 ден.")).toBeInTheDocument();
    expect(screen.getByText("од 62 ден.")).toBeInTheDocument();
    expect(screen.getByText("КАМ")).toBeInTheDocument();
    expect(screen.getByText("во 3 маркети")).toBeInTheDocument();
    expect(
      screen.getByLabelText("Заштеда до 17 денари"),
    ).toBeInTheDocument();
    expect(screen.getByLabelText(/На акција/i)).toBeInTheDocument();
  });

  it("adds cheapest offer on quick-add click and switches to quantity stepper", () => {
    renderCard(sampleGroup, "grid");

    const addBtn = screen.getByRole("button", {
      name: "Додај Млеко Бимилк 1L од КАМ во кошничка",
    });
    fireEvent.click(addBtn);

    // Should now display the quantity stepper at 1
    expect(screen.getByText("1")).toBeInTheDocument();
    const incBtn = screen.getByRole("button", {
      name: "Зголеми количина за Млеко Бимилк 1L (КАМ)",
    });
    const decBtn = screen.getByRole("button", {
      name: "Намали количина за Млеко Бимилк 1L (КАМ)",
    });

    const stored = JSON.parse(localStorage.getItem(CART_STORAGE_KEY) || "[]");
    expect(stored).toHaveLength(1);
    expect(stored[0].product.product_id).toBe("p-kam");
    expect(stored[0].groupId).toBe("group-123");
    expect(stored[0].quantity).toBe(1);

    fireEvent.click(incBtn);
    expect(screen.getByText("2")).toBeInTheDocument();

    fireEvent.click(decBtn);
    fireEvent.click(decBtn);
    expect(
      screen.getByRole("button", {
        name: "Додај Млеко Бимилк 1L од КАМ во кошничка",
      }),
    ).toBeInTheDocument();
  });
});
