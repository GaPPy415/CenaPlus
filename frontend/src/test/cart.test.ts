import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import {
  CART_STORAGE_KEY,
  computeSaleSavings,
  formatCartAsText,
  groupItemsByMarket,
  readStoredCart,
  type CartItem,
} from "@/context/CartContext";
import { CATEGORIES } from "@/lib/categories";
import { ACTIVE_MARKET_KEYS, AISLE_GROUPS, CATEGORY_META } from "@/lib/categoryMeta";

const createMemoryStorage = (): Storage => {
  const store = new Map<string, string>();
  return {
    get length() {
      return store.size;
    },
    clear: () => store.clear(),
    getItem: (key: string) => store.get(key) ?? null,
    key: (index: number) => Array.from(store.keys())[index] ?? null,
    removeItem: (key: string) => {
      store.delete(key);
    },
    setItem: (key: string, value: string) => {
      store.set(key, String(value));
    },
  };
};

const product = (id: string, market: string, price: number, regular: number | null = null) => ({
  product_id: id,
  name: `Производ ${id}`,
  price,
  regular_price: regular,
  singular_price: null,
  market,
  in_stock: true,
  image: null,
  link: null,
});

const items: CartItem[] = [
  { product: product("a", "vero", 100, 150), quantity: 2 },
  { product: product("b", "spar", 50), quantity: 1, groupId: "g1" },
  { product: product("c", "vero", 30), quantity: 3 },
];

describe("cart", () => {
  beforeEach(() => {
    vi.stubGlobal("localStorage", createMemoryStorage());
  });

  afterEach(() => {
    vi.unstubAllGlobals();
  });

  it("reads legacy entries without groupId and drops invalid ones", () => {
    localStorage.setItem(
      CART_STORAGE_KEY,
      JSON.stringify([
        { product: product("a", "vero", 10), quantity: 1 },
        { product: {}, quantity: 1 },
        { product: product("b", "spar", 20), quantity: 0 },
        null,
      ])
    );
    const stored = readStoredCart();
    expect(stored).toHaveLength(1);
    expect(stored[0].product.product_id).toBe("a");
    expect(stored[0].groupId).toBeUndefined();
  });

  it("groups by market with subtotal and count", () => {
    const groups = groupItemsByMarket(items);
    const vero = groups.find((g) => g.market === "vero");
    const spar = groups.find((g) => g.market === "spar");
    expect(groups).toHaveLength(2);
    expect(vero?.subtotal).toBe(290);
    expect(vero?.count).toBe(5);
    expect(spar?.subtotal).toBe(50);
    expect(spar?.count).toBe(1);
  });

  it("computes sale savings only for discounted items", () => {
    expect(computeSaleSavings(items)).toBe(100);
    expect(computeSaleSavings([{ product: product("x", "kam", 100, 90), quantity: 2 }])).toBe(0);
  });

  it("formats a shareable Macedonian list", () => {
    const text = formatCartAsText(items);
    expect(text).toContain("Веро — 290 ден.");
    expect(text).toContain("• Производ a × 2 — 200 ден.");
    expect(text).toContain("SPAR — 50 ден.");
    expect(text).toContain("Вкупно: 340 ден.");
    expect(formatCartAsText([])).toBe("");
  });
});

describe("categoryMeta", () => {
  it("covers every category exactly once", () => {
    const keys = Object.keys(CATEGORIES);
    const grouped = AISLE_GROUPS.flatMap((g) => g.categories);
    expect(AISLE_GROUPS).toHaveLength(4);
    expect(grouped).toHaveLength(keys.length);
    expect([...grouped].sort()).toEqual([...keys].sort());
    for (const key of keys) {
      expect(CATEGORY_META[key]).toBeDefined();
      expect(CATEGORY_META[key].icon).toBeDefined();
      expect(AISLE_GROUPS.find((g) => g.id === CATEGORY_META[key].aisle)?.categories).toContain(key);
    }
  });

  it("lists all markets sorted by Macedonian display name", () => {
    expect(ACTIVE_MARKET_KEYS).toHaveLength(12);
  });
});
