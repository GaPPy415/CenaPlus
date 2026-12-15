/* eslint-disable react-refresh/only-export-components */
import React, {
  createContext,
  useContext,
  useEffect,
  useMemo,
  useState,
} from "react";
import type { Product } from "@/lib/api";
import { MARKET_INFO } from "@/lib/categories";

export interface CartItem {
  product: Product;
  quantity: number;
  groupId?: string;
}

export interface MarketCartGroup {
  market: string;
  items: CartItem[];
  subtotal: number;
  count: number;
}

interface CartContextType {
  items: CartItem[];
  addItem: (product: Product, groupId?: string) => void;
  updateQuantity: (productId: string, quantity: number) => void;
  removeItem: (productId: string) => void;
  clearCart: () => void;
  totalPrice: number;
  totalItems: number;
  totalSaleSavings: number;
  itemsByMarket: MarketCartGroup[];
}

const CartContext = createContext<CartContextType | undefined>(undefined);
export const CART_STORAGE_KEY = "cenaplus_cart";

export const readStoredCart = (): CartItem[] => {
  if (typeof window === "undefined") return [];
  try {
    const parsed: unknown = JSON.parse(
      localStorage.getItem(CART_STORAGE_KEY) || "[]",
    );
    if (!Array.isArray(parsed)) return [];
    return parsed.filter((e): e is CartItem =>
      Boolean(
        e &&
        typeof e === "object" &&
        typeof (e as CartItem).quantity === "number" &&
        (e as CartItem).quantity > 0 &&
        (e as CartItem).product &&
        typeof (e as CartItem).product.product_id === "string" &&
        typeof (e as CartItem).product.price === "number",
      ),
    );
  } catch {
    return [];
  }
};

export const computeSaleSavings = (items: CartItem[]): number =>
  items.reduce((sum, { product, quantity }) => {
    const reg = product.regular_price;
    return typeof reg === "number" && reg > product.price
      ? sum + (reg - product.price) * quantity
      : sum;
  }, 0);

export const groupItemsByMarket = (items: CartItem[]): MarketCartGroup[] => {
  const map = new Map<string, MarketCartGroup>();
  for (const item of items) {
    const key = item.product.market;
    let group = map.get(key);
    if (!group)
      map.set(key, (group = { market: key, items: [], subtotal: 0, count: 0 }));
    group.items.push(item);
    group.subtotal += item.product.price * item.quantity;
    group.count += item.quantity;
  }
  return Array.from(map.values()).sort((a, b) =>
    (MARKET_INFO[a.market]?.name ?? a.market).localeCompare(
      MARKET_INFO[b.market]?.name ?? b.market,
      "mk",
    ),
  );
};

const fmt = (n: number) => `${Math.round(n)} ден.`;

export const formatCartAsText = (items: CartItem[]): string => {
  if (items.length === 0) return "";
  const lines = ["Моја листа за пазарење (CenaPlus)", ""];
  for (const g of groupItemsByMarket(items)) {
    lines.push(
      `${MARKET_INFO[g.market]?.name ?? g.market} — ${fmt(g.subtotal)}`,
    );
    for (const { product, quantity } of g.items)
      lines.push(
        `• ${product.name} × ${quantity} — ${fmt(product.price * quantity)}`,
      );
    lines.push("");
  }
  lines.push(
    `Вкупно: ${fmt(items.reduce((t, i) => t + i.product.price * i.quantity, 0))}`,
  );
  return lines.join("\n");
};

export const CartProvider: React.FC<{ children: React.ReactNode }> = ({
  children,
}) => {
  const [items, setItems] = useState<CartItem[]>(readStoredCart);

  useEffect(() => {
    try {
      localStorage.setItem(CART_STORAGE_KEY, JSON.stringify(items));
    } catch {
      /* storage unavailable */
    }
  }, [items]);

  const addItem = (product: Product, groupId?: string) =>
    setItems((prev) => {
      const existing = prev.find(
        (i) => i.product.product_id === product.product_id,
      );
      if (existing) {
        return prev.map((i) =>
          i.product.product_id === product.product_id
            ? { ...i, quantity: i.quantity + 1, groupId: i.groupId ?? groupId }
            : i,
        );
      }
      return [
        ...prev,
        groupId ? { product, quantity: 1, groupId } : { product, quantity: 1 },
      ];
    });

  const removeItem = (id: string) =>
    setItems((prev) => prev.filter((i) => i.product.product_id !== id));
  const updateQuantity = (id: string, quantity: number) =>
    quantity <= 0
      ? removeItem(id)
      : setItems((prev) =>
          prev.map((i) =>
            i.product.product_id === id ? { ...i, quantity } : i,
          ),
        );
  const clearCart = () => setItems([]);

  const totalPrice = useMemo(
    () => items.reduce((t, i) => t + i.product.price * i.quantity, 0),
    [items],
  );
  const totalItems = useMemo(
    () => items.reduce((t, i) => t + i.quantity, 0),
    [items],
  );
  const totalSaleSavings = useMemo(() => computeSaleSavings(items), [items]);
  const itemsByMarket = useMemo(() => groupItemsByMarket(items), [items]);

  return (
    <CartContext.Provider
      value={{
        items,
        addItem,
        updateQuantity,
        removeItem,
        clearCart,
        totalPrice,
        totalItems,
        totalSaleSavings,
        itemsByMarket,
      }}
    >
      {children}
    </CartContext.Provider>
  );
};

export const useCart = () => {
  const ctx = useContext(CartContext);
  if (!ctx) throw new Error("useCart must be used within a CartProvider");
  return ctx;
};
