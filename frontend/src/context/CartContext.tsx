/* eslint-disable react-refresh/only-export-components */
import React, { createContext, useContext, useEffect, useState, useMemo } from 'react';
import { Product } from '@/lib/api';
import { MARKET_INFO } from '@/lib/categories';

export interface CartItem {
  product: Product;
  quantity: number;
  /** Product group id (for linking to the detail page). Legacy items lack it. */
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

export const CART_STORAGE_KEY = 'cenaplus_cart';

export const readStoredCart = (): CartItem[] => {
  if (typeof window === 'undefined') return [];
  try {
    const savedCart = localStorage.getItem(CART_STORAGE_KEY);
    if (!savedCart) return [];
    const parsed: unknown = JSON.parse(savedCart);
    if (!Array.isArray(parsed)) return [];
    return parsed.filter(
      (entry): entry is CartItem =>
        Boolean(
          entry &&
            typeof entry === 'object' &&
            typeof (entry as CartItem).quantity === 'number' &&
            (entry as CartItem).quantity > 0 &&
            (entry as CartItem).product &&
            typeof (entry as CartItem).product.product_id === 'string' &&
            typeof (entry as CartItem).product.price === 'number'
        )
    );
  } catch {
    return [];
  }
};

export const computeSaleSavings = (items: CartItem[]): number =>
  items.reduce((sum, item) => {
    const reg = item.product.regular_price;
    if (typeof reg === 'number' && reg > item.product.price) {
      return sum + (reg - item.product.price) * item.quantity;
    }
    return sum;
  }, 0);

export const groupItemsByMarket = (items: CartItem[]): MarketCartGroup[] => {
  const map = new Map<string, MarketCartGroup>();
  for (const item of items) {
    const key = item.product.market;
    let group = map.get(key);
    if (!group) {
      group = { market: key, items: [], subtotal: 0, count: 0 };
      map.set(key, group);
    }
    group.items.push(item);
    group.subtotal += item.product.price * item.quantity;
    group.count += item.quantity;
  }
  return Array.from(map.values()).sort((a, b) =>
    (MARKET_INFO[a.market]?.name ?? a.market).localeCompare(MARKET_INFO[b.market]?.name ?? b.market, 'mk')
  );
};

const fmt = (n: number) => `${Math.round(n)} ден.`;

/** Shareable Macedonian shopping list, grouped by market. */
export const formatCartAsText = (items: CartItem[]): string => {
  if (items.length === 0) return '';
  const lines: string[] = ['Моја листа за пазарење (CenaPlus)', ''];
  for (const group of groupItemsByMarket(items)) {
    lines.push(`${MARKET_INFO[group.market]?.name ?? group.market} — ${fmt(group.subtotal)}`);
    for (const { product, quantity } of group.items) {
      lines.push(`• ${product.name} × ${quantity} — ${fmt(product.price * quantity)}`);
    }
    lines.push('');
  }
  const total = items.reduce((t, i) => t + i.product.price * i.quantity, 0);
  lines.push(`Вкупно: ${fmt(total)}`);
  return lines.join('\n');
};

export const CartProvider: React.FC<{ children: React.ReactNode }> = ({ children }) => {
  const [items, setItems] = useState<CartItem[]>(readStoredCart);

  useEffect(() => {
    try {
      localStorage.setItem(CART_STORAGE_KEY, JSON.stringify(items));
    } catch {
      /* storage unavailable */
    }
  }, [items]);

  const addItem = (product: Product, groupId?: string) => {
    setItems((prevItems) => {
      const existingItem = prevItems.find((item) => item.product.product_id === product.product_id);
      if (existingItem) {
        return prevItems.map((item) =>
          item.product.product_id === product.product_id
            ? { ...item, quantity: item.quantity + 1, groupId: item.groupId ?? groupId }
            : item
        );
      }
      return [...prevItems, groupId ? { product, quantity: 1, groupId } : { product, quantity: 1 }];
    });
  };

  const removeItem = (productId: string) => {
    setItems((prevItems) => prevItems.filter((item) => item.product.product_id !== productId));
  };

  const updateQuantity = (productId: string, quantity: number) => {
    if (quantity <= 0) {
      removeItem(productId);
      return;
    }
    setItems((prevItems) =>
      prevItems.map((item) => (item.product.product_id === productId ? { ...item, quantity } : item))
    );
  };

  const clearCart = () => {
    setItems([]);
  };

  const totalPrice = useMemo(
    () => items.reduce((total, item) => total + item.product.price * item.quantity, 0),
    [items]
  );
  const totalItems = useMemo(() => items.reduce((total, item) => total + item.quantity, 0), [items]);
  const totalSaleSavings = useMemo(() => computeSaleSavings(items), [items]);
  const itemsByMarket = useMemo(() => groupItemsByMarket(items), [items]);

  const value = {
    items,
    addItem,
    updateQuantity,
    removeItem,
    clearCart,
    totalPrice,
    totalItems,
    totalSaleSavings,
    itemsByMarket,
  };

  return <CartContext.Provider value={value}>{children}</CartContext.Provider>;
};

export const useCart = () => {
  const context = useContext(CartContext);
  if (context === undefined) {
    throw new Error('useCart must be used within a CartProvider');
  }
  return context;
};
