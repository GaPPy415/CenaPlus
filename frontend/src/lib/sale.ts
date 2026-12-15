export interface PricedOffer {
  price: number;
  regular_price?: number | null;
  in_stock?: boolean;
}
export interface GroupSaleSummary {
  maxPercent: number;
  hasMultipleRates: boolean;
  label: string;
}

export const isOnSale = (
  price: number | null | undefined,
  regularPrice: number | null | undefined,
): boolean =>
  typeof price === "number" &&
  typeof regularPrice === "number" &&
  price > 0 &&
  regularPrice > price;

export function getDiscountPercent(
  price: number | null | undefined,
  regularPrice: number | null | undefined,
): number | null {
  if (!isOnSale(price, regularPrice)) return null;
  return Math.max(
    1,
    Math.min(
      99,
      Math.round((1 - (price as number) / (regularPrice as number)) * 100),
    ),
  );
}

export function getGroupSaleSummary(
  offers: PricedOffer[],
): GroupSaleSummary | null {
  const rates = offers
    .filter((o) => o.in_stock !== false)
    .map((o) => getDiscountPercent(o.price, o.regular_price))
    .filter((pct): pct is number => pct !== null);
  if (rates.length === 0) return null;
  const maxPercent = Math.max(...rates);
  const hasMultipleRates = new Set(rates).size > 1;
  return {
    maxPercent,
    hasMultipleRates,
    label: hasMultipleRates ? `до -${maxPercent}%` : `-${maxPercent}%`,
  };
}
