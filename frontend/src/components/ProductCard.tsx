import { useState } from "react";
import { Link } from "react-router-dom";
import {
  ArrowRight,
  ChevronDown,
  ChevronRight,
  ExternalLink,
  ImageOff,
  Minus,
  Percent,
  Plus,
  ShoppingCart,
} from "lucide-react";
import { MARKET_INFO } from "@/lib/categories";
import type { GroupedProduct } from "@/lib/api";
import { getDiscountPercent, getGroupSaleSummary } from "@/lib/sale";
import { categoryPath } from "@/lib/seo";
import { useCart } from "@/context/CartContext";

interface ProductCardProps {
  group: GroupedProduct;
  /** Show the main category (used by the manufacturer listing, which spans categories). */
  showCategory?: boolean;
}

const DEFAULT_VISIBLE_OFFERS = 4;

const ProductCard = ({ group, showCategory = false }: ProductCardProps) => {
  const { items, addItem, updateQuantity } = useCart();
  const [expanded, setExpanded] = useState(false);

  // `grouped_products` already returns offers ordered by price ASC.
  const offers = group.products;
  const prices = offers.map((o) => o.price);
  const minPrice = prices.length > 0 ? Math.min(...prices) : undefined;
  const maxPrice = prices.length > 0 ? Math.max(...prices) : undefined;
  const rawSpread =
    minPrice !== undefined && maxPrice !== undefined ? maxPrice - minPrice : 0;
  const savingsDiff = offers.length > 1 && rawSpread >= 5 ? Math.round(rawSpread) : 0;

  const bestPrice = minPrice;
  const firstImage = offers.find((p) => p.image)?.image;
  const saleSummary = getGroupSaleSummary(offers);
  const detailHref = `/product?g_id=${group.group_id}`;

  const visibleOffers = expanded ? offers : offers.slice(0, DEFAULT_VISIBLE_OFFERS);
  const hiddenCount = Math.max(0, offers.length - DEFAULT_VISIBLE_OFFERS);

  return (
    <article className="product-card flex flex-col overflow-hidden">
      {/* White image stage -> product page */}
      <Link
        to={detailHref}
        aria-label={`Детали за ${group.group_name}`}
        className="group/img block focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-inset focus-visible:ring-ring"
      >
        <div className="image-stage relative h-44 border-b border-border/70 p-4">
          {saleSummary && (
            <span
              className="absolute left-2.5 top-2.5 z-10 inline-flex items-center gap-1 rounded-full bg-sale px-2.5 py-0.5 text-xs font-bold tabular-nums text-sale-foreground shadow-sm"
              aria-label={`На акција ${saleSummary.label}`}
            >
              <Percent className="h-3 w-3 shrink-0" aria-hidden="true" />
              <span>{saleSummary.label}</span>
            </span>
          )}

          {savingsDiff > 0 && (
            <span
              className="absolute right-2.5 top-2.5 z-10 inline-flex items-center rounded-full border border-best-border bg-best-soft px-2.5 py-0.5 text-xs font-semibold tabular-nums text-best-soft-foreground shadow-sm"
              aria-label={`Заштеда до ${savingsDiff} денари`}
            >
              Заштеди {savingsDiff} ден.
            </span>
          )}

          {firstImage ? (
            <img
              src={firstImage}
              alt={group.group_name}
              className="max-h-full max-w-full object-contain transition-transform duration-200 group-hover/img:scale-[1.03] motion-reduce:transform-none"
              loading="lazy"
            />
          ) : (
            <ImageOff className="h-10 w-10 text-slate-300" aria-hidden="true" />
          )}
        </div>
      </Link>

      {/* Title + category + summary pills */}
      <div className="px-4 pb-3 pt-3.5">
        {showCategory && (group.main_category || group.sub_category) && (
          <div className="mb-2 block">
            {group.main_category && group.sub_category ? (
              <Link
                to={categoryPath(group.main_category, group.sub_category)}
                title={`${group.main_category} / ${group.sub_category}`}
                className="group/cat inline-flex max-w-full items-center gap-1 rounded-md border border-border/70 bg-muted/60 px-2 py-0.5 text-[11px] font-medium text-muted-foreground transition-colors duration-150 hover:border-primary/40 hover:bg-accent hover:text-accent-foreground focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring"
              >
                <span className="truncate">{group.main_category}</span>
                <ChevronRight
                  className="h-3 w-3 shrink-0 text-muted-foreground/60 transition-colors duration-150 group-hover/cat:text-accent-foreground"
                  aria-hidden="true"
                />
                <span className="truncate text-foreground/85 transition-colors duration-150 group-hover/cat:text-accent-foreground">
                  {group.sub_category}
                </span>
              </Link>
            ) : (
              <span
                title={group.main_category || group.sub_category}
                className="inline-flex max-w-full items-center rounded-md border border-border/70 bg-muted/60 px-2 py-0.5 text-[11px] font-medium text-muted-foreground"
              >
                <span className="truncate">{group.main_category || group.sub_category}</span>
              </span>
            )}
          </div>
        )}

        <Link
          to={detailHref}
          className="group/link block rounded-sm focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring"
        >
          <h3 className="font-heading text-[15px] font-bold leading-snug text-card-foreground line-clamp-2 transition-colors group-hover/link:text-primary group-hover/link:underline">
            {group.group_name}
          </h3>
        </Link>

        {bestPrice !== undefined && (
          <div className="mt-2 flex flex-wrap items-center gap-1.5">
            <span className="inline-flex items-center rounded-md border border-best-border/70 bg-best-soft px-2 py-0.5 text-xs font-bold tabular-nums text-best-soft-foreground">
              од {bestPrice} ден.
            </span>
            {offers.length > 1 && (
              <span className="inline-flex items-center rounded-md bg-muted px-2 py-0.5 text-xs font-medium tabular-nums text-muted-foreground">
                {offers.length} маркети
              </span>
            )}
          </div>
        )}
      </div>

      {/* Expandable Market Price Ladder */}
      <div className="mt-auto border-t border-border/80">
        {visibleOffers.map((product) => {
          const market = MARKET_INFO[product.market] || {
            name: product.market,
            color: "hsl(var(--muted-foreground))",
          };
          const isBest = bestPrice !== undefined && product.price === bestPrice && offers.length > 1;
          const discountPct = getDiscountPercent(product.price, product.regular_price);
          const cartItem = items.find((item) => item.product.product_id === product.product_id);
          const quantity = cartItem?.quantity || 0;
          const hasLink = Boolean(product.link);

          const marketIdentity = (
            <>
              <span
                aria-hidden="true"
                className="h-2.5 w-2.5 shrink-0 rounded-full ring-1 ring-black/10 dark:ring-white/15"
                style={{ backgroundColor: market.color }}
              />
              <span className="truncate text-sm font-medium text-card-foreground transition-colors group-hover/market:text-primary group-hover/market:underline">
                {market.name}
              </span>
              {hasLink && (
                <ExternalLink
                  className="h-3 w-3 shrink-0 text-muted-foreground/60 transition-colors group-hover/market:text-primary"
                  aria-hidden="true"
                />
              )}
            </>
          );

          return (
            <div
              key={product.product_id}
              className={`price-row gap-1.5 transition-colors ${
                isBest
                  ? "bg-best-soft/60 hover:bg-best-soft/80"
                  : "hover:bg-muted/40"
              }`}
            >
              {hasLink ? (
                <a
                  href={product.link as string}
                  target="_blank"
                  rel="noopener noreferrer"
                  title={product.name}
                  className="group/market flex min-w-0 flex-1 items-center gap-1.5 rounded-sm py-0.5 focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring"
                >
                  {marketIdentity}
                </a>
              ) : (
                <div
                  title={product.name}
                  className="flex min-w-0 flex-1 items-center gap-1.5 py-0.5"
                >
                  {marketIdentity}
                </div>
              )}

              <div className="flex shrink-0 items-center gap-1.5">
                <div className="flex flex-col items-end text-right">
                  {discountPct !== null && (
                    <span className="flex items-center gap-1 text-[11px] leading-none tabular-nums">
                      <span className="rounded bg-sale-soft px-1 py-0.5 font-bold text-sale-soft-foreground">
                        -{discountPct}%
                      </span>
                      <del
                        className="text-muted-foreground/80"
                        aria-label={`Редовна цена ${product.regular_price} ден.`}
                      >
                        {product.regular_price} ден.
                      </del>
                    </span>
                  )}
                  <span
                    className={`text-sm leading-tight tabular-nums ${
                      isBest
                        ? "font-bold text-best-soft-foreground"
                        : discountPct !== null
                          ? "font-bold text-sale-soft-foreground"
                          : "font-semibold text-card-foreground"
                    }`}
                  >
                    {product.price} ден.
                  </span>
                  {product.singular_price && (
                    <span
                      title={product.singular_price}
                      className="max-w-[96px] truncate text-[10px] leading-tight tabular-nums text-muted-foreground"
                    >
                      {product.singular_price}
                    </span>
                  )}
                </div>

                {quantity > 0 ? (
                  <div className="flex h-8 w-[68px] shrink-0 items-center overflow-hidden rounded-lg border border-primary/35 bg-background shadow-sm">
                    <button
                      type="button"
                      onClick={() => updateQuantity(product.product_id, quantity - 1)}
                      className="flex h-full flex-1 cursor-pointer items-center justify-center text-muted-foreground transition-colors hover:bg-muted hover:text-foreground focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-inset focus-visible:ring-ring"
                      aria-label={`Намали количина за ${market.name}`}
                    >
                      <Minus className="h-3 w-3" aria-hidden="true" />
                    </button>
                    <span className="min-w-[1.15rem] text-center text-xs font-bold tabular-nums text-foreground">
                      {quantity}
                    </span>
                    <button
                      type="button"
                      onClick={() => updateQuantity(product.product_id, quantity + 1)}
                      className="flex h-full flex-1 cursor-pointer items-center justify-center text-muted-foreground transition-colors hover:bg-muted hover:text-foreground focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-inset focus-visible:ring-ring"
                      aria-label={`Зголеми количина за ${market.name}`}
                    >
                      <Plus className="h-3 w-3" aria-hidden="true" />
                    </button>
                  </div>
                ) : (
                  <button
                    type="button"
                    onClick={() => addItem(product, group.group_id)}
                    className="inline-flex h-8 shrink-0 cursor-pointer items-center justify-center gap-0.5 rounded-lg border border-primary/25 bg-accent/80 px-1.5 text-accent-foreground transition-colors hover:border-primary hover:bg-primary hover:text-primary-foreground focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring"
                    aria-label={`Додај ${market.name} во кошничка`}
                    title={`Додај од ${market.name} во кошничка`}
                  >
                    <Plus className="h-3 w-3 shrink-0" aria-hidden="true" />
                    <ShoppingCart className="h-3.5 w-3.5 shrink-0" aria-hidden="true" />
                  </button>
                )}
              </div>
            </div>
          );
        })}

        {hiddenCount > 0 && (
          <button
            type="button"
            onClick={() => setExpanded((prev) => !prev)}
            aria-expanded={expanded}
            className="flex w-full cursor-pointer items-center justify-center gap-1.5 border-t border-border/70 bg-muted/30 px-3 py-2 text-xs font-semibold text-muted-foreground transition-colors hover:bg-accent/60 hover:text-accent-foreground focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-inset focus-visible:ring-ring"
          >
            <span>
              {expanded
                ? "Прикажи помалку"
                : hiddenCount === 1
                  ? "Прикажи уште 1 маркет"
                  : `Прикажи уште ${hiddenCount} маркети`}
            </span>
            <ChevronDown
              className={`h-3.5 w-3.5 transition-transform duration-150 motion-reduce:transition-none ${
                expanded ? "rotate-180" : ""
              }`}
              aria-hidden="true"
            />
          </button>
        )}

        {/* Detail affordance */}
        <Link
          to={detailHref}
          className="flex items-center justify-center gap-1.5 border-t border-border px-3 py-2.5 text-xs font-semibold text-primary transition-colors hover:bg-accent/50 focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-inset focus-visible:ring-ring"
        >
          <span>Види детали</span>
          <ArrowRight className="h-3.5 w-3.5" aria-hidden="true" />
        </Link>
      </div>
    </article>
  );
};

export default ProductCard;
