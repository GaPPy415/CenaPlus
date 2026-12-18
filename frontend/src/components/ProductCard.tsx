import { Link } from "react-router-dom";
import {
  ArrowRight,
  ChevronRight,
  ImageOff,
  Minus,
  Percent,
  Plus,
} from "lucide-react";
import { MARKET_INFO } from "@/lib/categories";
import type { GroupedProduct } from "@/lib/api";
import { getDiscountPercent, getGroupSaleSummary } from "@/lib/sale";
import { categoryPath } from "@/lib/seo";
import { useCart } from "@/context/CartContext";

interface ProductCardProps {
  group: GroupedProduct;
  showCategory?: boolean;
  view?: "grid" | "list";
}

const ProductCard = ({
  group,
  showCategory = false,
  view = "grid",
}: ProductCardProps) => {
  const { items, addItem, updateQuantity } = useCart();

  const offers = group.products;
  const cheapestOffer = offers.length
    ? offers.reduce((min, cur) => (cur.price < min.price ? cur : min), offers[0])
    : undefined;
  const bestPrice = cheapestOffer?.price;
  const maxPrice = offers.length
    ? Math.max(...offers.map((o) => o.price))
    : undefined;
  const rawSpread =
    bestPrice !== undefined && maxPrice !== undefined
      ? maxPrice - bestPrice
      : 0;
  const savingsDiff =
    offers.length > 1 && rawSpread >= 5 ? Math.round(rawSpread) : 0;
  const tiedCount =
    bestPrice !== undefined
      ? offers.filter((o) => o.price === bestPrice).length
      : 0;
  const bestMarket = cheapestOffer
    ? MARKET_INFO[cheapestOffer.market] || {
        name: cheapestOffer.market,
        color: "hsl(var(--muted-foreground))",
      }
    : null;
  const saleSummary = getGroupSaleSummary(offers);
  const bestDiscountPct = cheapestOffer
    ? getDiscountPercent(cheapestOffer.price, cheapestOffer.regular_price)
    : null;
  const firstImage = offers.find((p) => p.image)?.image;
  const unitPrice = cheapestOffer?.singular_price;
  const detailHref = `/product?g_id=${group.group_id}`;
  const quantity = cheapestOffer
    ? items.find((i) => i.product.product_id === cheapestOffer.product_id)
        ?.quantity || 0
    : 0;

  const marketLabel = bestMarket
    ? `${bestMarket.name}${tiedCount > 1 ? ` +${tiedCount - 1}` : ""}`
    : "";
  const actionMarketName = bestMarket?.name ?? cheapestOffer?.market ?? "";

  const categoryPill =
    showCategory && (group.main_category || group.sub_category) ? (
      <div className="mb-1.5 min-w-0">
        {group.main_category && group.sub_category ? (
          <Link
            to={categoryPath(group.main_category, group.sub_category)}
            title={`${group.main_category} / ${group.sub_category}`}
            className="group/cat inline-flex max-w-full items-center gap-0.5 rounded-md border border-border/70 bg-muted/60 px-1.5 py-0.5 text-[11px] font-medium text-muted-foreground transition-colors duration-150 hover:border-primary/40 hover:bg-accent hover:text-accent-foreground focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring"
          >
            <span className="truncate">{group.main_category}</span>
            <ChevronRight
              className="h-3 w-3 shrink-0 text-muted-foreground/60 transition-colors group-hover/cat:text-accent-foreground"
              aria-hidden="true"
            />
            <span className="truncate text-foreground/85 transition-colors group-hover/cat:text-accent-foreground">
              {group.sub_category}
            </span>
          </Link>
        ) : (
          <span
            title={group.main_category || group.sub_category}
            className="inline-flex max-w-full items-center rounded-md border border-border/70 bg-muted/60 px-1.5 py-0.5 text-[11px] font-medium text-muted-foreground"
          >
            <span className="truncate">
              {group.main_category || group.sub_category}
            </span>
          </span>
        )}
      </div>
    ) : null;

  const cartAction = cheapestOffer ? (
    quantity > 0 ? (
      <div
        className={`flex min-h-[36px] items-center overflow-hidden rounded-lg border border-primary/35 bg-background shadow-sm ${
          view === "grid" ? "w-full" : "w-[96px] shrink-0"
        }`}
      >
        <button
          type="button"
          onClick={() => updateQuantity(cheapestOffer.product_id, quantity - 1)}
          className="flex min-h-[36px] flex-1 cursor-pointer items-center justify-center text-muted-foreground transition-colors hover:bg-muted hover:text-foreground focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-inset focus-visible:ring-ring"
          aria-label={`Намали количина за ${group.group_name} (${actionMarketName})`}
        >
          <Minus className="h-3.5 w-3.5" aria-hidden="true" />
        </button>
        <span className="min-w-[1.75rem] text-center text-xs font-bold tabular-nums text-foreground">
          {quantity}
        </span>
        <button
          type="button"
          onClick={() => updateQuantity(cheapestOffer.product_id, quantity + 1)}
          className="flex min-h-[36px] flex-1 cursor-pointer items-center justify-center text-muted-foreground transition-colors hover:bg-muted hover:text-foreground focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-inset focus-visible:ring-ring"
          aria-label={`Зголеми количина за ${group.group_name} (${actionMarketName})`}
        >
          <Plus className="h-3.5 w-3.5" aria-hidden="true" />
        </button>
      </div>
    ) : (
      <button
        type="button"
        onClick={() => addItem(cheapestOffer, group.group_id)}
        className={`inline-flex min-h-[36px] cursor-pointer items-center justify-center gap-1 rounded-lg border border-primary/25 bg-accent/80 px-2.5 text-xs font-semibold text-accent-foreground transition-colors hover:border-primary hover:bg-primary hover:text-primary-foreground focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring ${
          view === "grid" ? "w-full" : "shrink-0 whitespace-nowrap"
        }`}
        aria-label={`Додај ${group.group_name} од ${actionMarketName} во кошничка`}
        title={`Додај од ${actionMarketName} во кошничка`}
      >
        <Plus className="h-3.5 w-3.5 shrink-0" aria-hidden="true" />
        <span>Додај</span>
      </button>
    )
  ) : null;

  if (view === "list") {
    return (
      <article className="product-card flex items-stretch gap-3 p-2.5 sm:gap-4 sm:p-3.5">
        <Link
          to={detailHref}
          aria-label={`Детали за ${group.group_name}`}
          className="group/img image-stage relative h-20 w-20 shrink-0 rounded-lg border border-border/70 p-1.5 focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring sm:h-24 sm:w-24"
        >
          {saleSummary && (
            <span
              className="absolute left-1 top-1 z-10 inline-flex items-center rounded-full bg-sale px-1.5 py-0.5 text-[10px] font-bold leading-none tabular-nums text-sale-foreground shadow-sm"
              aria-label={`На акција ${saleSummary.label}`}
            >
              {saleSummary.label}
            </span>
          )}
          {firstImage ? (
            <img
              src={firstImage}
              alt={group.group_name}
              loading="lazy"
              className="max-h-full max-w-full object-contain transition-transform duration-200 group-hover/img:scale-[1.03] motion-reduce:transform-none"
            />
          ) : (
            <ImageOff className="h-7 w-7 text-slate-300" aria-hidden="true" />
          )}
        </Link>

        <div className="flex min-w-0 flex-1 flex-col justify-between gap-2 sm:flex-row sm:items-center sm:gap-4">
          <div className="flex min-w-0 flex-1 flex-col justify-between gap-1">
            <div>
              {categoryPill}
              <Link
                to={detailHref}
                className="group/link block rounded-sm focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring"
              >
                <h3 className="line-clamp-2 font-heading text-sm font-bold leading-snug text-card-foreground transition-colors group-hover/link:text-primary group-hover/link:underline sm:text-[15px]">
                  {group.group_name}
                </h3>
              </Link>
            </div>

            <div className="space-y-0.5">
              {bestMarket && (
                <div className="flex flex-wrap items-center gap-x-2 gap-y-0.5 text-xs text-muted-foreground">
                  <span className="inline-flex min-w-0 items-center gap-1.5">
                    <span
                      aria-hidden="true"
                      className="h-2 w-2 shrink-0 rounded-full ring-1 ring-black/10 dark:ring-white/15"
                      style={{ backgroundColor: bestMarket.color }}
                    />
                    <span className="truncate font-medium text-foreground/85">
                      {marketLabel}
                    </span>
                  </span>
                  {offers.length > 1 && (
                    <span className="tabular-nums text-muted-foreground">
                      во {offers.length} маркети
                    </span>
                  )}
                  {bestPrice !== undefined &&
                    maxPrice !== undefined &&
                    maxPrice > bestPrice && (
                      <span className="tabular-nums text-muted-foreground">
                        {bestPrice} – {maxPrice} ден.
                      </span>
                    )}
                </div>
              )}
              {unitPrice && (
                <p
                  title={unitPrice}
                  className="truncate text-[11px] tabular-nums text-muted-foreground"
                >
                  {unitPrice}
                </p>
              )}
            </div>
          </div>

          <div className="flex items-center justify-between gap-2 sm:shrink-0 sm:flex-col sm:items-end sm:justify-between sm:self-stretch">
            {bestPrice !== undefined && (
              <div className="flex min-w-0 flex-col items-start sm:items-end">
                <div className="flex flex-wrap items-baseline gap-x-1.5 gap-y-0.5 sm:justify-end">
                  <span
                    className={`text-base font-extrabold leading-tight tabular-nums sm:text-lg ${
                      bestDiscountPct !== null
                        ? "text-sale-soft-foreground"
                        : "text-foreground"
                    }`}
                  >
                    {offers.length > 1 ? "од " : ""}
                    {bestPrice} ден.
                  </span>
                  {bestDiscountPct !== null && cheapestOffer?.regular_price && (
                    <del
                      className="text-xs font-medium tabular-nums text-muted-foreground/80"
                      aria-label={`Редовна цена ${cheapestOffer.regular_price} ден.`}
                    >
                      {cheapestOffer.regular_price} ден.
                    </del>
                  )}
                </div>
                {savingsDiff > 0 && (
                  <span
                    className="mt-1 inline-flex items-center rounded-full border border-best-border bg-best-soft px-2 py-0.5 text-[11px] font-semibold leading-tight tabular-nums text-best-soft-foreground"
                    aria-label={`Заштеда до ${savingsDiff} денари`}
                  >
                    Заштеди {savingsDiff} ден.
                  </span>
                )}
              </div>
            )}

            <div className="flex shrink-0 items-center gap-2">
              <Link
                to={detailHref}
                className="hidden items-center gap-1 rounded-lg px-2 py-1.5 text-xs font-semibold text-primary transition-colors hover:bg-accent/60 focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring sm:inline-flex"
              >
                <span>Спореди</span>
                <ArrowRight className="h-3.5 w-3.5" aria-hidden="true" />
              </Link>
              {cartAction}
            </div>
          </div>
        </div>
      </article>
    );
  }

  return (
    <article className="product-card flex h-full flex-col overflow-hidden">
      <Link
        to={detailHref}
        aria-label={`Детали за ${group.group_name}`}
        className="group/img block focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-inset focus-visible:ring-ring"
      >
        <div className="image-stage relative aspect-square w-full border-b border-border/70 p-2.5 sm:p-3">
          {saleSummary && (
            <span
              className="absolute left-2 top-2 z-10 inline-flex items-center gap-0.5 rounded-full bg-sale px-2 py-0.5 text-[11px] font-bold leading-tight tabular-nums text-sale-foreground shadow-sm"
              aria-label={`На акција ${saleSummary.label}`}
            >
              <Percent className="h-2.5 w-2.5 shrink-0" aria-hidden="true" />
              <span>{saleSummary.label}</span>
            </span>
          )}
          {savingsDiff > 0 && (
            <span
              className="absolute right-2 top-2 z-10 inline-flex items-center rounded-full border border-best-border bg-best-soft px-2 py-0.5 text-[11px] font-semibold leading-tight tabular-nums text-best-soft-foreground shadow-sm"
              aria-label={`Заштеда до ${savingsDiff} денари`}
            >
              <span className="sm:hidden">-{savingsDiff} ден.</span>
              <span className="hidden sm:inline">
                Заштеди {savingsDiff} ден.
              </span>
            </span>
          )}
          {firstImage ? (
            <img
              src={firstImage}
              alt={group.group_name}
              loading="lazy"
              className="max-h-full max-w-full object-contain transition-transform duration-200 group-hover/img:scale-[1.03] motion-reduce:transform-none"
            />
          ) : (
            <ImageOff className="h-9 w-9 text-slate-300" aria-hidden="true" />
          )}
        </div>
      </Link>

      <div className="flex flex-1 flex-col p-2.5 sm:p-3">
        {categoryPill}

        <Link
          to={detailHref}
          className="group/link block rounded-sm focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring"
        >
          <h3 className="line-clamp-2 font-heading text-[13px] font-bold leading-snug text-card-foreground transition-colors group-hover/link:text-primary group-hover/link:underline sm:text-sm">
            {group.group_name}
          </h3>
        </Link>

        {bestPrice !== undefined && (
          <div className="mt-2">
            <div className="flex flex-wrap items-baseline gap-x-1.5 gap-y-0.5">
              <span
                className={`text-base font-extrabold leading-tight tabular-nums sm:text-lg ${
                  bestDiscountPct !== null
                    ? "text-sale-soft-foreground"
                    : "text-foreground"
                }`}
              >
                {offers.length > 1 ? "од " : ""}
                {bestPrice} ден.
              </span>
              {bestDiscountPct !== null && cheapestOffer?.regular_price && (
                <del
                  className="text-xs font-medium tabular-nums text-muted-foreground/80"
                  aria-label={`Редовна цена ${cheapestOffer.regular_price} ден.`}
                >
                  {cheapestOffer.regular_price} ден.
                </del>
              )}
            </div>
            {unitPrice && (
              <p
                title={unitPrice}
                className="mt-0.5 truncate text-[11px] tabular-nums text-muted-foreground"
              >
                {unitPrice}
              </p>
            )}
          </div>
        )}

        {bestMarket && (
          <div className="mt-1.5 flex items-center justify-between gap-1.5 text-xs text-muted-foreground">
            <span className="flex min-w-0 items-center gap-1.5">
              <span
                aria-hidden="true"
                className="h-2 w-2 shrink-0 rounded-full ring-1 ring-black/10 dark:ring-white/15"
                style={{ backgroundColor: bestMarket.color }}
              />
              <span className="truncate font-medium text-foreground/85">
                {marketLabel}
              </span>
            </span>
            {offers.length > 1 && (
              <Link
                to={detailHref}
                className="shrink-0 rounded-md bg-muted px-1.5 py-0.5 text-[11px] font-medium tabular-nums text-muted-foreground transition-colors hover:bg-accent hover:text-accent-foreground focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring"
              >
                <span className="sm:hidden">{offers.length} марк.</span>
                <span className="hidden sm:inline">
                  {offers.length} маркети
                </span>
              </Link>
            )}
          </div>
        )}

        {cartAction && <div className="mt-auto pt-2.5">{cartAction}</div>}
      </div>
    </article>
  );
};

export default ProductCard;
