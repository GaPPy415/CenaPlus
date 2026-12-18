import { useEffect, useMemo, useRef, useState } from "react";
import { useQuery } from "@tanstack/react-query";
import { Link, useSearchParams } from "react-router-dom";
import {
  AlertTriangle,
  ArrowLeft,
  Check,
  CheckCircle2,
  ChevronRight,
  ExternalLink,
  ImageOff,
  LineChart,
  Link2,
  Minus,
  Percent,
  Plus,
  RefreshCw,
  ShoppingCart,
  TrendingDown,
} from "lucide-react";
import { BrandAvatar } from "@/components/BrandLogo";
import { Breadcrumb } from "@/components/CatalogControls";
import PriceHistorySection from "@/components/PriceHistorySection";
import { useCart } from "@/context/CartContext";
import { fetchProductDetail, type ProductOffer } from "@/lib/api";
import { MARKET_INFO } from "@/lib/categories";
import { getDiscountPercent, getGroupSaleSummary } from "@/lib/sale";
import {
  buildBreadcrumbSchema,
  buildProductSchema,
  categoryPath,
  useSeo,
  type SeoConfig,
} from "@/lib/seo";
import { cn, formatDateTime, safeExternalHref } from "@/lib/utils";

const UNIT_LABELS: Record<string, string> = {
  g: "г",
  kg: "кг",
  ml: "мл",
  l: "л",
  pcs: "пар",
};
const formatQty = (v: number | null, u: string | null) =>
  v === null || !u
    ? null
    : `${Number.isInteger(v) ? v : Number(v.toFixed(3))} ${UNIT_LABELS[u] ?? u}`;
const formatDate = (v: string | null) => {
  if (!v) return null;
  const d = new Date(v);
  return Number.isNaN(d.getTime()) ? null : d.toLocaleDateString("mk-MK");
};
const marketOf = (k: string) =>
  MARKET_INFO[k] ?? { name: k, color: "hsl(var(--muted-foreground))" };

const CartOfferButton = ({
  offer,
  quantity,
  onAdd,
  onDecrease,
  primary = false,
}: {
  offer: ProductOffer;
  quantity: number;
  onAdd: () => void;
  onDecrease: () => void;
  primary?: boolean;
}) => {
  if (quantity > 0) {
    const stepCls = cn(
      "inline-flex cursor-pointer items-center justify-center transition-colors hover:bg-accent focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-inset focus-visible:ring-ring",
      primary ? "h-[40px] w-10" : "h-[34px] w-8",
    );
    return (
      <div
        className={cn(
          "inline-flex items-center overflow-hidden rounded-lg border border-primary/40 bg-card shadow-sm",
          primary ? "min-h-[42px]" : "min-h-[36px]",
        )}
        aria-label={`Количина во кошничка за ${offer.name}`}
      >
        <button
          type="button"
          onClick={onDecrease}
          aria-label={`Намали количина на ${offer.name}`}
          className={cn(stepCls, "text-foreground")}
        >
          <Minus className="h-3.5 w-3.5" aria-hidden="true" />
        </button>
        <span
          className={cn(
            "min-w-[2rem] text-center font-semibold tabular-nums text-foreground",
            primary ? "px-2 text-sm" : "px-1 text-xs",
          )}
        >
          {quantity}
        </span>
        <button
          type="button"
          onClick={onAdd}
          aria-label={`Зголеми количина на ${offer.name}`}
          className={cn(stepCls, "text-primary")}
        >
          <Plus className="h-3.5 w-3.5" aria-hidden="true" />
        </button>
      </div>
    );
  }
  return (
    <button
      type="button"
      onClick={onAdd}
      aria-label={primary ? undefined : `Додај ${offer.name} во кошничка`}
      className={cn(
        "inline-flex cursor-pointer items-center justify-center rounded-lg font-semibold transition-colors focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring",
        primary
          ? "min-h-[42px] gap-2 bg-primary px-4 text-sm text-primary-foreground hover:bg-primary/90"
          : "min-h-[36px] gap-1.5 border border-primary/30 bg-accent/60 px-3 text-xs text-accent-foreground hover:bg-primary hover:text-primary-foreground",
      )}
    >
      <ShoppingCart
        className={primary ? "h-4 w-4" : "h-3.5 w-3.5"}
        aria-hidden="true"
      />
      <span>{primary ? "Додај во кошничка" : "Додај"}</span>
    </button>
  );
};

const OfferRow = ({
  offer,
  cheapestPrice,
  inStockCount,
  cartQuantity,
  onAddToCart,
  onDecreaseFromCart,
}: {
  offer: ProductOffer;
  cheapestPrice: number | null;
  inStockCount: number;
  cartQuantity: number;
  onAddToCart: (o: ProductOffer) => void;
  onDecreaseFromCart: (o: ProductOffer) => void;
}) => {
  const market = marketOf(offer.market);
  const updated = formatDate(offer.last_updated);
  const marketUpdated = formatDateTime(offer.market_last_updated);
  const discountPct = offer.in_stock
    ? getDiscountPercent(offer.price, offer.regular_price)
    : null;
  const safeLink = safeExternalHref(offer.link);
  const isCheapest =
    offer.in_stock &&
    inStockCount > 1 &&
    cheapestPrice !== null &&
    offer.price === cheapestPrice;
  const delta =
    offer.in_stock && cheapestPrice !== null && offer.price > cheapestPrice
      ? Math.round(offer.price - cheapestPrice)
      : 0;

  const info = (
    <>
      <span
        aria-hidden="true"
        className="h-2.5 w-2.5 flex-shrink-0 rounded-full ring-1 ring-black/10 dark:ring-white/15"
        style={{ backgroundColor: market.color }}
      />
      <span className="min-w-0 flex-1">
        <span className="flex flex-wrap items-center gap-1.5 text-sm font-semibold text-card-foreground">
          <span>{market.name}</span>
          {safeLink && (
            <ExternalLink
              className="h-3 w-3 shrink-0 text-muted-foreground"
              aria-hidden="true"
            />
          )}
          {isCheapest && (
            <span className="inline-flex items-center rounded-full border border-best-border bg-best-soft px-2 py-0.5 text-[11px] font-semibold leading-none text-best-soft-foreground">
              Најевтино
            </span>
          )}
          {delta > 0 && (
            <span className="inline-flex items-center rounded-full border border-border bg-muted px-2 py-0.5 text-[11px] font-medium leading-none tabular-nums text-muted-foreground">
              +{delta} ден.
            </span>
          )}
          {offer.kratok_rok && (
            <span className="inline-flex items-center gap-1 rounded-full border border-amber-500/40 bg-amber-500/10 px-2 py-0.5 text-[11px] font-medium leading-none text-amber-700 dark:text-amber-400">
              <AlertTriangle className="h-3 w-3" aria-hidden="true" />
              краток рок
            </span>
          )}
        </span>
        <span
          className="mt-0.5 block truncate text-xs text-muted-foreground"
          title={offer.name}
        >
          {offer.name}
        </span>
      </span>
    </>
  );

  return (
    <li
      className={cn(
        "flex flex-col gap-3 px-3 py-3 transition-colors sm:flex-row sm:items-center sm:justify-between sm:px-4 sm:py-3.5",
        isCheapest ? "bg-best-soft/50" : "bg-card",
      )}
    >
      {safeLink ? (
        <a
          href={safeLink}
          target="_blank"
          rel="noopener noreferrer"
          aria-label={`Отвори ${offer.name} во ${market.name}`}
          className="flex min-w-0 flex-1 items-center gap-3 rounded-md py-0.5 transition-colors hover:text-primary focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring"
        >
          {info}
        </a>
      ) : (
        <div className="flex min-w-0 flex-1 items-center gap-3 py-0.5">
          {info}
        </div>
      )}
      <div className="flex flex-shrink-0 items-center justify-between gap-3 sm:justify-end">
        <div className="flex flex-col items-start text-left sm:items-end sm:text-right">
          <div className="flex flex-wrap items-baseline gap-1.5 sm:justify-end">
            {discountPct !== null && (
              <>
                <span className="inline-flex items-center rounded-full border border-sale-border bg-sale-soft px-1.5 py-0.5 text-[11px] font-semibold leading-none tabular-nums text-sale-soft-foreground">
                  -{discountPct}%
                </span>
                <del
                  className="text-xs tabular-nums text-muted-foreground/80"
                  aria-label={`Редовна цена ${offer.regular_price} ден.`}
                >
                  {offer.regular_price} ден.
                </del>
              </>
            )}
            <span
              title={
                updated
                  ? `Последна промена на цена на производот: ${updated}`
                  : undefined
              }
              className={cn(
                "text-base font-bold tabular-nums",
                discountPct !== null
                  ? "text-sale-soft-foreground"
                  : isCheapest
                    ? "text-best-soft-foreground"
                    : "text-card-foreground",
              )}
            >
              {offer.price} ден.
            </span>
          </div>
          <div className="mt-0.5 flex flex-wrap items-center gap-x-2.5 gap-y-0.5 text-[11px] text-muted-foreground sm:justify-end">
            {offer.singular_price && (
              <span className="tabular-nums">{offer.singular_price}</span>
            )}
            <span
              className="inline-flex items-center gap-1"
              title={
                updated
                  ? `Последна промена на цена на производот: ${updated}`
                  : undefined
              }
            >
              {offer.in_stock ? (
                <>
                  <CheckCircle2
                    className="h-3 w-3 text-best"
                    aria-hidden="true"
                  />
                  Има залиха
                </>
              ) : (
                <>
                  <AlertTriangle
                    className="h-3 w-3 text-destructive"
                    aria-hidden="true"
                  />
                  Нема залиха
                </>
              )}
            </span>
            {marketUpdated && (
              <span
                className="inline-flex items-center gap-1 tabular-nums text-muted-foreground/80"
                title={`Последно ажурирање на цените во ${market.name}`}
              >
                <RefreshCw className="h-3 w-3" aria-hidden="true" />
                {marketUpdated}
              </span>
            )}
          </div>
        </div>
        {offer.in_stock && (
          <div className="flex-shrink-0">
            <CartOfferButton
              offer={offer}
              quantity={cartQuantity}
              onAdd={() => onAddToCart(offer)}
              onDecrease={() => onDecreaseFromCart(offer)}
            />
          </div>
        )}
      </div>
    </li>
  );
};

const ProductDetail = () => {
  const [searchParams] = useSearchParams();
  const groupId = searchParams.get("g_id");
  const { items: cartItems, addItem, updateQuantity } = useCart();
  const [copied, setCopied] = useState(false);
  const copyTimerRef = useRef<number | null>(null);

  const { data, isLoading, isError, refetch } = useQuery({
    queryKey: ["product", groupId],
    queryFn: () => fetchProductDetail(groupId as string),
    enabled: Boolean(groupId),
    retry: 1,
  });

  useEffect(
    () => () => {
      if (copyTimerRef.current !== null)
        window.clearTimeout(copyTimerRef.current);
    },
    [],
  );
  const cartQtyMap = useMemo(
    () => new Map(cartItems.map((i) => [i.product.product_id, i.quantity])),
    [cartItems],
  );

  const seoConfig = useMemo<SeoConfig>(() => {
    if (!groupId)
      return {
        title: "Недостасува производ | CenaPlus",
        description:
          "Страницата за споредба на цени бара валиден идентификатор на производ.",
        canonicalPath: "/product",
        robots: "noindex, follow",
      };
    if (isError)
      return {
        title: "Производот не е достапен | CenaPlus",
        description:
          "Овој производ моментално не е достапен во каталогот на CenaPlus.",
        canonicalPath: `/product?g_id=${groupId}`,
        robots: "noindex, follow",
      };
    if (!data)
      return {
        title: "Споредба на цени на производ | CenaPlus",
        description:
          "Спореди цени на производ низ македонските маркети на CenaPlus.",
        canonicalPath: `/product?g_id=${groupId}`,
      };
    const { group, offers, stats } = data;
    const productPath = `/product?g_id=${group.group_id}`;
    const priceSuffix =
      stats.cheapest_price !== null ? ` — од ${stats.cheapest_price} ден.` : "";
    const marketWord = stats.in_stock === 1 ? "продавница" : "продавници";
    const description =
      stats.in_stock > 0 && stats.cheapest_price !== null
        ? `Спореди цени за ${group.group_name} во ${stats.in_stock} ${marketWord} почнувајќи од ${stats.cheapest_price} ден.${stats.savings && stats.savings > 0 ? ` Заштедете до ${stats.savings} ден.` : ""} Провери достапност и акции на CenaPlus.`
        : `${group.group_name} во категорија ${group.sub_category}. Следи цени и достапност во македонските маркети на CenaPlus.`;
    return {
      title: `${group.group_name}${priceSuffix} | CenaPlus`,
      description,
      canonicalPath: productPath,
      ogType: "product",
      ogImage: offers.find((o) => o.image)?.image ?? undefined,
      jsonLd: [
        buildBreadcrumbSchema([
          { name: "Дома", path: "/" },
          {
            name: group.main_category,
            path: categoryPath(group.main_category),
          },
          {
            name: group.sub_category,
            path: categoryPath(group.main_category, group.sub_category),
          },
          { name: group.group_name, path: productPath },
        ]),
        buildProductSchema(data),
      ],
    };
  }, [data, groupId, isError]);

  useSeo(seoConfig);

  const handleCopyLink = async () => {
    try {
      await navigator.clipboard?.writeText(window.location.href);
      setCopied(true);
      if (copyTimerRef.current !== null)
        window.clearTimeout(copyTimerRef.current);
      copyTimerRef.current = window.setTimeout(() => {
        setCopied(false);
        copyTimerRef.current = null;
      }, 2200);
    } catch {
      /* clipboard unavailable */
    }
  };

  if (isLoading) {
    return (
      <main
        className="mx-auto w-full max-w-6xl px-3 py-5 sm:px-6 sm:py-8"
        aria-busy="true"
        aria-live="polite"
      >
        <span className="sr-only">Се вчитува производот…</span>
        <div className="h-4 w-64 animate-pulse rounded bg-muted" />
        <div className="mt-5 rounded-2xl border border-border bg-card p-4 shadow-sm sm:p-6">
          <div className="grid gap-6 md:grid-cols-[260px_1fr]">
            <div className="h-64 animate-pulse rounded-xl bg-muted" />
            <div className="space-y-4">
              <div className="h-8 w-4/5 animate-pulse rounded bg-muted" />
              <div className="flex gap-2">
                <div className="h-6 w-28 animate-pulse rounded-full bg-muted" />
                <div className="h-6 w-20 animate-pulse rounded-full bg-muted" />
              </div>
              <div className="h-32 animate-pulse rounded-xl bg-muted" />
              <div className="h-16 animate-pulse rounded-xl bg-muted" />
            </div>
          </div>
        </div>
        <div className="mt-8 space-y-2.5">
          {[0, 1, 2, 3, 4].map((i) => (
            <div key={i} className="h-16 animate-pulse rounded-xl bg-muted" />
          ))}
        </div>
      </main>
    );
  }

  if (!groupId || isError || !data) {
    return (
      <main className="mx-auto w-full max-w-6xl px-3 py-5 sm:px-6 sm:py-8">
        <div className="rounded-2xl border border-border bg-card p-4 shadow-sm sm:p-6">
          <h1 className="font-heading text-2xl font-bold text-foreground">
            {!groupId ? "Недостасува производ" : "Производот не е достапен"}
          </h1>
          <p className="mt-2 text-sm text-muted-foreground">
            {!groupId ? (
              <>
                Страницата бара параметар <code>g_id</code> за приказ на
                производот.
              </>
            ) : (
              "Можеби групата е пресметана повторно и овој идентификатор повеќе не постои."
            )}
          </p>
          <div className="mt-6 flex flex-wrap gap-3">
            {groupId && (
              <button
                type="button"
                onClick={() => refetch()}
                className="inline-flex min-h-[44px] cursor-pointer items-center gap-2 rounded-lg bg-primary px-4 text-sm font-semibold text-primary-foreground transition-colors hover:bg-primary/90 focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring"
              >
                <RefreshCw className="h-4 w-4" aria-hidden="true" /> Обиди се
                повторно
              </button>
            )}
            <Link
              to="/"
              className={cn(
                "inline-flex min-h-[44px] items-center gap-2 rounded-lg px-4 text-sm transition-colors focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring",
                groupId
                  ? "border border-border bg-background font-medium text-foreground hover:bg-accent"
                  : "bg-primary font-semibold text-primary-foreground hover:bg-primary/90",
              )}
            >
              <ArrowLeft className="h-4 w-4" aria-hidden="true" /> Кон почетна
            </Link>
          </div>
        </div>
      </main>
    );
  }

  const { group, offers, stats } = data;
  const available = offers
    .filter((o) => o.in_stock)
    .sort((a, b) => a.price - b.price);
  const unavailable = offers.filter((o) => !o.in_stock);
  const saleSummary = getGroupSaleSummary(available);
  const image = offers.find((o) => o.image)?.image;
  const quantity = formatQty(group.quantity_value, group.quantity_unit);
  const mainHref = categoryPath(group.main_category);
  const subHref = categoryPath(group.main_category, group.sub_category);
  const bestOffer = available[0] ?? null;
  const bestMarket = bestOffer ? marketOf(bestOffer.market) : null;
  const bestOfferLink = safeExternalHref(bestOffer?.link);
  const bestDiscountPct = bestOffer
    ? getDiscountPercent(bestOffer.price, bestOffer.regular_price)
    : null;

  const hasSpread =
    stats.cheapest_price !== null &&
    stats.priciest_price !== null &&
    stats.priciest_price > stats.cheapest_price;
  const spreadSavings =
    hasSpread && stats.cheapest_price !== null && stats.priciest_price !== null
      ? (stats.savings ??
        Math.round(stats.priciest_price - stats.cheapest_price))
      : 0;
  const spreadPercent =
    hasSpread && stats.priciest_price
      ? Math.round((spreadSavings / stats.priciest_price) * 100)
      : 0;
  const onAdd = (o: ProductOffer) => addItem(o, group.group_id);
  const onDec = (o: ProductOffer) =>
    updateQuantity(o.product_id, (cartQtyMap.get(o.product_id) ?? 0) - 1);

  return (
    <main className="mx-auto w-full max-w-6xl px-3 py-5 sm:px-6 sm:py-8">
      <Breadcrumb
        items={[
          { label: "Дома", to: "/" },
          { label: group.main_category, to: mainHref },
          { label: group.sub_category, to: subHref },
        ]}
      />

      <div className="mb-5 flex flex-wrap items-center justify-between gap-3">
        <Link
          to={subHref}
          className="inline-flex min-h-[40px] items-center gap-2 text-sm font-medium text-muted-foreground transition-colors hover:text-foreground focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring"
        >
          <ArrowLeft className="h-4 w-4" aria-hidden="true" /> Назад кон{" "}
          {group.sub_category}
        </Link>
        <div className="flex flex-wrap items-center gap-2">
          <a
            href="#price-history"
            className="inline-flex min-h-[38px] items-center gap-1.5 rounded-lg border border-border bg-card px-3 text-xs font-semibold text-foreground transition-colors hover:bg-accent focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring"
          >
            <LineChart
              className="h-3.5 w-3.5 text-primary"
              aria-hidden="true"
            />
            <span>Историја на цени</span>
          </a>
          <button
            type="button"
            onClick={handleCopyLink}
            aria-live="polite"
            className={cn(
              "inline-flex min-h-[38px] cursor-pointer items-center gap-1.5 rounded-lg border px-3 text-xs font-semibold transition-colors focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring",
              copied
                ? "border-best-border bg-best-soft text-best-soft-foreground"
                : "border-border bg-card text-foreground hover:bg-accent",
            )}
          >
            {copied ? (
              <>
                <Check className="h-3.5 w-3.5" aria-hidden="true" />
                <span>Копирано!</span>
              </>
            ) : (
              <>
                <Link2
                  className="h-3.5 w-3.5 text-primary"
                  aria-hidden="true"
                />
                <span>Сподели / Копирај линк</span>
              </>
            )}
          </button>
        </div>
      </div>

      <section
        aria-label="Детали за производот"
        className="rounded-2xl border border-border bg-card p-4 shadow-sm sm:p-6"
      >
        <div className="grid gap-5 sm:gap-6 md:grid-cols-[260px_minmax(0,1fr)] lg:grid-cols-[280px_minmax(0,1fr)]">
          <div className="mx-auto flex aspect-square w-44 items-center justify-center overflow-hidden rounded-xl border border-border bg-white p-3 sm:w-52 sm:p-4 md:mx-0 md:w-full md:min-h-[260px]">
            {image ? (
              <img
                src={image}
                alt={group.group_name}
                loading="eager"
                className="max-h-full w-auto max-w-full object-contain md:max-h-60"
              />
            ) : (
              <div className="flex flex-col items-center gap-2 text-muted-foreground/50">
                <ImageOff className="h-12 w-12" aria-hidden="true" />
                <span className="text-xs font-medium">Нема фотографија</span>
              </div>
            )}
          </div>

          <div className="flex min-w-0 flex-col">
            <h1 className="font-heading text-2xl font-extrabold leading-tight text-foreground sm:text-3xl">
              {group.group_name}
            </h1>
            <div className="mt-3 flex flex-wrap items-center gap-2">
              {group.manufacturer && (
                <Link
                  to={`/manufacturer?manufacturer_name=${encodeURIComponent(group.manufacturer)}`}
                  aria-label={`Сите производи од ${group.manufacturer_display_name ?? group.manufacturer}`}
                  className="inline-flex min-h-[30px] items-center gap-1.5 rounded-full border border-border bg-muted/60 px-3 py-1 text-xs font-semibold text-foreground transition-colors hover:border-primary/40 hover:bg-accent focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring"
                >
                  <BrandAvatar
                    logo={group.manufacturer_logo}
                    name={group.manufacturer_display_name ?? group.manufacturer}
                    size="xs"
                    fallback="store"
                    decorative
                  />
                  <span>
                    {group.manufacturer_display_name ?? group.manufacturer}
                  </span>
                  <ChevronRight
                    className="h-3.5 w-3.5 text-muted-foreground"
                    aria-hidden="true"
                  />
                </Link>
              )}
              {quantity && (
                <span className="inline-flex min-h-[30px] items-center rounded-full border border-border bg-muted/60 px-3 py-1 text-xs font-semibold tabular-nums text-foreground">
                  {quantity}
                </span>
              )}
              {saleSummary && (
                <span className="inline-flex min-h-[30px] items-center gap-1 rounded-full border border-sale-border bg-sale-soft px-3 py-1 text-xs font-semibold tabular-nums text-sale-soft-foreground">
                  <Percent className="h-3 w-3" aria-hidden="true" />
                  <span>На акција ({saleSummary.label})</span>
                </span>
              )}
              {group.kratok_rok && (
                <span className="inline-flex min-h-[30px] items-center gap-1 rounded-full border border-amber-500/40 bg-amber-500/10 px-3 py-1 text-xs font-semibold text-amber-700 dark:text-amber-400">
                  <AlertTriangle className="h-3.5 w-3.5" aria-hidden="true" />
                  <span>Краток рок</span>
                </span>
              )}
            </div>

            {bestOffer && bestMarket ? (
              <div className="mt-5 rounded-xl border border-best-border bg-best-soft/60 p-4">
                <div className="flex flex-wrap items-center justify-between gap-2">
                  <div className="flex items-center gap-2 text-xs font-semibold text-best-soft-foreground">
                    <span
                      aria-hidden="true"
                      className="h-2.5 w-2.5 shrink-0 rounded-full ring-1 ring-black/10 dark:ring-white/20"
                      style={{ backgroundColor: bestMarket.color }}
                    />
                    <span>Најдобра цена во {bestMarket.name}</span>
                  </div>
                  <span className="text-xs font-medium tabular-nums text-muted-foreground">
                    Достапно во {stats.in_stock}{" "}
                    {stats.in_stock === 1 ? "продавница" : "продавници"}
                  </span>
                </div>
                <div className="mt-2.5 flex flex-wrap items-baseline gap-2.5">
                  <span className="text-3xl font-extrabold leading-none tabular-nums text-foreground">
                    {bestOffer.price} ден.
                  </span>
                  {bestDiscountPct !== null && (
                    <>
                      <span className="inline-flex items-center rounded-full bg-sale px-2 py-0.5 text-xs font-bold tabular-nums text-sale-foreground">
                        -{bestDiscountPct}%
                      </span>
                      <del
                        className="text-sm tabular-nums text-muted-foreground"
                        aria-label={`Редовна цена ${bestOffer.regular_price} ден.`}
                      >
                        {bestOffer.regular_price} ден.
                      </del>
                    </>
                  )}
                  {bestOffer.singular_price && (
                    <span className="text-xs font-medium tabular-nums text-muted-foreground">
                      ({bestOffer.singular_price})
                    </span>
                  )}
                </div>
                <div className="mt-4 flex flex-wrap items-center gap-2.5">
                  <CartOfferButton
                    offer={bestOffer}
                    quantity={cartQtyMap.get(bestOffer.product_id) ?? 0}
                    onAdd={() => onAdd(bestOffer)}
                    onDecrease={() => onDec(bestOffer)}
                    primary
                  />
                  {bestOfferLink && (
                    <a
                      href={bestOfferLink}
                      target="_blank"
                      rel="noopener noreferrer"
                      className="inline-flex min-h-[42px] items-center gap-1.5 rounded-lg border border-border bg-card px-3.5 text-sm font-medium text-foreground transition-colors hover:bg-accent focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring"
                    >
                      <span>Отвори во {bestMarket.name}</span>
                      <ExternalLink
                        className="h-3.5 w-3.5 text-muted-foreground"
                        aria-hidden="true"
                      />
                    </a>
                  )}
                </div>
              </div>
            ) : (
              <div className="mt-5 rounded-xl border border-border bg-muted/40 p-4">
                <p className="text-sm font-medium text-foreground">
                  Моментално нема залиха во ниту една продавница
                </p>
                <p className="mt-1 text-xs text-muted-foreground">
                  Производот е евидентиран во {stats.markets}{" "}
                  {stats.markets === 1 ? "продавница" : "продавници"}, но
                  моментално не е на залиха.
                </p>
              </div>
            )}

            {hasSpread &&
              stats.cheapest_price !== null &&
              stats.priciest_price !== null && (
                <div className="mt-4 rounded-xl border border-border bg-background/70 p-3.5">
                  <div className="flex flex-wrap items-center justify-between gap-2">
                    <span className="inline-flex items-center gap-1.5 text-xs font-semibold text-foreground">
                      <TrendingDown
                        className="h-3.5 w-3.5 text-best"
                        aria-hidden="true"
                      />
                      <span>Распон на цени</span>
                    </span>
                    <span className="inline-flex items-center rounded-full border border-best-border bg-best-soft px-2.5 py-0.5 text-xs font-semibold tabular-nums text-best-soft-foreground">
                      Заштедете до {spreadSavings} ден. ({spreadPercent}%)
                    </span>
                  </div>
                  <div
                    aria-hidden="true"
                    className="mt-2.5 h-2 w-full overflow-hidden rounded-full bg-muted"
                  >
                    <div className="h-full w-full rounded-full bg-gradient-to-r from-best via-primary to-muted-foreground/40" />
                  </div>
                  <div className="mt-2 flex items-center justify-between gap-2 text-xs tabular-nums">
                    <span className="font-semibold text-best-soft-foreground">
                      Најевтина ({stats.cheapest_price} ден.)
                    </span>
                    <span className="font-medium text-muted-foreground">
                      Најскапа ({stats.priciest_price} ден.)
                    </span>
                  </div>
                </div>
              )}
          </div>
        </div>
      </section>

      <section aria-labelledby="available-heading" className="mt-8">
        <div className="flex flex-wrap items-baseline justify-between gap-2">
          <h2
            id="available-heading"
            className="font-heading text-lg font-bold text-foreground"
          >
            Достапно во {stats.in_stock}{" "}
            {stats.in_stock === 1 ? "продавница" : "продавници"}
          </h2>
          {available.length > 1 && (
            <span className="text-xs text-muted-foreground">
              Подредено од најевтина кон најскапа понуда
            </span>
          )}
        </div>
        {available.length > 0 ? (
          <ul className="mt-3 divide-y divide-border overflow-hidden rounded-xl border border-border bg-card shadow-sm">
            {available.map((o) => (
              <OfferRow
                key={o.product_id}
                offer={o}
                cheapestPrice={stats.cheapest_price}
                inStockCount={stats.in_stock}
                cartQuantity={cartQtyMap.get(o.product_id) ?? 0}
                onAddToCart={onAdd}
                onDecreaseFromCart={onDec}
              />
            ))}
          </ul>
        ) : (
          <p className="mt-3 rounded-xl border border-border bg-muted/30 p-4 text-sm text-muted-foreground">
            Моментално нема залиха во ниту една продавница.
          </p>
        )}
      </section>

      <PriceHistorySection groupId={group.group_id} />

      {unavailable.length > 0 && (
        <section aria-labelledby="unavailable-heading" className="mt-8">
          <h2
            id="unavailable-heading"
            className="font-heading text-lg font-semibold text-muted-foreground"
          >
            Нема залиха во {unavailable.length}{" "}
            {unavailable.length === 1 ? "продавница" : "продавници"}
          </h2>
          <ul className="mt-3 divide-y divide-border overflow-hidden rounded-xl border border-border bg-card opacity-75">
            {unavailable.map((o) => (
              <OfferRow
                key={o.product_id}
                offer={o}
                cheapestPrice={null}
                inStockCount={0}
                cartQuantity={0}
                onAddToCart={onAdd}
                onDecreaseFromCart={onDec}
              />
            ))}
          </ul>
        </section>
      )}

      <p className="mt-8 text-xs text-muted-foreground">
        Цените се преземаат од јавно објавените ценовници на продавниците и може
        да се променат. Последното ажурирање е прикажано кај секоја продавница.
      </p>
    </main>
  );
};

export default ProductDetail;
