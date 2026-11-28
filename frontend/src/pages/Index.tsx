import { useMemo, useState } from "react";
import { useQuery } from "@tanstack/react-query";
import { Link, useNavigate, useSearchParams } from "react-router-dom";
import {
  ArrowRight,
  ChevronDown,
  ImageOff,
  Percent,
  Scale,
  Search,
  ShoppingBasket,
  Tag,
  X,
} from "lucide-react";
import { fetchProducts, type GroupedProduct, type Product } from "@/lib/api";
import { CATEGORIES, MARKET_INFO } from "@/lib/categories";
import { ACTIVE_MARKET_KEYS, AISLE_GROUPS } from "@/lib/categoryMeta";
import { getDiscountPercent, getGroupSaleSummary, isOnSale } from "@/lib/sale";
import {
  HOME_FAQS,
  buildCategoryItemListSchema,
  buildFaqSchema,
  buildOrganizationSchema,
  buildWebsiteSchema,
  useSeo,
} from "@/lib/seo";
import { cn } from "@/lib/utils";
import SubCategoryView from "@/components/SubCategoryView";
import { CategoryCard } from "@/components/CategoryCard";
import ProductCard from "@/components/ProductCard";

const RECENT_SEARCH_KEY = "cenaplus_recent_searches";
const MAX_RECENT_SEARCHES = 5;

const QUICK_STAPLES = [
  "Млеко",
  "Кафе",
  "Масло",
  "Јајца",
  "Кашкавал",
  "Детергент",
  "Пелени",
] as const;

const DEAL_CATEGORIES = [
  "Основни намирници",
  "Млечни производи",
  "Топли пијалоци",
  "Слатки и грицки",
  "Домашна хемија",
] as const;

const HOW_IT_WORKS_STEPS = [
  {
    number: "1",
    title: "1. Пребарај производ",
    description:
      "Внесете име на производ или бренд, или одберете категорија за да ги видите достапните пакувања.",
    icon: Search,
  },
  {
    number: "2",
    title: "2. Спореди цени и акции",
    description:
      "Проверете ја најевтината цена, тековните попусти и разликата меѓу маркетите на еден преглед.",
    icon: Scale,
  },
  {
    number: "3",
    title: "3. Испланирај листа по маркет",
    description:
      "Додајте производи во кошничката и прегледајте го вкупниот износ групиран по маркет пред купување.",
    icon: ShoppingBasket,
  },
] as const;

const ALL_CATEGORY_KEYS = Object.keys(CATEGORIES);
const TOTAL_SUBCATEGORIES = ALL_CATEGORY_KEYS.reduce(
  (sum, key) => sum + (CATEGORIES[key]?.length ?? 0),
  0
);

const ORDERED_ALL_CATEGORIES = AISLE_GROUPS.flatMap((group) => group.categories).filter(
  (cat) => cat in CATEGORIES
);

const HOME_JSON_LD = [
  buildWebsiteSchema(),
  buildOrganizationSchema(),
  buildCategoryItemListSchema(ALL_CATEGORY_KEYS),
  buildFaqSchema(HOME_FAQS),
];

function recordRecentSearch(query: string) {
  try {
    const raw = JSON.parse(localStorage.getItem(RECENT_SEARCH_KEY) || "[]");
    const existing = Array.isArray(raw)
      ? raw.filter((v): v is string => typeof v === "string")
      : [];
    const next = [
      query,
      ...existing.filter((item) => item.toLowerCase() !== query.toLowerCase()),
    ].slice(0, MAX_RECENT_SEARCHES);
    localStorage.setItem(RECENT_SEARCH_KEY, JSON.stringify(next));
  } catch {
    /* storage unavailable */
  }
}

function pickSpotlightGroup(groups: GroupedProduct[]): GroupedProduct | null {
  const nonEmpty = groups.filter((g) => g.products.length > 0);
  if (!nonEmpty.length) return null;

  const multiMarket = nonEmpty.filter((g) => g.products.length > 1);
  if (multiMarket.length > 0) {
    const withSpreadAndImage = multiMarket.find((g) => {
      const prices = g.products.map((p) => p.price);
      const hasImage = g.products.some((p) => Boolean(p.image));
      return hasImage && Math.max(...prices) > Math.min(...prices);
    });
    if (withSpreadAndImage) return withSpreadAndImage;

    const withSpread = multiMarket.find((g) => {
      const prices = g.products.map((p) => p.price);
      return Math.max(...prices) > Math.min(...prices);
    });
    if (withSpread) return withSpread;

    return multiMarket[0];
  }

  return nonEmpty[0];
}

function getSortedOffers(group: GroupedProduct): Product[] {
  return [...group.products].sort((a, b) => a.price - b.price);
}

const SpotlightSkeleton = () => (
  <div
    className="flex h-full flex-col justify-between rounded-2xl border border-border bg-card p-5 shadow-[var(--shadow-card)] sm:p-6"
    aria-label="Се вчитува издвоена споредба"
  >
    <div className="space-y-4">
      <div className="flex items-center justify-between gap-2">
        <div className="h-5 w-40 animate-pulse rounded-md bg-muted" />
        <div className="h-5 w-14 animate-pulse rounded-full bg-muted" />
      </div>
      <div className="flex items-center gap-3.5">
        <div className="h-20 w-20 shrink-0 animate-pulse rounded-xl bg-muted" />
        <div className="min-w-0 flex-1 space-y-2">
          <div className="h-4 w-full animate-pulse rounded bg-muted" />
          <div className="h-4 w-3/4 animate-pulse rounded bg-muted" />
          <div className="h-3 w-1/2 animate-pulse rounded bg-muted" />
        </div>
      </div>
      <div className="h-20 w-full animate-pulse rounded-xl bg-muted/80" />
      <div className="space-y-2">
        <div className="h-10 w-full animate-pulse rounded-lg bg-muted/60" />
        <div className="h-10 w-full animate-pulse rounded-lg bg-muted/60" />
        <div className="h-10 w-full animate-pulse rounded-lg bg-muted/60" />
      </div>
    </div>
    <div className="mt-4 h-10 w-full animate-pulse rounded-lg bg-muted" />
  </div>
);

const MarketCoverageCard = () => (
  <aside className="flex h-full flex-col justify-between rounded-2xl border border-border bg-card p-5 shadow-[var(--shadow-card)] sm:p-6">
    <div>
      <div className="inline-flex items-center gap-2 rounded-full border border-border bg-muted/50 px-3 py-1 text-xs font-semibold text-foreground">
        <Tag className="h-3.5 w-3.5 text-primary" aria-hidden="true" />
        <span>Опфат на ценовници</span>
      </div>

      <h2 className="mt-3 font-heading text-xl font-bold leading-snug text-card-foreground">
        Редовно ажурирани цени од македонските маркети
      </h2>
      <p className="mt-1.5 text-sm leading-relaxed text-muted-foreground">
        Сите јавно достапни ценовници се групирани по производ и пакување за прецизна споредба.
      </p>

      <dl className="mt-5 grid grid-cols-2 gap-3">
        <div className="rounded-xl border border-border bg-background/70 p-3.5">
          <dt className="text-xs font-medium text-muted-foreground">Маркети</dt>
          <dd className="mt-1 font-heading text-2xl font-extrabold tabular-nums text-foreground">
            {ACTIVE_MARKET_KEYS.length}
          </dd>
        </div>
        <div className="rounded-xl border border-border bg-background/70 p-3.5">
          <dt className="text-xs font-medium text-muted-foreground">Категории</dt>
          <dd className="mt-1 font-heading text-2xl font-extrabold tabular-nums text-foreground">
            {ALL_CATEGORY_KEYS.length}
          </dd>
        </div>
        <div className="rounded-xl border border-border bg-background/70 p-3.5">
          <dt className="text-xs font-medium text-muted-foreground">Подкатегории</dt>
          <dd className="mt-1 font-heading text-2xl font-extrabold tabular-nums text-foreground">
            {TOTAL_SUBCATEGORIES}
          </dd>
        </div>
        <div className="rounded-xl border border-best-border bg-best-soft/70 p-3.5">
          <dt className="text-xs font-medium text-best-soft-foreground">Освежување</dt>
          <dd className="mt-1 font-heading text-lg font-extrabold text-best-soft-foreground">
            Дневно
          </dd>
        </div>
      </dl>
    </div>

    <Link
      to="/za-nas"
      className="mt-5 inline-flex w-full items-center justify-center gap-2 rounded-lg border border-border bg-background px-4 py-2.5 text-sm font-semibold text-foreground transition-colors hover:border-primary/40 hover:bg-accent hover:text-accent-foreground focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring"
    >
      <span>За маркетите и методологијата</span>
      <ArrowRight className="h-4 w-4" aria-hidden="true" />
    </Link>
  </aside>
);

const SavingsSpotlightCard = ({ group }: { group: GroupedProduct }) => {
  const sortedOffers = getSortedOffers(group);
  const cheapestOffer = sortedOffers[0];
  const highestOffer = sortedOffers[sortedOffers.length - 1];
  const firstImage = sortedOffers.find((p) => p.image)?.image ?? null;
  const saleSummary = getGroupSaleSummary(sortedOffers);
  const detailHref = `/product?g_id=${group.group_id}`;

  const isMultiOffer = sortedOffers.length > 1;
  const hasMarketSpread = isMultiOffer && highestOffer.price > cheapestOffer.price;
  const hasRegularSale = isOnSale(cheapestOffer.price, cheapestOffer.regular_price);

  const comparePrice = hasMarketSpread
    ? highestOffer.price
    : hasRegularSale
      ? (cheapestOffer.regular_price as number)
      : null;

  const compareLabel = hasMarketSpread ? "Највисока цена" : "Редовна цена";
  const savingsMkd =
    comparePrice !== null ? Math.max(0, Math.round(comparePrice - cheapestOffer.price)) : 0;

  const topOffers = sortedOffers.slice(0, 3);
  const moreOffersCount = Math.max(0, sortedOffers.length - topOffers.length);

  return (
    <aside
      aria-label="Издвоена заштеда денес"
      className="flex h-full flex-col justify-between rounded-2xl border border-border bg-card p-5 shadow-[var(--shadow-card)] sm:p-6"
    >
      <div>
        <div className="flex flex-wrap items-center justify-between gap-2">
          <span className="inline-flex items-center gap-2 rounded-full border border-best-border bg-best-soft px-2.5 py-0.5 text-xs font-semibold text-best-soft-foreground">
            <span className="h-1.5 w-1.5 rounded-full bg-best" aria-hidden="true" />
            <span>Издвоена споредба денес</span>
          </span>

          {saleSummary && (
            <span className="inline-flex items-center gap-1 rounded-full bg-sale px-2.5 py-0.5 text-xs font-bold tabular-nums text-sale-foreground">
              <Percent className="h-3 w-3 shrink-0" aria-hidden="true" />
              <span>{saleSummary.label}</span>
            </span>
          )}
        </div>

        <div className="mt-4 flex items-center gap-3.5">
          <Link
            to={detailHref}
            aria-label={`Детали за ${group.group_name}`}
            className="image-stage h-20 w-20 shrink-0 rounded-xl border border-border p-2 focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring"
          >
            {firstImage ? (
              <img
                src={firstImage}
                alt={group.group_name}
                className="max-h-full max-w-full object-contain"
              />
            ) : (
              <ImageOff className="h-7 w-7 text-muted-foreground/40" aria-hidden="true" />
            )}
          </Link>

          <div className="min-w-0 flex-1">
            <Link
              to={detailHref}
              className="group/title block rounded-sm focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring"
            >
              <h2 className="line-clamp-2 font-heading text-base font-bold leading-snug text-card-foreground group-hover/title:text-primary group-hover/title:underline">
                {group.group_name}
              </h2>
            </Link>
            <p className="mt-1 text-xs text-muted-foreground">
              {group.sub_category || group.main_category}
            </p>
          </div>
        </div>

        <div className="mt-4 rounded-xl border border-best-border bg-best-soft/60 p-3.5">
          <div className="flex flex-wrap items-end justify-between gap-3">
            <div>
              <p className="text-xs font-medium text-best-soft-foreground/80">Најниска цена</p>
              <p className="mt-0.5 text-2xl font-extrabold leading-none tabular-nums text-best-soft-foreground">
                {cheapestOffer.price} ден.
              </p>
            </div>

            {comparePrice !== null && savingsMkd > 0 && (
              <div className="text-right">
                <p className="text-xs text-muted-foreground tabular-nums">
                  {compareLabel}: <span className="font-semibold text-foreground">{comparePrice} ден.</span>
                </p>
                <span className="mt-1 inline-flex items-center rounded-md border border-best-border bg-card px-2 py-0.5 text-xs font-bold tabular-nums text-best-soft-foreground">
                  Заштеда {savingsMkd} ден.
                </span>
              </div>
            )}
          </div>
        </div>

        <ul className="mt-3.5 divide-y divide-border overflow-hidden rounded-xl border border-border bg-background/50">
          {topOffers.map((offer, index) => {
            const market = MARKET_INFO[offer.market] ?? {
              name: offer.market,
              color: "hsl(var(--muted-foreground))",
            };
            const isBest = index === 0 && isMultiOffer;
            const discountPct = getDiscountPercent(offer.price, offer.regular_price);

            return (
              <li
                key={offer.product_id}
                className={cn(
                  "flex items-center justify-between gap-2 px-3 py-2 text-sm",
                  isBest && "bg-best-soft/35"
                )}
              >
                <div className="flex min-w-0 items-center gap-2">
                  <span
                    className="h-2.5 w-2.5 shrink-0 rounded-full ring-1 ring-black/10 dark:ring-white/15"
                    style={{ backgroundColor: market.color }}
                    aria-hidden="true"
                  />
                  <span className="truncate font-medium text-card-foreground">{market.name}</span>
                  {isBest && (
                    <span className="shrink-0 rounded-full bg-best-soft px-2 py-0.5 text-[11px] font-semibold text-best-soft-foreground">
                      Најевтино
                    </span>
                  )}
                </div>

                <div className="flex shrink-0 items-baseline gap-1.5 tabular-nums">
                  {discountPct !== null && offer.regular_price && (
                    <del className="text-xs text-muted-foreground">{offer.regular_price} ден.</del>
                  )}
                  <span
                    className={cn(
                      "font-bold",
                      isBest ? "text-best" : "text-card-foreground"
                    )}
                  >
                    {offer.price} ден.
                  </span>
                </div>
              </li>
            );
          })}
        </ul>

        {moreOffersCount > 0 && (
          <p className="mt-2 text-right text-xs tabular-nums text-muted-foreground">
            +{moreOffersCount} {moreOffersCount === 1 ? "друга понуда" : "други понуди"}
          </p>
        )}
      </div>

      <Link
        to={detailHref}
        className="mt-4 inline-flex w-full items-center justify-center gap-2 rounded-lg bg-primary px-4 py-2.5 text-sm font-semibold text-primary-foreground transition-colors hover:bg-primary/90 focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring"
      >
        <span>Спореди ги сите понуди</span>
        <ArrowRight className="h-4 w-4" aria-hidden="true" />
      </Link>
    </aside>
  );
};

const HomeView = () => {
  const navigate = useNavigate();
  const [heroQuery, setHeroQuery] = useState("");
  const [activeDealCat, setActiveDealCat] = useState<string>(DEAL_CATEGORIES[0]);
  const [activeAisle, setActiveAisle] = useState<string>("all");

  useSeo({
    title: "CenaPlus — Спореди цени во македонски маркети",
    description:
      "Спореди дневни цени и акции на производи во 12 македонски маркети — Веро, КАМ, Стокомак, Жито Маркет, SPAR, Ramstore, Reptil, Kipper, ДИМ Маркет, Зур, Елида и BigShop.",
    canonicalPath: "/",
    jsonLd: HOME_JSON_LD,
  });

  // Shares query key with default deals category so initial load only issues one request.
  const spotlightQuery = useQuery({
    queryKey: ["home-deals", DEAL_CATEGORIES[0]],
    queryFn: () =>
      fetchProducts(DEAL_CATEGORIES[0], null, 1, 12, [], true, "discount", "desc"),
    retry: 0,
  });

  const dealsQuery = useQuery({
    queryKey: ["home-deals", activeDealCat],
    queryFn: () => fetchProducts(activeDealCat, null, 1, 12, [], true, "discount", "desc"),
    retry: 0,
  });

  const spotlightGroup = useMemo(
    () => pickSpotlightGroup(spotlightQuery.data?.data ?? []),
    [spotlightQuery.data?.data]
  );

  const visibleCategories = useMemo(() => {
    if (activeAisle === "all") return ORDERED_ALL_CATEGORIES;
    const aisle = AISLE_GROUPS.find((g) => g.id === activeAisle);
    return (aisle?.categories ?? []).filter((cat) => cat in CATEGORIES);
  }, [activeAisle]);

  const handleHeroSearch = (e: React.FormEvent) => {
    e.preventDefault();
    const q = heroQuery.trim();
    if (!q) return;
    recordRecentSearch(q);
    navigate(`/search?q=${encodeURIComponent(q)}`);
  };

  const dealItems = dealsQuery.data?.data ?? [];
  const hideDealsSection =
    dealsQuery.isError ||
    (!dealsQuery.isLoading && dealItems.length === 0 && activeDealCat === DEAL_CATEGORIES[0]);

  return (
    <main className="container mx-auto max-w-6xl space-y-12 px-4 py-6 sm:space-y-16 sm:py-10">
      {/* Section 1: Asymmetric Hero Command Surface */}
      <section aria-labelledby="hero-heading">
        <div className="grid grid-cols-1 gap-6 lg:grid-cols-12 lg:items-stretch">
          <div className="flex flex-col justify-between rounded-2xl border border-border bg-card p-6 shadow-[var(--shadow-card)] sm:p-8 lg:col-span-7">
            <div>
              <h1
                id="hero-heading"
                className="font-heading text-3xl font-extrabold leading-[1.15] text-foreground sm:text-4xl lg:text-[2.45rem]"
              >
                Спореди цени во 12 македонски маркети
              </h1>
              <p className="mt-3 max-w-xl text-base leading-relaxed text-muted-foreground">
                Пребарај производ, провери ги дневните попусти и најди ја најевтината понуда од јавните ценовници на едно место.
              </p>

              <form
                onSubmit={handleHeroSearch}
                role="search"
                aria-label="Пребарај производи во маркети"
                className="mt-6 flex flex-col gap-2.5 sm:flex-row"
              >
                <label htmlFor="hero-search-input" className="sr-only">
                  Пребарај производ или бренд
                </label>
                <div className="relative flex-1">
                  <Search
                    className="pointer-events-none absolute left-3.5 top-1/2 h-4 w-4 -translate-y-1/2 text-muted-foreground"
                    aria-hidden="true"
                  />
                  <input
                    id="hero-search-input"
                    type="text"
                    value={heroQuery}
                    onChange={(e) => setHeroQuery(e.target.value)}
                    placeholder="На пр. млеко, кафе, масло, пелени…"
                    autoComplete="off"
                    className="h-12 w-full rounded-xl border border-input bg-background pl-10 pr-9 text-sm text-foreground placeholder:text-muted-foreground focus:border-primary focus:outline-none focus:ring-2 focus:ring-ring/30"
                  />
                  {heroQuery && (
                    <button
                      type="button"
                      onClick={() => setHeroQuery("")}
                      aria-label="Исчисти поле за пребарување"
                      className="absolute right-2 top-1/2 flex h-7 w-7 -translate-y-1/2 items-center justify-center rounded-md text-muted-foreground hover:text-foreground focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring"
                    >
                      <X className="h-4 w-4" aria-hidden="true" />
                    </button>
                  )}
                </div>
                <button
                  type="submit"
                  className="inline-flex h-12 shrink-0 items-center justify-center gap-2 rounded-xl bg-primary px-6 text-sm font-semibold text-primary-foreground transition-colors hover:bg-primary/90 focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring"
                >
                  <span>Пребарај</span>
                </button>
              </form>

              <div className="mt-4 flex flex-wrap items-center gap-2">
                <span className="text-xs font-medium text-muted-foreground">Брзи пребарувања:</span>
                {QUICK_STAPLES.map((term) => (
                  <Link
                    key={term}
                    to={`/search?q=${encodeURIComponent(term)}`}
                    className="inline-flex items-center rounded-full border border-border bg-background px-3 py-1 text-xs font-medium text-foreground transition-colors hover:border-primary/40 hover:bg-accent hover:text-accent-foreground focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring"
                  >
                    {term}
                  </Link>
                ))}
              </div>
            </div>

            <div className="mt-7 border-t border-border pt-5">
              <p className="mb-2.5 text-xs font-semibold text-muted-foreground">
                Следени маркети
              </p>
              <ul className="flex flex-wrap gap-1.5">
                {ACTIVE_MARKET_KEYS.map((key) => {
                  const market = MARKET_INFO[key];
                  if (!market) return null;
                  return (
                    <li
                      key={key}
                      className="inline-flex items-center gap-1.5 rounded-full border border-border bg-muted/45 px-2.5 py-1 text-xs font-medium text-foreground"
                    >
                      <span
                        className="h-2 w-2 shrink-0 rounded-full ring-1 ring-black/10 dark:ring-white/15"
                        style={{ backgroundColor: market.color }}
                        aria-hidden="true"
                      />
                      <span>{market.name}</span>
                    </li>
                  );
                })}
              </ul>
            </div>
          </div>

          <div className="lg:col-span-5">
            {spotlightQuery.isLoading ? (
              <SpotlightSkeleton />
            ) : spotlightGroup ? (
              <SavingsSpotlightCard group={spotlightGroup} />
            ) : (
              <MarketCoverageCard />
            )}
          </div>
        </div>
      </section>

      {/* Section 2: Live Deals Ribbon */}
      {!hideDealsSection && (
        <section aria-labelledby="deals-heading" className="space-y-5">
          <div className="flex flex-wrap items-end justify-between gap-3">
            <div>
              <h2
                id="deals-heading"
                className="font-heading text-2xl font-bold text-foreground sm:text-[1.75rem]"
              >
                Најголеми попусти денес
              </h2>
              <p className="mt-1 text-sm text-muted-foreground">
                Актуелни акции сортирани според процентот на намалување.
              </p>
            </div>

            <Link
              to={`/?category=${encodeURIComponent(activeDealCat)}&on_sale=1`}
              className="inline-flex items-center gap-1.5 rounded-lg px-2 py-1 text-sm font-semibold text-primary transition-colors hover:bg-accent hover:text-accent-foreground focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring"
            >
              <span>Види ги сите акции во {activeDealCat}</span>
              <ArrowRight className="h-4 w-4 shrink-0" aria-hidden="true" />
            </Link>
          </div>

          <div
            role="tablist"
            aria-label="Категории со попусти"
            className="flex flex-wrap gap-2"
          >
            {DEAL_CATEGORIES.map((cat) => {
              const active = activeDealCat === cat;
              return (
                <button
                  key={cat}
                  type="button"
                  role="tab"
                  aria-selected={active}
                  onClick={() => setActiveDealCat(cat)}
                  className={cn(
                    "inline-flex items-center rounded-full border px-3.5 py-1.5 text-sm font-medium transition-colors focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring",
                    active
                      ? "border-primary bg-primary text-primary-foreground shadow-sm"
                      : "border-border bg-card text-foreground hover:border-primary/40 hover:bg-accent hover:text-accent-foreground"
                  )}
                >
                  {cat}
                </button>
              );
            })}
          </div>

          {dealsQuery.isLoading ? (
            <div className="grid grid-cols-1 gap-4 sm:grid-cols-2 lg:grid-cols-4">
              {Array.from({ length: 4 }).map((_, i) => (
                <div
                  key={i}
                  className="h-80 animate-pulse rounded-xl border border-border bg-card"
                />
              ))}
            </div>
          ) : dealItems.length > 0 ? (
            <div className="grid grid-cols-1 gap-4 sm:grid-cols-2 lg:grid-cols-4">
              {dealItems.slice(0, 8).map((group) => (
                <ProductCard key={group.group_id} group={group} />
              ))}
            </div>
          ) : (
            <div className="rounded-xl border border-border bg-card px-5 py-8 text-center text-sm text-muted-foreground">
              Моментално нема активни акции во категоријата {activeDealCat}.
            </div>
          )}
        </section>
      )}

      {/* Section 3: Interactive Category Atlas */}
      <section aria-labelledby="categories-heading" className="space-y-5">
        <div>
          <h2
            id="categories-heading"
            className="font-heading text-2xl font-bold text-foreground sm:text-[1.75rem]"
          >
            Истражи по категории
          </h2>
          <p className="mt-1 text-sm text-muted-foreground">
            Филтрирај по оддел или отвори директно подкатегорија.
          </p>
        </div>

        <div
          role="tablist"
          aria-label="Оддели на категории"
          className="flex flex-wrap gap-2"
        >
          <button
            type="button"
            role="tab"
            aria-selected={activeAisle === "all"}
            onClick={() => setActiveAisle("all")}
            className={cn(
              "inline-flex items-center gap-1.5 rounded-full border px-3.5 py-1.5 text-sm font-medium transition-colors focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring",
              activeAisle === "all"
                ? "border-primary bg-primary text-primary-foreground shadow-sm"
                : "border-border bg-card text-foreground hover:border-primary/40 hover:bg-accent hover:text-accent-foreground"
            )}
          >
            <span>Сите ({ALL_CATEGORY_KEYS.length})</span>
          </button>

          {AISLE_GROUPS.map((group) => {
            const active = activeAisle === group.id;
            return (
              <button
                key={group.id}
                type="button"
                role="tab"
                aria-selected={active}
                onClick={() => setActiveAisle(group.id)}
                className={cn(
                  "inline-flex items-center gap-1.5 rounded-full border px-3.5 py-1.5 text-sm font-medium transition-colors focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring",
                  active
                    ? "border-primary bg-primary text-primary-foreground shadow-sm"
                    : "border-border bg-card text-foreground hover:border-primary/40 hover:bg-accent hover:text-accent-foreground"
                )}
              >
                <span>{group.label}</span>
                <span
                  className={cn(
                    "rounded-full px-1.5 py-0.5 text-xs leading-none tabular-nums",
                    active
                      ? "bg-primary-foreground/20 text-primary-foreground"
                      : "bg-muted text-muted-foreground"
                  )}
                >
                  {group.categories.length}
                </span>
              </button>
            );
          })}
        </div>

        <div className="grid grid-cols-1 gap-4 sm:grid-cols-2 lg:grid-cols-3">
          {visibleCategories.map((cat) => (
            <CategoryCard key={cat} category={cat} subcategories={CATEGORIES[cat] ?? []} />
          ))}
        </div>
      </section>

      {/* Section 4: How It Works + Shopper FAQ (AEO/GEO) */}
      <section aria-labelledby="how-it-works-heading" className="space-y-8">
        <div>
          <h2
            id="how-it-works-heading"
            className="font-heading text-2xl font-bold text-foreground sm:text-[1.75rem]"
          >
            Како функционира CenaPlus
          </h2>
          <p className="mt-1 text-sm text-muted-foreground">
            Три едноставни чекори до поевтино секојдневно пазарување.
          </p>

          <ol className="mt-5 grid grid-cols-1 gap-4 md:grid-cols-3">
            {HOW_IT_WORKS_STEPS.map((step) => {
              const StepIcon = step.icon;
              return (
                <li
                  key={step.number}
                  className="rounded-xl border border-border bg-card p-5 shadow-[var(--shadow-card)]"
                >
                  <span
                    className="inline-flex h-10 w-10 items-center justify-center rounded-lg bg-accent text-accent-foreground"
                    aria-hidden="true"
                  >
                    <StepIcon className="h-5 w-5" />
                  </span>
                  <h3 className="mt-3.5 font-heading text-base font-bold text-card-foreground">
                    {step.title}
                  </h3>
                  <p className="mt-1.5 text-sm leading-relaxed text-muted-foreground">
                    {step.description}
                  </p>
                </li>
              );
            })}
          </ol>
        </div>

        <div className="grid grid-cols-1 gap-6 lg:grid-cols-12 lg:items-start">
          <div className="lg:col-span-4">
            <h2 className="font-heading text-2xl font-bold text-foreground">
              Често поставувани прашања
            </h2>
            <p className="mt-2 text-sm leading-relaxed text-muted-foreground">
              Најважните информации за изворите на цени, групирањето на производите и користењето на локалната кошничка.
            </p>
            <Link
              to="/za-nas"
              className="mt-4 inline-flex items-center gap-2 rounded-lg border border-border bg-card px-4 py-2.5 text-sm font-semibold text-foreground transition-colors hover:border-primary/40 hover:bg-accent hover:text-accent-foreground focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring"
            >
              <span>За маркетите и методологијата</span>
              <ArrowRight className="h-4 w-4" aria-hidden="true" />
            </Link>
          </div>

          <div className="divide-y divide-border overflow-hidden rounded-2xl border border-border bg-card shadow-[var(--shadow-card)] lg:col-span-8">
            {HOME_FAQS.map((faq) => (
              <details key={faq.question} className="group">
                <summary className="flex cursor-pointer list-none items-center justify-between gap-4 px-5 py-4 text-left font-heading text-sm font-bold text-card-foreground transition-colors hover:text-primary focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-inset focus-visible:ring-ring [&::-webkit-details-marker]:hidden">
                  <span>{faq.question}</span>
                  <ChevronDown
                    className="h-4 w-4 shrink-0 text-muted-foreground transition-transform duration-150 group-open:rotate-180"
                    aria-hidden="true"
                  />
                </summary>
                <div className="px-5 pb-4 text-sm leading-relaxed text-muted-foreground">
                  {faq.answer}
                </div>
              </details>
            ))}
          </div>
        </div>
      </section>
    </main>
  );
};

const Index = () => {
  const [searchParams] = useSearchParams();
  const selectedMain = searchParams.get("category");
  const selectedSub = searchParams.get("sub");

  if (selectedMain) {
    return <SubCategoryView mainCategory={selectedMain} subCategory={selectedSub} />;
  }

  return <HomeView />;
};

export default Index;
