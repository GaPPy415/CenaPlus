import {
  useCallback,
  useEffect,
  useId,
  useMemo,
  useRef,
  useState,
  type FormEvent,
  type KeyboardEvent,
  type ReactNode,
  type RefObject,
} from "react";
import { useQuery } from "@tanstack/react-query";
import { useNavigate } from "react-router-dom";
import {
  ArrowRight,
  ChevronRight,
  Clock,
  ImageOff,
  Loader2,
  Search,
  Tag,
  X,
} from "lucide-react";
import { BrandAvatar } from "@/components/BrandLogo";
import { fetchSuggestions } from "@/lib/api";
import { categoryPath } from "@/lib/seo";
import { cn } from "@/lib/utils";

const RECENT_SEARCHES_KEY = "cenaplus_recent_searches";
const MAX_RECENT = 5;
const POPULAR_TERMS = ["Млеко", "Кафе", "Масло", "Јајца"] as const;

const readRecentSearches = (): string[] => {
  try {
    const parsed: unknown = JSON.parse(
      localStorage.getItem(RECENT_SEARCHES_KEY) || "[]",
    );
    return Array.isArray(parsed)
      ? parsed
          .filter(
            (v): v is string => typeof v === "string" && v.trim().length > 0,
          )
          .slice(0, MAX_RECENT)
      : [];
  } catch {
    return [];
  }
};

const saveRecentSearch = (query: string): string[] => {
  const q = query.trim();
  if (!q) return readRecentSearches();
  const next = [
    q,
    ...readRecentSearches().filter((r) => r.toLowerCase() !== q.toLowerCase()),
  ].slice(0, MAX_RECENT);
  try {
    localStorage.setItem(RECENT_SEARCHES_KEY, JSON.stringify(next));
  } catch {
    /* storage unavailable */
  }
  return next;
};

type DropdownItem =
  | { kind: "recent" | "popular" | "search_all"; label: string; query: string }
  | {
      kind: "manufacturer";
      name: string;
      displayName: string;
      groups: number;
      logo: string | null;
    }
  | { kind: "category"; mainCategory: string; subCategory: string | null }
  | {
      kind: "product";
      groupId: string;
      groupName: string;
      subLabel: string;
      minPrice: number | null;
      marketCount: number;
      onSale: boolean;
      image: string | null;
    };

interface SearchComboboxProps {
  value: string;
  onValueChange: (next: string) => void;
  onSubmitQuery?: (query: string) => void;
  variant?: "header" | "hero" | "inline";
  placeholder?: string;
  ariaLabel?: string;
  inputId?: string;
  inputRef?: RefObject<HTMLInputElement>;
  showSubmitButton?: boolean;
  submitLabel?: string;
  className?: string;
}

const SearchCombobox = ({
  value,
  onValueChange,
  onSubmitQuery,
  variant = "header",
  placeholder = "Пребарај производи…",
  ariaLabel = "Пребарај производи",
  inputId,
  inputRef: externalRef,
  showSubmitButton = false,
  submitLabel = "Пребарај",
  className,
}: SearchComboboxProps) => {
  const navigate = useNavigate();
  const internalRef = useRef<HTMLInputElement>(null);
  const inputRef = externalRef ?? internalRef;
  const containerRef = useRef<HTMLDivElement>(null);
  const listboxId = useId();
  const [open, setOpen] = useState(false);
  const [activeIndex, setActiveIndex] = useState(-1);
  const [recent, setRecent] = useState<string[]>([]);
  const [debouncedQuery, setDebouncedQuery] = useState("");
  const trimmed = value.trim();

  useEffect(() => {
    if (trimmed.length < 2) return setDebouncedQuery("");
    const timer = window.setTimeout(() => setDebouncedQuery(trimmed), 180);
    return () => window.clearTimeout(timer);
  }, [trimmed]);

  useEffect(() => {
    const onOutside = (e: MouseEvent) => {
      if (
        containerRef.current &&
        !containerRef.current.contains(e.target as Node)
      ) {
        setOpen(false);
        setActiveIndex(-1);
      }
    };
    document.addEventListener("mousedown", onOutside);
    return () => document.removeEventListener("mousedown", onOutside);
  }, []);

  const suggestQuery = useQuery({
    queryKey: ["suggest", debouncedQuery],
    queryFn: ({ signal }) => fetchSuggestions(debouncedQuery, signal),
    enabled: open && debouncedQuery.length >= 2,
    staleTime: 60_000,
    retry: 0,
    placeholderData: (prev) => (debouncedQuery.length >= 2 ? prev : undefined),
  });

  const isLiveMode = trimmed.length >= 2;
  const data = isLiveMode ? suggestQuery.data : undefined;

  const sections = useMemo<
    { key: string; title?: string; items: DropdownItem[]; footer?: boolean }[]
  >(() => {
    if (!open) return [];
    if (!isLiveMode) {
      const out: { key: string; title?: string; items: DropdownItem[] }[] = [];
      if (recent.length > 0)
        out.push({
          key: "recent",
          title: "Неодамнешни пребарувања",
          items: recent.map((r) => ({ kind: "recent", label: r, query: r })),
        });
      out.push({
        key: "popular",
        title: "Популарно",
        items: POPULAR_TERMS.map((p) => ({
          kind: "popular",
          label: p,
          query: p,
        })),
      });
      return out;
    }
    const out: {
      key: string;
      title?: string;
      items: DropdownItem[];
      footer?: boolean;
    }[] = [];
    if (data?.manufacturers?.length) {
      out.push({
        key: "mfr",
        title: "Производители",
        items: data.manufacturers.map((m) => ({
          kind: "manufacturer",
          name: m.name,
          displayName: m.display_name,
          groups: m.groups,
          logo: m.logo ?? null,
        })),
      });
    }
    if (data?.categories?.length) {
      out.push({
        key: "cat",
        title: "Категории",
        items: data.categories.map((c) => ({
          kind: "category",
          mainCategory: c.main_category,
          subCategory: c.sub_category,
        })),
      });
    }
    if (data?.products?.length) {
      out.push({
        key: "prod",
        title: "Производи",
        items: data.products.map((p) => ({
          kind: "product",
          groupId: p.group_id,
          groupName: p.group_name,
          subLabel: p.sub_category || p.main_category || "",
          minPrice: p.min_price,
          marketCount: p.market_count,
          onSale: p.on_sale,
          image: p.image,
        })),
      });
    }
    out.push({
      key: "all",
      items: [{ kind: "search_all", label: trimmed, query: trimmed }],
      footer: true,
    });
    return out;
  }, [data, isLiveMode, open, recent, trimmed]);

  const flatItems = useMemo(() => sections.flatMap((s) => s.items), [sections]);
  useEffect(() => {
    setActiveIndex(-1);
  }, [trimmed, open]);

  const executeSearch = useCallback(
    (raw: string) => {
      const q = raw.trim();
      if (!q) return;
      setRecent(saveRecentSearch(q));
      onValueChange(q);
      setOpen(false);
      setActiveIndex(-1);
      inputRef.current?.blur();
      if (onSubmitQuery) onSubmitQuery(q);
      else navigate(`/search?q=${encodeURIComponent(q)}`);
    },
    [inputRef, navigate, onSubmitQuery, onValueChange],
  );

  const selectItem = useCallback(
    (item: DropdownItem) => {
      setOpen(false);
      setActiveIndex(-1);
      inputRef.current?.blur();
      switch (item.kind) {
        case "recent":
        case "popular":
        case "search_all":
          executeSearch(item.query);
          break;
        case "manufacturer":
          navigate(
            `/manufacturer?manufacturer_name=${encodeURIComponent(item.name)}`,
          );
          break;
        case "category":
          navigate(
            categoryPath(item.mainCategory, item.subCategory ?? undefined),
          );
          break;
        case "product":
          navigate(`/product?g_id=${encodeURIComponent(item.groupId)}`);
          break;
      }
    },
    [executeSearch, inputRef, navigate],
  );

  const handleSubmit = (e: FormEvent<HTMLFormElement>) => {
    e.preventDefault();
    if (open && activeIndex >= 0 && flatItems[activeIndex])
      selectItem(flatItems[activeIndex]);
    else executeSearch(value);
  };

  const handleKeyDown = (e: KeyboardEvent<HTMLInputElement>) => {
    if (e.key === "Escape") {
      setOpen(false);
      return setActiveIndex(-1);
    }
    if (!open && (e.key === "ArrowDown" || e.key === "ArrowUp")) {
      setRecent(readRecentSearches());
      return setOpen(true);
    }
    if (!open || flatItems.length === 0) return;
    if (e.key === "ArrowDown") {
      e.preventDefault();
      setActiveIndex((p) => (p + 1) % flatItems.length);
    } else if (e.key === "ArrowUp") {
      e.preventDefault();
      setActiveIndex((p) => (p <= 0 ? flatItems.length - 1 : p - 1));
    }
  };

  const isHero = variant === "hero";
  const isInline = variant === "inline";
  const showDropdown =
    open && (flatItems.length > 0 || (isLiveMode && suggestQuery.isFetching));

  const renderItem = (item: DropdownItem): ReactNode => {
    switch (item.kind) {
      case "recent":
      case "popular": {
        const Icon = item.kind === "recent" ? Clock : Search;
        return (
          <>
            <Icon
              className="h-4 w-4 shrink-0 text-muted-foreground"
              aria-hidden="true"
            />
            <span className="truncate">{item.label}</span>
          </>
        );
      }
      case "manufacturer":
        return (
          <>
            <span className="flex min-w-0 flex-1 items-center gap-2">
              <BrandAvatar
                logo={item.logo}
                name={item.displayName}
                size="sm"
                fallback="store"
                decorative
              />
              <span className="truncate font-medium">{item.displayName}</span>
            </span>
            <span className="shrink-0 rounded-full bg-muted px-2 py-0.5 text-[11px] font-medium tabular-nums text-muted-foreground">
              {item.groups} {item.groups === 1 ? "производ" : "производи"}
            </span>
          </>
        );
      case "category":
        return (
          <>
            <Tag
              className="h-3.5 w-3.5 shrink-0 text-primary"
              aria-hidden="true"
            />
            <span className="flex min-w-0 items-center gap-1 truncate">
              <span className="truncate text-muted-foreground">
                {item.mainCategory}
              </span>
              {item.subCategory && (
                <>
                  <ChevronRight
                    className="h-3.5 w-3.5 shrink-0 text-muted-foreground/70"
                    aria-hidden="true"
                  />
                  <span className="truncate font-medium text-foreground">
                    {item.subCategory}
                  </span>
                </>
              )}
            </span>
          </>
        );
      case "product":
        return (
          <>
            <span className="image-stage flex h-9 w-9 shrink-0 items-center justify-center rounded-md border border-border p-1">
              {item.image ? (
                <img
                  src={item.image}
                  alt=""
                  className="max-h-full max-w-full object-contain"
                  loading="lazy"
                />
              ) : (
                <ImageOff
                  className="h-4 w-4 text-muted-foreground/40"
                  aria-hidden="true"
                />
              )}
            </span>
            <span className="min-w-0 flex-1">
              <span className="block truncate text-sm font-medium text-foreground">
                {item.groupName}
              </span>
              {item.subLabel && (
                <span className="block truncate text-[11px] text-muted-foreground">
                  {item.subLabel}
                </span>
              )}
            </span>
            <span className="shrink-0 text-right tabular-nums">
              {item.minPrice !== null && (
                <span
                  className={cn(
                    "block text-sm font-bold leading-tight",
                    item.onSale
                      ? "text-sale-soft-foreground"
                      : "text-foreground",
                  )}
                >
                  {item.minPrice} ден.
                </span>
              )}
              {item.marketCount > 1 && (
                <span className="block text-[11px] text-muted-foreground">
                  {item.marketCount} маркети
                </span>
              )}
            </span>
          </>
        );
      case "search_all":
        return (
          <>
            <span className="truncate">
              Прикажи ги сите резултати за „{item.query}“
            </span>
            <ArrowRight className="h-4 w-4 shrink-0" aria-hidden="true" />
          </>
        );
    }
  };

  let runningIdx = 0;

  return (
    <form
      onSubmit={handleSubmit}
      role="search"
      aria-label={ariaLabel}
      className={cn(
        showSubmitButton
          ? "flex flex-col gap-2.5 sm:flex-row"
          : "min-w-0 flex-1",
        className,
      )}
    >
      <div className="relative min-w-0 flex-1" ref={containerRef}>
        <Search
          className={cn(
            "pointer-events-none absolute top-1/2 h-4 w-4 -translate-y-1/2 text-muted-foreground",
            isHero ? "left-3.5" : "left-2.5",
          )}
          aria-hidden="true"
        />
        <input
          id={inputId}
          ref={inputRef}
          type="text"
          role="combobox"
          aria-expanded={showDropdown}
          aria-controls={listboxId}
          aria-autocomplete="list"
          aria-activedescendant={
            open && activeIndex >= 0
              ? `${listboxId}-opt-${activeIndex}`
              : undefined
          }
          aria-label={ariaLabel}
          autoComplete="off"
          value={value}
          onChange={(e) => {
            onValueChange(e.target.value);
            if (!open) setOpen(true);
          }}
          onFocus={() => {
            setRecent(readRecentSearches());
            setOpen(true);
          }}
          onKeyDown={handleKeyDown}
          placeholder={placeholder}
          className={cn(
            "w-full border border-input text-sm text-foreground placeholder:text-muted-foreground focus:border-primary focus:outline-none focus:ring-2 focus:ring-ring/30",
            isHero && "h-12 rounded-xl bg-background pl-10 pr-10",
            isInline && "h-10 rounded-lg bg-background pl-9 pr-9",
            !isHero &&
              !isInline &&
              "h-9 rounded-md bg-muted/60 pl-8 pr-8 focus:bg-card",
          )}
        />
        {value.length > 0 && (
          <button
            type="button"
            aria-label="Исчисти пребарување"
            onClick={() => {
              onValueChange("");
              setActiveIndex(-1);
              setRecent(readRecentSearches());
              setOpen(true);
              inputRef.current?.focus();
            }}
            className={cn(
              "absolute top-1/2 flex h-7 w-7 -translate-y-1/2 cursor-pointer items-center justify-center rounded-md text-muted-foreground transition-colors hover:bg-muted hover:text-foreground focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring",
              isHero ? "right-2" : "right-1",
            )}
          >
            <X className="h-4 w-4" aria-hidden="true" />
          </button>
        )}
        {showDropdown && (
          <div
            id={listboxId}
            role="listbox"
            aria-label="Предлози за пребарување"
            className={cn(
              "absolute left-0 right-0 top-full z-50 mt-2 max-h-[26rem] overflow-y-auto rounded-xl border border-border bg-popover p-2 text-popover-foreground shadow-lg",
              !isHero && "min-w-[17rem] sm:min-w-[22rem]",
            )}
          >
            <div className={isLiveMode ? "space-y-2" : "space-y-1"}>
              {isLiveMode && suggestQuery.isFetching && !data && (
                <div className="flex items-center gap-2 px-2.5 py-2 text-xs text-muted-foreground">
                  <Loader2
                    className="h-3.5 w-3.5 animate-spin"
                    aria-hidden="true"
                  />
                  <span>Се вчитуваат предлози…</span>
                </div>
              )}
              {sections.map((section) => (
                <div
                  key={section.key}
                  className={
                    section.footer ? "border-t border-border pt-1.5" : undefined
                  }
                >
                  {section.title && (
                    <p className="px-2 py-1 text-xs font-semibold text-muted-foreground">
                      {section.title}
                    </p>
                  )}
                  <ul className="space-y-0.5">
                    {section.items.map((item, i) => {
                      const idx = runningIdx++;
                      const active = activeIndex === idx;
                      return (
                        <li key={`${section.key}-${i}`} role="presentation">
                          <button
                            id={`${listboxId}-opt-${idx}`}
                            type="button"
                            role="option"
                            aria-selected={active}
                            onMouseDown={(e) => e.preventDefault()}
                            onClick={() => selectItem(item)}
                            className={cn(
                              "flex w-full cursor-pointer items-center gap-2 rounded-lg px-2 py-1.5 text-left text-sm transition-colors",
                              item.kind === "search_all" &&
                                "justify-between px-2.5 py-2 font-semibold text-primary",
                              active
                                ? "bg-accent text-accent-foreground"
                                : "hover:bg-accent hover:text-accent-foreground",
                            )}
                          >
                            {renderItem(item)}
                          </button>
                        </li>
                      );
                    })}
                  </ul>
                </div>
              ))}
            </div>
          </div>
        )}
      </div>
      {showSubmitButton && (
        <button
          type="submit"
          className={cn(
            "inline-flex shrink-0 cursor-pointer items-center justify-center gap-2 bg-primary font-semibold text-primary-foreground transition-colors hover:bg-primary/90 focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring",
            isHero
              ? "h-12 rounded-xl px-6 text-sm"
              : "h-10 rounded-lg px-4 text-sm",
          )}
        >
          <span>{submitLabel}</span>
        </button>
      )}
    </form>
  );
};

export default SearchCombobox;
