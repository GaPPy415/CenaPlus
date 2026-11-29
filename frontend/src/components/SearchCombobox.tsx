import {
  useCallback,
  useEffect,
  useId,
  useMemo,
  useRef,
  useState,
  type FormEvent,
  type KeyboardEvent,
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
  Store,
  Tag,
  X,
} from "lucide-react";

import { fetchSuggestions } from "@/lib/api";
import { cn } from "@/lib/utils";

const RECENT_SEARCHES_KEY = "cenaplus_recent_searches";
const MAX_RECENT = 5;
const POPULAR_TERMS = ["Млеко", "Кафе", "Масло", "Јајца"] as const;
const SUGGEST_DEBOUNCE_MS = 180;

const readRecentSearches = (): string[] => {
  try {
    const parsed: unknown = JSON.parse(localStorage.getItem(RECENT_SEARCHES_KEY) || "[]");
    return Array.isArray(parsed)
      ? parsed.filter((v): v is string => typeof v === "string" && v.trim().length > 0).slice(0, MAX_RECENT)
      : [];
  } catch {
    return [];
  }
};

const saveRecentSearch = (query: string): string[] => {
  const q = query.trim();
  if (!q) return readRecentSearches();
  const next = [q, ...readRecentSearches().filter((r) => r.toLowerCase() !== q.toLowerCase())].slice(
    0,
    MAX_RECENT
  );
  try {
    localStorage.setItem(RECENT_SEARCHES_KEY, JSON.stringify(next));
  } catch {
    /* storage unavailable */
  }
  return next;
};

type DropdownItem =
  | { kind: "recent"; label: string; query: string }
  | { kind: "popular"; label: string; query: string }
  | { kind: "manufacturer"; name: string; displayName: string; groups: number; logo: string | null }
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
    }
  | { kind: "search_all"; query: string };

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
    if (trimmed.length < 2) {
      setDebouncedQuery("");
      return;
    }
    const timer = window.setTimeout(() => setDebouncedQuery(trimmed), SUGGEST_DEBOUNCE_MS);
    return () => window.clearTimeout(timer);
  }, [trimmed]);

  useEffect(() => {
    const onOutside = (e: MouseEvent) => {
      if (containerRef.current && !containerRef.current.contains(e.target as Node)) {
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

  const flatItems = useMemo<DropdownItem[]>(() => {
    if (!open) return [];
    if (!isLiveMode) {
      const list: DropdownItem[] = [];
      for (const r of recent) list.push({ kind: "recent", label: r, query: r });
      for (const p of POPULAR_TERMS) list.push({ kind: "popular", label: p, query: p });
      return list;
    }

    const list: DropdownItem[] = [];
    for (const m of data?.manufacturers ?? []) {
      list.push({
        kind: "manufacturer",
        name: m.name,
        displayName: m.display_name,
        groups: m.groups,
        logo: m.logo ?? null,
      });
    }
    for (const c of data?.categories ?? []) {
      list.push({
        kind: "category",
        mainCategory: c.main_category,
        subCategory: c.sub_category,
      });
    }
    for (const p of data?.products ?? []) {
      list.push({
        kind: "product",
        groupId: p.group_id,
        groupName: p.group_name,
        subLabel: p.sub_category || p.main_category || "",
        minPrice: p.min_price,
        marketCount: p.market_count,
        onSale: p.on_sale,
        image: p.image,
      });
    }
    list.push({ kind: "search_all", query: trimmed });
    return list;
  }, [data, isLiveMode, open, recent, trimmed]);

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
      if (onSubmitQuery) {
        onSubmitQuery(q);
      } else {
        navigate(`/search?q=${encodeURIComponent(q)}`);
      }
    },
    [inputRef, navigate, onSubmitQuery, onValueChange]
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
          navigate(`/manufacturer?manufacturer_name=${encodeURIComponent(item.name)}`);
          break;
        case "category": {
          const url = item.subCategory
            ? `/?category=${encodeURIComponent(item.mainCategory)}&sub=${encodeURIComponent(item.subCategory)}`
            : `/?category=${encodeURIComponent(item.mainCategory)}`;
          navigate(url);
          break;
        }
        case "product":
          navigate(`/product?g_id=${encodeURIComponent(item.groupId)}`);
          break;
      }
    },
    [executeSearch, inputRef, navigate]
  );

  const handleSubmit = (e: FormEvent<HTMLFormElement>) => {
    e.preventDefault();
    if (open && activeIndex >= 0 && flatItems[activeIndex]) {
      selectItem(flatItems[activeIndex]);
      return;
    }
    executeSearch(value);
  };

  const handleKeyDown = (e: KeyboardEvent<HTMLInputElement>) => {
    if (e.key === "Escape") {
      setOpen(false);
      setActiveIndex(-1);
      return;
    }
    if (!open && (e.key === "ArrowDown" || e.key === "ArrowUp")) {
      setRecent(readRecentSearches());
      setOpen(true);
      return;
    }
    if (!open || flatItems.length === 0) return;

    if (e.key === "ArrowDown") {
      e.preventDefault();
      setActiveIndex((prev) => (prev + 1) % flatItems.length);
    } else if (e.key === "ArrowUp") {
      e.preventDefault();
      setActiveIndex((prev) => (prev <= 0 ? flatItems.length - 1 : prev - 1));
    }
  };

  const handleFocus = () => {
    setRecent(readRecentSearches());
    setOpen(true);
  };

  const handleClear = () => {
    onValueChange("");
    setActiveIndex(-1);
    setRecent(readRecentSearches());
    setOpen(true);
    inputRef.current?.focus();
  };

  const isHero = variant === "hero";
  const isInline = variant === "inline";
  const showDropdown = open && (flatItems.length > 0 || (isLiveMode && suggestQuery.isFetching));

  // Build section index ranges so keyboard highlight stays 1:1 with `flatItems`.
  let cursor = 0;
  const recentSlice = !isLiveMode ? flatItems.slice(cursor, (cursor += recent.length)) : [];
  const popularSlice = !isLiveMode ? flatItems.slice(cursor, (cursor += POPULAR_TERMS.length)) : [];
  const mfrCount = isLiveMode ? (data?.manufacturers?.length ?? 0) : 0;
  const catCount = isLiveMode ? (data?.categories?.length ?? 0) : 0;
  const prodCount = isLiveMode ? (data?.products?.length ?? 0) : 0;

  const mfrStart = 0;
  const catStart = mfrStart + mfrCount;
  const prodStart = catStart + catCount;
  const searchAllIndex = prodStart + prodCount;

  const mfrSlice = isLiveMode ? flatItems.slice(mfrStart, catStart) : [];
  const catSlice = isLiveMode ? flatItems.slice(catStart, prodStart) : [];
  const prodSlice = isLiveMode ? flatItems.slice(prodStart, searchAllIndex) : [];

  const activeDescendantId =
    open && activeIndex >= 0 ? `${listboxId}-opt-${activeIndex}` : undefined;

  return (
    <form
      onSubmit={handleSubmit}
      role="search"
      aria-label={ariaLabel}
      className={cn(
        showSubmitButton ? "flex flex-col gap-2.5 sm:flex-row" : "min-w-0 flex-1",
        className
      )}
    >
      <div className="relative min-w-0 flex-1" ref={containerRef}>
        <Search
          className={cn(
            "pointer-events-none absolute top-1/2 h-4 w-4 -translate-y-1/2 text-muted-foreground",
            isHero ? "left-3.5" : "left-2.5"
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
          aria-activedescendant={activeDescendantId}
          aria-label={ariaLabel}
          autoComplete="off"
          value={value}
          onChange={(e) => {
            onValueChange(e.target.value);
            if (!open) setOpen(true);
          }}
          onFocus={handleFocus}
          onKeyDown={handleKeyDown}
          placeholder={placeholder}
          className={cn(
            "w-full border border-input text-sm text-foreground placeholder:text-muted-foreground focus:border-primary focus:outline-none focus:ring-2 focus:ring-ring/30",
            isHero && "h-12 rounded-xl bg-background pl-10 pr-10",
            isInline && "h-10 rounded-lg bg-background pl-9 pr-9",
            !isHero && !isInline && "h-9 rounded-md bg-muted/60 pl-8 pr-8 focus:bg-card"
          )}
        />

        {value.length > 0 && (
          <button
            type="button"
            aria-label="Исчисти пребарување"
            onClick={handleClear}
            className={cn(
              "absolute top-1/2 flex h-7 w-7 -translate-y-1/2 cursor-pointer items-center justify-center rounded-md text-muted-foreground transition-colors hover:bg-muted hover:text-foreground focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring",
              isHero ? "right-2" : "right-1"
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
              !isHero && "min-w-[17rem] sm:min-w-[22rem]"
            )}
          >
            {!isLiveMode ? (
              <>
                {recentSlice.length > 0 && (
                  <div className="mb-1">
                    <p className="px-2 py-1 text-xs font-semibold text-muted-foreground">
                      Неодамнешни пребарувања
                    </p>
                    <ul>
                      {recentSlice.map((item, idx) => {
                        if (item.kind !== "recent") return null;
                        const active = activeIndex === idx;
                        return (
                          <li key={`recent-${item.label}`} role="presentation">
                            <button
                              id={`${listboxId}-opt-${idx}`}
                              type="button"
                              role="option"
                              aria-selected={active}
                              onMouseDown={(e) => e.preventDefault()}
                              onClick={() => selectItem(item)}
                              className={cn(
                                "flex w-full cursor-pointer items-center gap-2 rounded-md px-2 py-1.5 text-left text-sm transition-colors",
                                active
                                  ? "bg-accent text-accent-foreground"
                                  : "hover:bg-accent hover:text-accent-foreground"
                              )}
                            >
                              <Clock className="h-4 w-4 shrink-0 text-muted-foreground" aria-hidden="true" />
                              <span className="truncate">{item.label}</span>
                            </button>
                          </li>
                        );
                      })}
                    </ul>
                  </div>
                )}

                <div>
                  <p className="px-2 py-1 text-xs font-semibold text-muted-foreground">Популарно</p>
                  <ul>
                    {popularSlice.map((item, localIdx) => {
                      if (item.kind !== "popular") return null;
                      const idx = recentSlice.length + localIdx;
                      const active = activeIndex === idx;
                      return (
                        <li key={`pop-${item.label}`} role="presentation">
                          <button
                            id={`${listboxId}-opt-${idx}`}
                            type="button"
                            role="option"
                            aria-selected={active}
                            onMouseDown={(e) => e.preventDefault()}
                            onClick={() => selectItem(item)}
                            className={cn(
                              "flex w-full cursor-pointer items-center gap-2 rounded-md px-2 py-1.5 text-left text-sm transition-colors",
                              active
                                ? "bg-accent text-accent-foreground"
                                : "hover:bg-accent hover:text-accent-foreground"
                            )}
                          >
                            <Search className="h-4 w-4 shrink-0 text-muted-foreground" aria-hidden="true" />
                            <span className="truncate">{item.label}</span>
                          </button>
                        </li>
                      );
                    })}
                  </ul>
                </div>
              </>
            ) : (
              <div className="space-y-2">
                {suggestQuery.isFetching && !data && (
                  <div className="flex items-center gap-2 px-2.5 py-2 text-xs text-muted-foreground">
                    <Loader2 className="h-3.5 w-3.5 animate-spin" aria-hidden="true" />
                    <span>Се вчитуваат предлози…</span>
                  </div>
                )}

                {mfrSlice.length > 0 && (
                  <div>
                    <p className="px-2 py-1 text-xs font-semibold text-muted-foreground">
                      Производители
                    </p>
                    <ul className="space-y-0.5">
                      {mfrSlice.map((item, localIdx) => {
                        if (item.kind !== "manufacturer") return null;
                        const idx = mfrStart + localIdx;
                        const active = activeIndex === idx;
                        return (
                          <li key={`mfr-${item.name}`} role="presentation">
                            <button
                              id={`${listboxId}-opt-${idx}`}
                              type="button"
                              role="option"
                              aria-selected={active}
                              onMouseDown={(e) => e.preventDefault()}
                              onClick={() => selectItem(item)}
                              className={cn(
                                "flex w-full cursor-pointer items-center justify-between gap-2 rounded-lg px-2 py-1.5 text-left text-sm transition-colors",
                                active
                                  ? "bg-accent text-accent-foreground"
                                  : "hover:bg-accent hover:text-accent-foreground"
                              )}
                            >
                              <span className="flex min-w-0 items-center gap-2">
                                {item.logo ? (
                                  <span className="flex h-6 w-6 shrink-0 items-center justify-center overflow-hidden rounded-md border border-border/60 bg-white p-0.5">
                                    <img
                                      src={item.logo}
                                      alt=""
                                      aria-hidden="true"
                                      loading="lazy"
                                      className="max-h-full max-w-full object-contain"
                                    />
                                  </span>
                                ) : (
                                  <Store className="h-4 w-4 shrink-0 text-primary" aria-hidden="true" />
                                )}
                                <span className="truncate font-medium">{item.displayName}</span>
                              </span>
                              <span className="shrink-0 rounded-full bg-muted px-2 py-0.5 text-[11px] font-medium tabular-nums text-muted-foreground">
                                {item.groups} {item.groups === 1 ? "производ" : "производи"}
                              </span>
                            </button>
                          </li>
                        );
                      })}
                    </ul>
                  </div>
                )}

                {catSlice.length > 0 && (
                  <div>
                    <p className="px-2 py-1 text-xs font-semibold text-muted-foreground">
                      Категории
                    </p>
                    <ul className="space-y-0.5">
                      {catSlice.map((item, localIdx) => {
                        if (item.kind !== "category") return null;
                        const idx = catStart + localIdx;
                        const active = activeIndex === idx;
                        return (
                          <li
                            key={`cat-${item.mainCategory}-${item.subCategory ?? "all"}`}
                            role="presentation"
                          >
                            <button
                              id={`${listboxId}-opt-${idx}`}
                              type="button"
                              role="option"
                              aria-selected={active}
                              onMouseDown={(e) => e.preventDefault()}
                              onClick={() => selectItem(item)}
                              className={cn(
                                "flex w-full cursor-pointer items-center gap-2 rounded-lg px-2 py-1.5 text-left text-sm transition-colors",
                                active
                                  ? "bg-accent text-accent-foreground"
                                  : "hover:bg-accent hover:text-accent-foreground"
                              )}
                            >
                              <Tag className="h-3.5 w-3.5 shrink-0 text-primary" aria-hidden="true" />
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
                            </button>
                          </li>
                        );
                      })}
                    </ul>
                  </div>
                )}

                {prodSlice.length > 0 && (
                  <div>
                    <p className="px-2 py-1 text-xs font-semibold text-muted-foreground">
                      Производи
                    </p>
                    <ul className="space-y-0.5">
                      {prodSlice.map((item, localIdx) => {
                        if (item.kind !== "product") return null;
                        const idx = prodStart + localIdx;
                        const active = activeIndex === idx;
                        return (
                          <li key={`prod-${item.groupId}`} role="presentation">
                            <button
                              id={`${listboxId}-opt-${idx}`}
                              type="button"
                              role="option"
                              aria-selected={active}
                              onMouseDown={(e) => e.preventDefault()}
                              onClick={() => selectItem(item)}
                              className={cn(
                                "flex w-full cursor-pointer items-center gap-2.5 rounded-lg px-2 py-1.5 text-left transition-colors",
                                active
                                  ? "bg-accent text-accent-foreground"
                                  : "hover:bg-accent hover:text-accent-foreground"
                              )}
                            >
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
                                      item.onSale ? "text-sale-soft-foreground" : "text-foreground"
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
                            </button>
                          </li>
                        );
                      })}
                    </ul>
                  </div>
                )}

                <div className="border-t border-border pt-1.5">
                  <button
                    id={`${listboxId}-opt-${searchAllIndex}`}
                    type="button"
                    role="option"
                    aria-selected={activeIndex === searchAllIndex}
                    onMouseDown={(e) => e.preventDefault()}
                    onClick={() => executeSearch(trimmed)}
                    className={cn(
                      "flex w-full cursor-pointer items-center justify-between gap-2 rounded-lg px-2.5 py-2 text-left text-sm font-semibold text-primary transition-colors",
                      activeIndex === searchAllIndex ? "bg-accent" : "hover:bg-accent"
                    )}
                  >
                    <span className="truncate">Прикажи ги сите резултати за „{trimmed}“</span>
                    <ArrowRight className="h-4 w-4 shrink-0" aria-hidden="true" />
                  </button>
                </div>
              </div>
            )}
          </div>
        )}
      </div>

      {showSubmitButton && (
        <button
          type="submit"
          className={cn(
            "inline-flex shrink-0 cursor-pointer items-center justify-center gap-2 bg-primary font-semibold text-primary-foreground transition-colors hover:bg-primary/90 focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring",
            isHero ? "h-12 rounded-xl px-6 text-sm" : "h-10 rounded-lg px-4 text-sm"
          )}
        >
          <span>{submitLabel}</span>
        </button>
      )}
    </form>
  );
};

export default SearchCombobox;
