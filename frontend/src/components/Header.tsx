import { useEffect, useRef, useState } from "react";
import { useQuery } from "@tanstack/react-query";
import { Link, useLocation } from "react-router-dom";
import { ArrowRight, ChevronDown, Home, Menu, Store } from "lucide-react";
import ThemeToggle from "@/components/ThemeToggle";
import CartSidebar from "@/components/CartSidebar";
import BrandLogo, { BrandAvatar } from "@/components/BrandLogo";
import SearchCombobox from "@/components/SearchCombobox";
import {
  Sheet,
  SheetContent,
  SheetHeader,
  SheetTitle,
  SheetTrigger,
} from "@/components/ui/sheet";
import { fetchManufacturers } from "@/lib/api";
import { AISLE_GROUPS, CATEGORY_META } from "@/lib/categoryMeta";
import { cn } from "@/lib/utils";

const TOP_MANUFACTURERS_LIMIT = 18;
const navBtnClass =
  "inline-flex h-9 items-center gap-1 rounded-md px-3 text-sm font-semibold transition-colors hover:bg-accent hover:text-accent-foreground focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring";

const Header = () => {
  const location = useLocation();
  const urlQuery =
    location.pathname === "/search"
      ? (new URLSearchParams(location.search).get("q") ?? "")
      : "";
  const [searchValue, setSearchValue] = useState(urlQuery);
  const [openMenu, setOpenMenu] = useState<
    "categories" | "manufacturers" | null
  >(null);
  const [mobileNavOpen, setMobileNavOpen] = useState(false);
  const inputRef = useRef<HTMLInputElement>(null);
  const navRef = useRef<HTMLElement>(null);
  const mfrMenuOpen = openMenu === "manufacturers";
  const catMenuOpen = openMenu === "categories";

  const { data: topManufacturers, isLoading: topMfrLoading } = useQuery({
    queryKey: ["top-manufacturers", TOP_MANUFACTURERS_LIMIT],
    queryFn: () =>
      fetchManufacturers({
        sort: "products",
        page: 1,
        perPage: TOP_MANUFACTURERS_LIMIT,
      }),
    enabled: mfrMenuOpen,
    staleTime: 10 * 60 * 1000,
  });

  useEffect(() => {
    setSearchValue(urlQuery);
  }, [urlQuery]);
  useEffect(() => {
    setOpenMenu(null);
    setMobileNavOpen(false);
  }, [location.pathname, location.search]);

  useEffect(() => {
    const onKey = (e: KeyboardEvent) => {
      if (e.key === "Escape") return setOpenMenu(null);
      if (e.key !== "/" || e.ctrlKey || e.metaKey || e.altKey) return;
      const el = e.target as HTMLElement | null;
      if (
        el &&
        (el.tagName === "INPUT" ||
          el.tagName === "TEXTAREA" ||
          el.tagName === "SELECT" ||
          el.isContentEditable)
      )
        return;
      e.preventDefault();
      inputRef.current?.focus();
    };
    const onDown = (e: MouseEvent) => {
      if (navRef.current && !navRef.current.contains(e.target as Node))
        setOpenMenu(null);
    };
    window.addEventListener("keydown", onKey);
    document.addEventListener("mousedown", onDown);
    return () => {
      window.removeEventListener("keydown", onKey);
      document.removeEventListener("mousedown", onDown);
    };
  }, []);

  const isManufacturersPage =
    location.pathname === "/manufacturers" ||
    location.pathname === "/manufacturer";

  return (
    <header className="sticky top-0 z-50 border-b border-border bg-card/90 backdrop-blur-md">
      <div className="mx-auto flex w-full max-w-[1600px] items-center gap-2 px-3 py-2.5 sm:gap-4 sm:px-6 sm:py-3 xl:px-8">
        <Sheet open={mobileNavOpen} onOpenChange={setMobileNavOpen}>
          <SheetTrigger asChild>
            <button
              type="button"
              className="inline-flex h-9 w-9 shrink-0 items-center justify-center rounded-md text-foreground transition-colors hover:bg-accent hover:text-accent-foreground focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring sm:h-10 sm:w-10 md:hidden"
              aria-label="Отвори мени"
            >
              <Menu className="h-5 w-5" aria-hidden="true" />
            </button>
          </SheetTrigger>
          <SheetContent
            side="left"
            className="flex w-[85vw] max-w-xs flex-col p-0"
          >
            <SheetHeader className="border-b border-border px-4 py-3.5 text-left">
              <SheetTitle className="flex items-center">
                <Link
                  to="/"
                  onClick={() => setMobileNavOpen(false)}
                  className="rounded-sm focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring"
                >
                  <BrandLogo />
                </Link>
              </SheetTitle>
            </SheetHeader>
            <nav
              aria-label="Мобилна навигација"
              className="flex-1 overflow-y-auto px-3 py-4"
            >
              <div className="space-y-1 border-b border-border pb-4">
                <Link
                  to="/"
                  onClick={() => setMobileNavOpen(false)}
                  className={cn(
                    "flex items-center gap-2.5 rounded-lg px-3 py-2 text-sm font-semibold transition-colors hover:bg-accent hover:text-accent-foreground focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring",
                    location.pathname === "/" &&
                      !location.search &&
                      "bg-accent text-accent-foreground",
                  )}
                >
                  <Home
                    className="h-4 w-4 shrink-0 text-muted-foreground"
                    aria-hidden="true"
                  />
                  <span>Почетна</span>
                </Link>
                <Link
                  to="/manufacturers"
                  onClick={() => setMobileNavOpen(false)}
                  className={cn(
                    "flex items-center gap-2.5 rounded-lg px-3 py-2 text-sm font-semibold transition-colors hover:bg-accent hover:text-accent-foreground focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring",
                    isManufacturersPage && "bg-accent text-primary",
                  )}
                >
                  <Store
                    className="h-4 w-4 shrink-0 text-muted-foreground"
                    aria-hidden="true"
                  />
                  <span>Производители</span>
                </Link>
              </div>
              <div className="mt-4 space-y-5">
                {AISLE_GROUPS.map((group) => (
                  <section
                    key={group.id}
                    aria-labelledby={`mobile-aisle-${group.id}`}
                  >
                    <h2
                      id={`mobile-aisle-${group.id}`}
                      className="mb-1.5 px-3 font-heading text-xs font-bold uppercase tracking-wider text-muted-foreground"
                    >
                      {group.label}
                    </h2>
                    <ul className="space-y-0.5">
                      {group.categories.map((name) => {
                        const Icon = CATEGORY_META[name]?.icon;
                        return (
                          <li key={name}>
                            <Link
                              to={`/?category=${encodeURIComponent(name)}`}
                              onClick={() => setMobileNavOpen(false)}
                              className="flex items-center gap-2.5 rounded-lg px-3 py-2 text-sm text-foreground transition-colors hover:bg-accent hover:text-accent-foreground focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring"
                            >
                              {Icon && (
                                <Icon
                                  className="h-4 w-4 shrink-0 text-muted-foreground"
                                  aria-hidden="true"
                                />
                              )}
                              <span className="truncate">{name}</span>
                            </Link>
                          </li>
                        );
                      })}
                    </ul>
                  </section>
                ))}
              </div>
            </nav>
          </SheetContent>
        </Sheet>

        <Link
          to="/"
          aria-label="CenaPlus — почетна"
          className="flex-shrink-0 rounded-sm focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring"
        >
          <BrandLogo className="[&>span]:max-sm:sr-only" />
        </Link>

        <nav
          ref={navRef}
          className="hidden items-center gap-1 md:flex"
          aria-label="Главна навигација"
        >
          <div className="relative">
            <button
              type="button"
              aria-expanded={catMenuOpen}
              aria-controls="categories-menu"
              onClick={() =>
                setOpenMenu((m) => (m === "categories" ? null : "categories"))
              }
              className={navBtnClass}
            >
              Категории
              <ChevronDown
                className={cn(
                  "h-4 w-4 transition-transform",
                  catMenuOpen && "rotate-180",
                )}
                aria-hidden="true"
              />
            </button>
            {catMenuOpen && (
              <div
                id="categories-menu"
                className="absolute left-0 top-full mt-2 grid w-[44rem] max-w-[90vw] grid-cols-2 gap-x-8 gap-y-5 rounded-xl border border-border bg-popover p-5 shadow-lg"
              >
                {AISLE_GROUPS.map((group) => (
                  <section key={group.id} aria-labelledby={`aisle-${group.id}`}>
                    <h2
                      id={`aisle-${group.id}`}
                      className="mb-2 font-heading text-sm font-bold"
                    >
                      {group.label}
                    </h2>
                    <ul className="space-y-0.5">
                      {group.categories.map((name) => {
                        const Icon = CATEGORY_META[name]?.icon;
                        return (
                          <li key={name}>
                            <Link
                              to={`/?category=${encodeURIComponent(name)}`}
                              className="flex items-center gap-2 rounded-md px-2 py-1.5 text-sm text-muted-foreground transition-colors hover:bg-accent hover:text-accent-foreground focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring"
                            >
                              {Icon && (
                                <Icon
                                  className="h-4 w-4 shrink-0"
                                  aria-hidden="true"
                                />
                              )}
                              {name}
                            </Link>
                          </li>
                        );
                      })}
                    </ul>
                  </section>
                ))}
              </div>
            )}
          </div>

          <div className="relative">
            <button
              type="button"
              aria-expanded={mfrMenuOpen}
              aria-controls="manufacturers-menu"
              onClick={() =>
                setOpenMenu((m) =>
                  m === "manufacturers" ? null : "manufacturers",
                )
              }
              className={cn(navBtnClass, isManufacturersPage && "text-primary")}
            >
              Производители
              <ChevronDown
                className={cn(
                  "h-4 w-4 transition-transform",
                  mfrMenuOpen && "rotate-180",
                )}
                aria-hidden="true"
              />
            </button>
            {mfrMenuOpen && (
              <div
                id="manufacturers-menu"
                className="absolute left-0 top-full mt-2 w-[38rem] max-w-[90vw] rounded-xl border border-border bg-popover p-5 shadow-lg"
              >
                <div className="mb-3 flex items-center justify-between gap-2">
                  <h2 className="font-heading text-sm font-bold">
                    Најголеми производители
                  </h2>
                  <Link
                    to="/manufacturers"
                    onClick={() => setOpenMenu(null)}
                    className="inline-flex items-center gap-1 rounded-md px-2 py-1 text-xs font-semibold text-primary transition-colors hover:bg-accent focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring"
                  >
                    {topManufacturers?.total
                      ? `Сите ${topManufacturers.total.toLocaleString("mk-MK")}`
                      : "Сите производители"}
                    <ArrowRight className="h-3.5 w-3.5" aria-hidden="true" />
                  </Link>
                </div>
                {topMfrLoading && !topManufacturers ? (
                  <div className="grid grid-cols-3 gap-2">
                    {Array.from({ length: 12 }).map((_, i) => (
                      <div
                        key={i}
                        className="h-10 animate-pulse rounded-lg bg-muted"
                      />
                    ))}
                  </div>
                ) : (
                  <ul className="grid grid-cols-3 gap-1.5">
                    {(topManufacturers?.data ?? []).map((brand) => (
                      <li key={brand.name}>
                        <Link
                          to={`/manufacturer?manufacturer_name=${encodeURIComponent(brand.name)}`}
                          onClick={() => setOpenMenu(null)}
                          className="group/mfr flex items-center gap-2 rounded-lg px-2 py-1.5 text-sm transition-colors hover:bg-accent hover:text-accent-foreground focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring"
                        >
                          <BrandAvatar
                            logo={brand.logo}
                            name={brand.display_name}
                            size="sm"
                            decorative
                          />
                          <span className="min-w-0 flex-1 truncate font-medium text-foreground group-hover/mfr:text-accent-foreground">
                            {brand.display_name}
                          </span>
                          <span className="shrink-0 text-[11px] tabular-nums text-muted-foreground">
                            {brand.groups}
                          </span>
                        </Link>
                      </li>
                    ))}
                  </ul>
                )}
                <div className="mt-4 border-t border-border pt-3">
                  <Link
                    to="/manufacturers"
                    onClick={() => setOpenMenu(null)}
                    className="flex w-full items-center justify-center gap-1.5 rounded-lg bg-muted/70 px-3 py-2 text-xs font-semibold text-foreground transition-colors hover:bg-accent hover:text-accent-foreground focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring"
                  >
                    Прикажи ги сите производители
                    <ArrowRight className="h-3.5 w-3.5" aria-hidden="true" />
                  </Link>
                </div>
              </div>
            )}
          </div>
        </nav>

        <div className="ml-auto flex min-w-0 flex-1 items-center justify-end gap-1 sm:gap-2">
          <SearchCombobox
            value={searchValue}
            onValueChange={setSearchValue}
            variant="header"
            inputRef={inputRef}
            placeholder="Пребарај производи, брендови…"
            ariaLabel="Пребарај производи"
            className="sm:max-w-sm"
          />
          <ThemeToggle />
          <CartSidebar />
        </div>
      </div>
    </header>
  );
};

export default Header;
