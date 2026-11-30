import { useEffect, useRef, useState } from "react";
import { useQuery } from "@tanstack/react-query";
import { Link, useLocation } from "react-router-dom";
import { ArrowRight, ChevronDown } from "lucide-react";
import ThemeToggle from "@/components/ThemeToggle";
import CartSidebar from "@/components/CartSidebar";
import BrandLogo from "@/components/BrandLogo";
import SearchCombobox from "@/components/SearchCombobox";
import { fetchManufacturers, type ManufacturerSummary } from "@/lib/api";
import { AISLE_GROUPS, CATEGORY_META } from "@/lib/categoryMeta";
import { cn } from "@/lib/utils";

const TOP_MANUFACTURERS_LIMIT = 18;

const getBrandMonogram = (label: string) => {
  const cleaned = label.trim();
  if (!cleaned) return "ПР";
  return Array.from(cleaned).slice(0, 2).join("").toLocaleUpperCase("mk-MK");
};

const DropdownBrandAvatar = ({ brand }: { brand: ManufacturerSummary }) => {
  const [failed, setFailed] = useState(false);

  if (brand.logo && !failed) {
    return (
      <span className="flex h-7 w-7 shrink-0 items-center justify-center overflow-hidden rounded-md border border-border bg-white p-0.5">
        <img
          src={brand.logo}
          alt=""
          loading="lazy"
          onError={() => setFailed(true)}
          className="max-h-full max-w-full object-contain"
        />
      </span>
    );
  }

  return (
    <span
      aria-hidden="true"
      className="flex h-7 w-7 shrink-0 items-center justify-center rounded-md border border-primary/20 bg-accent font-heading text-[11px] font-bold text-accent-foreground"
    >
      {getBrandMonogram(brand.display_name)}
    </span>
  );
};

const Header = () => {
  const location = useLocation();
  const urlQuery = location.pathname === "/search" ? new URLSearchParams(location.search).get("q") ?? "" : "";
  const [searchValue, setSearchValue] = useState(urlQuery);
  const [menuOpen, setMenuOpen] = useState(false);
  const [mfrMenuOpen, setMfrMenuOpen] = useState(false);
  const inputRef = useRef<HTMLInputElement>(null);
  const menuRef = useRef<HTMLDivElement>(null);
  const mfrMenuRef = useRef<HTMLDivElement>(null);

  const { data: topManufacturers, isLoading: topManufacturersLoading } = useQuery({
    queryKey: ["top-manufacturers", TOP_MANUFACTURERS_LIMIT],
    queryFn: () => fetchManufacturers({ sort: "products", page: 1, perPage: TOP_MANUFACTURERS_LIMIT }),
    enabled: mfrMenuOpen,
    staleTime: 10 * 60 * 1000,
  });

  useEffect(() => {
    setSearchValue(urlQuery);
  }, [urlQuery]);

  useEffect(() => {
    setMenuOpen(false);
    setMfrMenuOpen(false);
  }, [location.pathname, location.search]);

  // "/" focuses search unless the user is already typing somewhere.
  useEffect(() => {
    const onKey = (e: KeyboardEvent) => {
      if (e.key !== "/" || e.ctrlKey || e.metaKey || e.altKey) return;
      const el = e.target as HTMLElement | null;
      if (el && (el.tagName === "INPUT" || el.tagName === "TEXTAREA" || el.tagName === "SELECT" || el.isContentEditable)) return;
      e.preventDefault();
      inputRef.current?.focus();
    };
    window.addEventListener("keydown", onKey);
    return () => window.removeEventListener("keydown", onKey);
  }, []);

  // Outside click / Escape closes nav popovers.
  useEffect(() => {
    const onDown = (e: MouseEvent) => {
      const t = e.target as Node;
      if (menuRef.current && !menuRef.current.contains(t)) setMenuOpen(false);
      if (mfrMenuRef.current && !mfrMenuRef.current.contains(t)) setMfrMenuOpen(false);
    };
    const onEsc = (e: KeyboardEvent) => {
      if (e.key === "Escape") {
        setMenuOpen(false);
        setMfrMenuOpen(false);
      }
    };
    document.addEventListener("mousedown", onDown);
    document.addEventListener("keydown", onEsc);
    return () => {
      document.removeEventListener("mousedown", onDown);
      document.removeEventListener("keydown", onEsc);
    };
  }, []);

  const isManufacturersPage =
    location.pathname === "/manufacturers" || location.pathname === "/manufacturer";

  return (
    <header className="sticky top-0 z-50 border-b border-border bg-card/90 backdrop-blur-md">
      <div className="container mx-auto flex max-w-6xl items-center gap-2 px-3 py-3 sm:gap-4 sm:px-4">
        <Link
          to="/"
          aria-label="CenaPlus — почетна"
          className="flex-shrink-0 rounded-sm focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring"
        >
          <BrandLogo className="[&>span]:max-sm:sr-only" />
        </Link>

        <nav className="hidden items-center gap-1 md:flex" aria-label="Главна навигација">
          <div className="relative" ref={menuRef}>
            <button
              type="button"
              aria-expanded={menuOpen}
              aria-controls="categories-menu"
              onClick={() => {
                setMfrMenuOpen(false);
                setMenuOpen((o) => !o);
              }}
              className="inline-flex h-9 items-center gap-1 rounded-md px-3 text-sm font-semibold transition-colors hover:bg-accent hover:text-accent-foreground focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring"
            >
              Категории
              <ChevronDown className={cn("h-4 w-4 transition-transform", menuOpen && "rotate-180")} aria-hidden="true" />
            </button>
            {menuOpen && (
              <div
                id="categories-menu"
                className="absolute left-0 top-full mt-2 grid w-[44rem] max-w-[90vw] grid-cols-2 gap-x-8 gap-y-5 rounded-xl border border-border bg-popover p-5 shadow-lg"
              >
                {AISLE_GROUPS.map((group) => (
                  <section key={group.id} aria-labelledby={`aisle-${group.id}`}>
                    <h2 id={`aisle-${group.id}`} className="mb-2 font-heading text-sm font-bold">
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
                              {Icon && <Icon className="h-4 w-4 shrink-0" aria-hidden="true" />}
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

          <div className="relative" ref={mfrMenuRef}>
            <button
              type="button"
              aria-expanded={mfrMenuOpen}
              aria-controls="manufacturers-menu"
              onClick={() => {
                setMenuOpen(false);
                setMfrMenuOpen((o) => !o);
              }}
              className={cn(
                "inline-flex h-9 items-center gap-1 rounded-md px-3 text-sm font-semibold transition-colors hover:bg-accent hover:text-accent-foreground focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring",
                isManufacturersPage && "text-primary"
              )}
            >
              Производители
              <ChevronDown
                className={cn("h-4 w-4 transition-transform", mfrMenuOpen && "rotate-180")}
                aria-hidden="true"
              />
            </button>

            {mfrMenuOpen && (
              <div
                id="manufacturers-menu"
                className="absolute left-0 top-full mt-2 w-[38rem] max-w-[90vw] rounded-xl border border-border bg-popover p-5 shadow-lg"
              >
                <div className="mb-3 flex items-center justify-between gap-2">
                  <h2 className="font-heading text-sm font-bold">Најголеми производители</h2>
                  <Link
                    to="/manufacturers"
                    onClick={() => setMfrMenuOpen(false)}
                    className="inline-flex items-center gap-1 rounded-md px-2 py-1 text-xs font-semibold text-primary transition-colors hover:bg-accent focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring"
                  >
                    {topManufacturers?.total
                      ? `Сите ${topManufacturers.total.toLocaleString("mk-MK")}`
                      : "Сите производители"}
                    <ArrowRight className="h-3.5 w-3.5" aria-hidden="true" />
                  </Link>
                </div>

                {topManufacturersLoading && !topManufacturers ? (
                  <div className="grid grid-cols-3 gap-2">
                    {Array.from({ length: 12 }).map((_, i) => (
                      <div key={i} className="h-10 animate-pulse rounded-lg bg-muted" />
                    ))}
                  </div>
                ) : (
                  <ul className="grid grid-cols-3 gap-1.5">
                    {(topManufacturers?.data ?? []).map((brand) => (
                      <li key={brand.name}>
                        <Link
                          to={`/manufacturer?manufacturer_name=${encodeURIComponent(brand.name)}`}
                          onClick={() => setMfrMenuOpen(false)}
                          className="group/mfr flex items-center gap-2 rounded-lg px-2 py-1.5 text-sm transition-colors hover:bg-accent hover:text-accent-foreground focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring"
                        >
                          <DropdownBrandAvatar brand={brand} />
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
                    onClick={() => setMfrMenuOpen(false)}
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
