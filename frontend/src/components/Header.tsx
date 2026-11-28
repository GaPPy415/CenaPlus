import { useEffect, useRef, useState } from "react";
import { Link, useLocation } from "react-router-dom";
import { ChevronDown } from "lucide-react";
import ThemeToggle from "@/components/ThemeToggle";
import CartSidebar from "@/components/CartSidebar";
import BrandLogo from "@/components/BrandLogo";
import SearchCombobox from "@/components/SearchCombobox";
import { AISLE_GROUPS, CATEGORY_META } from "@/lib/categoryMeta";
import { cn } from "@/lib/utils";

const Header = () => {
  const location = useLocation();
  const urlQuery = location.pathname === "/search" ? new URLSearchParams(location.search).get("q") ?? "" : "";
  const [searchValue, setSearchValue] = useState(urlQuery);
  const [menuOpen, setMenuOpen] = useState(false);
  const inputRef = useRef<HTMLInputElement>(null);
  const menuRef = useRef<HTMLDivElement>(null);

  useEffect(() => {
    setSearchValue(urlQuery);
  }, [urlQuery]);

  useEffect(() => {
    setMenuOpen(false);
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

  // Outside click / Escape closes the categories popover.
  useEffect(() => {
    const onDown = (e: MouseEvent) => {
      const t = e.target as Node;
      if (menuRef.current && !menuRef.current.contains(t)) setMenuOpen(false);
    };
    const onEsc = (e: KeyboardEvent) => {
      if (e.key === "Escape") {
        setMenuOpen(false);
      }
    };
    document.addEventListener("mousedown", onDown);
    document.addEventListener("keydown", onEsc);
    return () => {
      document.removeEventListener("mousedown", onDown);
      document.removeEventListener("keydown", onEsc);
    };
  }, []);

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
              onClick={() => setMenuOpen((o) => !o)}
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
          <Link
            to="/za-nas"
            className="inline-flex h-9 items-center rounded-md px-3 text-sm font-semibold transition-colors hover:bg-accent hover:text-accent-foreground focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring"
          >
            За проектот
          </Link>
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
