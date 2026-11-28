import { useCallback, useEffect, useRef, useState } from "react";
import { Link, useLocation, useNavigate } from "react-router-dom";
import { ChevronDown, Clock, Search, X } from "lucide-react";
import ThemeToggle from "@/components/ThemeToggle";
import CartSidebar from "@/components/CartSidebar";
import BrandLogo from "@/components/BrandLogo";
import { AISLE_GROUPS, CATEGORY_META } from "@/lib/categoryMeta";
import { cn } from "@/lib/utils";

const RECENT_KEY = "cenaplus_recent_searches";
const MAX_RECENT = 5;
const POPULAR = ["Млеко", "Кафе", "Масло", "Јајца"];

const readRecent = (): string[] => {
  try {
    const parsed: unknown = JSON.parse(localStorage.getItem(RECENT_KEY) || "[]");
    return Array.isArray(parsed) ? parsed.filter((v): v is string => typeof v === "string").slice(0, MAX_RECENT) : [];
  } catch {
    return [];
  }
};

const saveRecent = (q: string): string[] => {
  const next = [q, ...readRecent().filter((r) => r.toLowerCase() !== q.toLowerCase())].slice(0, MAX_RECENT);
  try {
    localStorage.setItem(RECENT_KEY, JSON.stringify(next));
  } catch {
    /* storage unavailable */
  }
  return next;
};

const Header = () => {
  const location = useLocation();
  const navigate = useNavigate();
  const urlQuery = location.pathname === "/search" ? new URLSearchParams(location.search).get("q") ?? "" : "";
  const [searchValue, setSearchValue] = useState(urlQuery);
  const [searchOpen, setSearchOpen] = useState(false);
  const [menuOpen, setMenuOpen] = useState(false);
  const [recent, setRecent] = useState<string[]>([]);
  const inputRef = useRef<HTMLInputElement>(null);
  const searchBoxRef = useRef<HTMLDivElement>(null);
  const menuRef = useRef<HTMLDivElement>(null);

  useEffect(() => {
    setSearchValue(urlQuery);
  }, [urlQuery]);

  useEffect(() => {
    setMenuOpen(false);
    setSearchOpen(false);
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

  // Outside click closes both popovers; Escape closes them too.
  useEffect(() => {
    const onDown = (e: MouseEvent) => {
      const t = e.target as Node;
      if (menuRef.current && !menuRef.current.contains(t)) setMenuOpen(false);
      if (searchBoxRef.current && !searchBoxRef.current.contains(t)) setSearchOpen(false);
    };
    const onEsc = (e: KeyboardEvent) => {
      if (e.key === "Escape") {
        setMenuOpen(false);
        setSearchOpen(false);
      }
    };
    document.addEventListener("mousedown", onDown);
    document.addEventListener("keydown", onEsc);
    return () => {
      document.removeEventListener("mousedown", onDown);
      document.removeEventListener("keydown", onEsc);
    };
  }, []);

  const runSearch = useCallback(
    (raw: string) => {
      const q = raw.trim();
      if (!q) return;
      setRecent(saveRecent(q));
      setSearchValue(q);
      setSearchOpen(false);
      inputRef.current?.blur();
      navigate(`/search?q=${encodeURIComponent(q)}`);
    },
    [navigate]
  );

  const handleSubmit = (e: React.FormEvent) => {
    e.preventDefault();
    runSearch(searchValue);
  };

  const openSearch = () => {
    setRecent(readRecent());
    setSearchOpen(true);
  };

  const showDropdown = searchOpen && searchValue.trim() === "";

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
          <form onSubmit={handleSubmit} role="search" className="min-w-0 flex-1 sm:max-w-sm">
            <div className="relative" ref={searchBoxRef}>
              <Search
                className="pointer-events-none absolute left-2.5 top-1/2 h-4 w-4 -translate-y-1/2 text-muted-foreground"
                aria-hidden="true"
              />
              <input
                ref={inputRef}
                type="text"
                value={searchValue}
                onChange={(e) => setSearchValue(e.target.value)}
                onFocus={openSearch}
                placeholder="Пребарај производи…"
                aria-label="Пребарај производи"
                autoComplete="off"
                className="h-9 w-full rounded-md border border-input bg-muted/60 pl-8 pr-8 text-sm text-foreground placeholder:text-muted-foreground focus:border-primary focus:bg-card focus:outline-none focus:ring-2 focus:ring-ring/30"
              />
              {searchValue && (
                <button
                  type="button"
                  aria-label="Исчисти пребарување"
                  onClick={() => {
                    setSearchValue("");
                    inputRef.current?.focus();
                    openSearch();
                  }}
                  className="absolute right-1 top-1/2 flex h-7 w-7 -translate-y-1/2 items-center justify-center rounded text-muted-foreground hover:text-foreground focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring"
                >
                  <X className="h-4 w-4" aria-hidden="true" />
                </button>
              )}
              {showDropdown && (
                <div className="absolute left-0 right-0 top-full z-10 mt-2 min-w-[14rem] rounded-xl border border-border bg-popover p-2 shadow-lg">
                  {recent.length > 0 && (
                    <div className="mb-1">
                      <p className="px-2 py-1 text-xs font-semibold text-muted-foreground">Неодамнешни пребарувања</p>
                      <ul>
                        {recent.map((r) => (
                          <li key={r}>
                            <button
                              type="button"
                              onClick={() => runSearch(r)}
                              className="flex w-full items-center gap-2 rounded-md px-2 py-1.5 text-left text-sm hover:bg-accent hover:text-accent-foreground"
                            >
                              <Clock className="h-4 w-4 text-muted-foreground" aria-hidden="true" />
                              {r}
                            </button>
                          </li>
                        ))}
                      </ul>
                    </div>
                  )}
                  <p className="px-2 py-1 text-xs font-semibold text-muted-foreground">Популарно</p>
                  <ul>
                    {POPULAR.map((p) => (
                      <li key={p}>
                        <button
                          type="button"
                          onClick={() => runSearch(p)}
                          className="flex w-full items-center gap-2 rounded-md px-2 py-1.5 text-left text-sm hover:bg-accent hover:text-accent-foreground"
                        >
                          <Search className="h-4 w-4 text-muted-foreground" aria-hidden="true" />
                          {p}
                        </button>
                      </li>
                    ))}
                  </ul>
                </div>
              )}
            </div>
          </form>
          <ThemeToggle />
          <CartSidebar />
        </div>
      </div>
    </header>
  );
};

export default Header;
