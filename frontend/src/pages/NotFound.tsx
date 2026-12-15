import { useState, type FormEvent } from "react";
import { ArrowLeft, Search } from "lucide-react";
import { Link, useNavigate } from "react-router-dom";
import { CATEGORIES } from "@/lib/categories";
import { categoryPath, useSeo } from "@/lib/seo";

const TOP_CATEGORIES = Object.keys(CATEGORIES).slice(0, 6);

const NotFound = () => {
  const navigate = useNavigate();
  const [query, setQuery] = useState("");

  useSeo({
    title: "404 — Страницата не е пронајдена | CenaPlus",
    description:
      "Бараната страница не постои. Пребарајте производ или разгледајте категории на CenaPlus.",
    canonicalPath: "/",
    robots: "noindex, follow",
  });

  const onSubmit = (e: FormEvent) => {
    e.preventDefault();
    const q = query.trim();
    if (q) navigate(`/search?q=${encodeURIComponent(q)}`);
  };

  return (
    <main className="container mx-auto max-w-2xl px-4 py-16 text-center">
      <p className="font-heading text-6xl font-bold text-primary">404</p>
      <h1 className="mt-3 font-heading text-2xl font-bold text-foreground">
        Страницата не е пронајдена
      </h1>
      <p className="mt-2 text-muted-foreground">
        Линкот можеби е погрешен или страницата е преместена. Пребарајте
        производ или изберете категорија.
      </p>

      <form
        onSubmit={onSubmit}
        role="search"
        className="mx-auto mt-8 flex max-w-md gap-2"
      >
        <label htmlFor="nf-search" className="sr-only">
          Пребарај производ
        </label>
        <input
          id="nf-search"
          type="search"
          value={query}
          onChange={(e) => setQuery(e.target.value)}
          placeholder="Пребарај производ"
          className="min-h-[44px] flex-1 rounded-lg border border-border bg-card px-3 text-sm text-foreground focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring"
        />
        <button
          type="submit"
          className="inline-flex min-h-[44px] items-center gap-2 rounded-lg bg-primary px-4 text-sm font-medium text-primary-foreground transition-colors hover:bg-primary/90 focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring"
        >
          <Search className="h-4 w-4" aria-hidden="true" /> Барај
        </button>
      </form>

      <h2 className="mt-10 font-heading text-lg font-semibold text-foreground">
        Популарни категории
      </h2>
      <ul className="mt-4 flex flex-wrap justify-center gap-2">
        {TOP_CATEGORIES.map((c) => (
          <li key={c}>
            <Link
              to={categoryPath(c)}
              className="inline-flex min-h-[44px] items-center rounded-full border border-border bg-card px-4 text-sm text-foreground transition-colors hover:bg-accent focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring"
            >
              {c}
            </Link>
          </li>
        ))}
      </ul>

      <Link
        to="/"
        className="mt-10 inline-flex min-h-[44px] items-center gap-2 text-sm font-medium text-primary hover:underline focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring"
      >
        <ArrowLeft className="h-4 w-4" aria-hidden="true" /> Кон почетна
      </Link>
    </main>
  );
};

export default NotFound;
