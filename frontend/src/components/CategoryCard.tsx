import { Link } from "react-router-dom";
import { ChevronRight, Package } from "lucide-react";
import { CATEGORY_META } from "@/lib/categoryMeta";
import { categoryPath } from "@/lib/seo";
import { cn } from "@/lib/utils";

interface CategoryCardProps {
  category: string;
  subcategories: string[];
}

const DEFAULT_TINT = "bg-slate-200 text-slate-700 dark:bg-slate-500/20 dark:text-slate-300";

export const CategoryCard = ({ category, subcategories }: CategoryCardProps) => {
  const meta = CATEGORY_META[category];
  const Icon = meta?.icon ?? Package;
  const tint = meta?.tint ?? DEFAULT_TINT;
  const visibleSubs = subcategories.slice(0, 3);
  const remainingCount = Math.max(0, subcategories.length - visibleSubs.length);
  const mainHref = categoryPath(category);

  return (
    <article className="category-card cursor-default flex flex-col justify-between gap-3.5 p-4 sm:p-5">
      <Link
        to={mainHref}
        className="group/cat flex items-start gap-3 rounded-lg focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring"
      >
        <span
          className={cn(
            "flex h-10 w-10 shrink-0 items-center justify-center rounded-lg",
            tint
          )}
          aria-hidden="true"
        >
          <Icon className="h-5 w-5" />
        </span>

        <div className="min-w-0 flex-1">
          <h3 className="font-heading text-[15px] font-bold leading-snug text-card-foreground transition-colors group-hover/cat:text-primary">
            {category}
          </h3>
          <span className="mt-1 inline-flex items-center rounded-md bg-muted px-2 py-0.5 text-[11px] font-medium tabular-nums text-muted-foreground">
            {subcategories.length === 1
              ? "1 подкатегорија"
              : `${subcategories.length} подкатегории`}
          </span>
        </div>

        <ChevronRight
          className="mt-1 h-4 w-4 shrink-0 text-muted-foreground/70 transition-transform duration-150 group-hover/cat:translate-x-0.5 group-hover/cat:text-primary"
          aria-hidden="true"
        />
      </Link>

      {visibleSubs.length > 0 && (
        <div className="flex flex-wrap items-center gap-1.5 border-t border-border/70 pt-3">
          {visibleSubs.map((sub) => (
            <Link
              key={sub}
              to={categoryPath(category, sub)}
              className="inline-flex max-w-full items-center rounded-md border border-border/80 bg-background/70 px-2.5 py-1 text-xs font-medium text-foreground/85 transition-colors hover:border-primary/40 hover:bg-accent hover:text-accent-foreground focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring"
            >
              <span className="truncate">{sub}</span>
            </Link>
          ))}

          {remainingCount > 0 && (
            <Link
              to={mainHref}
              className="inline-flex items-center rounded-md px-2 py-1 text-xs font-semibold tabular-nums text-primary transition-colors hover:bg-accent focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring"
            >
              +{remainingCount} уште
            </Link>
          )}
        </div>
      )}
    </article>
  );
};
