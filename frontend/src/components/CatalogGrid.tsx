import { useRef } from "react";
import { AlertCircle, PackageSearch, RefreshCw } from "lucide-react";
import type { GroupedProduct } from "@/lib/api";
import ProductCard from "@/components/ProductCard";
import Pagination from "@/components/Pagination";

interface CatalogGridProps {
  items: GroupedProduct[] | undefined;
  isLoading: boolean;
  isError: boolean;
  isPlaceholderData: boolean;
  filterKey: string;
  page: number;
  totalPages: number;
  onPageChange: (next: number) => void;
  showCategory?: boolean;
  emptyMessage: string;
  onResetFilters?: () => void;
  errorTitle?: string;
  errorDescription?: string;
  onRetry?: () => void;
  className?: string;
}

const ProductCardSkeleton = () => (
  <div
    aria-hidden="true"
    className="flex flex-col overflow-hidden rounded-xl border border-border bg-card shadow-sm"
  >
    {/* Image stage placeholder */}
    <div className="flex h-44 items-center justify-center border-b border-border/70 bg-muted/35 p-4">
      <div className="h-24 w-24 animate-pulse rounded-lg bg-muted motion-reduce:animate-none" />
    </div>

    {/* Title + summary pills */}
    <div className="space-y-2 px-4 pb-3 pt-3.5">
      <div className="h-4 w-5/6 animate-pulse rounded bg-muted motion-reduce:animate-none" />
      <div className="h-4 w-2/3 animate-pulse rounded bg-muted motion-reduce:animate-none" />
      <div className="flex items-center gap-1.5 pt-1">
        <div className="h-5 w-20 animate-pulse rounded-md bg-muted motion-reduce:animate-none" />
        <div className="h-5 w-16 animate-pulse rounded-md bg-muted/80 motion-reduce:animate-none" />
      </div>
    </div>

    {/* 3 market price row placeholders */}
    <div className="mt-auto divide-y divide-border/70 border-t border-border/80">
      {Array.from({ length: 3 }).map((_, rowIdx) => (
        <div key={rowIdx} className="flex items-center justify-between gap-2 px-3 py-2.5">
          <div className="flex items-center gap-2">
            <div className="h-2.5 w-2.5 animate-pulse rounded-full bg-muted motion-reduce:animate-none" />
            <div className="h-3.5 w-20 animate-pulse rounded bg-muted motion-reduce:animate-none" />
          </div>
          <div className="flex items-center gap-2">
            <div className="h-4 w-14 animate-pulse rounded bg-muted motion-reduce:animate-none" />
            <div className="h-7 w-9 animate-pulse rounded-lg bg-muted/80 motion-reduce:animate-none" />
          </div>
        </div>
      ))}
    </div>

    {/* Footer bar */}
    <div className="flex justify-center border-t border-border px-3 py-2.5">
      <div className="h-3.5 w-24 animate-pulse rounded bg-muted/80 motion-reduce:animate-none" />
    </div>
  </div>
);

const CatalogGrid = ({
  items,
  isLoading,
  isError,
  isPlaceholderData,
  filterKey,
  page,
  totalPages,
  onPageChange,
  showCategory = false,
  emptyMessage,
  onResetFilters,
  errorTitle = "Грешка при вчитување",
  errorDescription = "Проверете дали API серверот е активен",
  onRetry,
  className = "",
}: CatalogGridProps) => {
  const renderedFilterKeyRef = useRef(filterKey);
  if (!isPlaceholderData && items !== undefined) {
    renderedFilterKeyRef.current = filterKey;
  }
  const gridTransitionKey = renderedFilterKeyRef.current;

  if (isLoading && items === undefined) {
    return (
      <div
        className={`grid grid-cols-1 items-start gap-4 sm:grid-cols-2 xl:grid-cols-3 2xl:grid-cols-4 ${className}`}
        aria-busy="true"
      >
        <span className="sr-only">Се вчитуваат производите…</span>
        {Array.from({ length: 8 }).map((_, index) => (
          <ProductCardSkeleton key={index} />
        ))}
      </div>
    );
  }

  if (isError && items === undefined) {
    return (
      <div
        role="alert"
        className={`mx-auto max-w-lg rounded-xl border border-destructive/25 bg-card p-8 text-center shadow-sm ${className}`}
      >
        <div className="mx-auto mb-3 flex h-11 w-11 items-center justify-center rounded-xl bg-destructive/10 text-destructive">
          <AlertCircle className="h-5 w-5" aria-hidden="true" />
        </div>
        <h2 className="font-heading text-lg font-bold text-foreground">{errorTitle}</h2>
        <p className="mt-1.5 text-sm text-muted-foreground">{errorDescription}</p>
        {onRetry && (
          <button
            type="button"
            onClick={onRetry}
            className="mt-5 inline-flex min-h-[42px] cursor-pointer items-center gap-2 rounded-lg bg-primary px-4 text-sm font-semibold text-primary-foreground transition-colors hover:bg-primary/90 focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring"
          >
            <RefreshCw className="h-4 w-4" aria-hidden="true" />
            <span>Обиди се повторно</span>
          </button>
        )}
      </div>
    );
  }

  if (items === undefined) return null;

  return (
    <>
      {items.length === 0 ? (
        <div
          className={`rounded-xl border border-border bg-card p-8 text-center shadow-sm ${className}`}
        >
          <div className="mx-auto mb-3 flex h-11 w-11 items-center justify-center rounded-xl bg-muted text-muted-foreground">
            <PackageSearch className="h-5 w-5" aria-hidden="true" />
          </div>
          <p className="font-heading text-base font-bold text-foreground">Нема пронајдени производи</p>
          <p className="mt-1 text-sm text-muted-foreground">{emptyMessage}</p>
          {onResetFilters && (
            <button
              type="button"
              onClick={onResetFilters}
              className="mt-4 inline-flex min-h-[40px] cursor-pointer items-center rounded-lg border border-primary/35 bg-accent px-4 py-2 text-sm font-semibold text-accent-foreground transition-colors hover:bg-primary hover:text-primary-foreground focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring"
            >
              Прикажи ги сите производи
            </button>
          )}
        </div>
      ) : (
        <div
          key={gridTransitionKey}
          aria-busy={isPlaceholderData}
          className={`grid grid-cols-1 items-start gap-4 transition-opacity duration-150 motion-reduce:transition-none sm:grid-cols-2 xl:grid-cols-3 2xl:grid-cols-4 ${
            isPlaceholderData ? "opacity-65" : "opacity-100"
          } ${className}`}
        >
          {items.map((group) => (
            <ProductCard key={group.group_id} group={group} showCategory={showCategory} />
          ))}
        </div>
      )}

      <Pagination page={page} totalPages={totalPages} onPageChange={onPageChange} />
    </>
  );
};

export default CatalogGrid;
