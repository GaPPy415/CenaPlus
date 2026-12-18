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
  view?: "grid" | "list";
  emptyMessage: string;
  onResetFilters?: () => void;
  errorTitle?: string;
  errorDescription?: string;
  onRetry?: () => void;
  className?: string;
}

const ProductCardSkeleton = ({
  view = "grid",
}: {
  view?: "grid" | "list";
}) => {
  if (view === "list") {
    return (
      <div
        aria-hidden="true"
        className="flex items-stretch gap-3 rounded-xl border border-border bg-card p-2.5 shadow-sm sm:gap-4 sm:p-3.5"
      >
        <div className="flex h-20 w-20 shrink-0 items-center justify-center rounded-lg border border-border/70 bg-muted/35 p-1.5 sm:h-24 sm:w-24">
          <div className="h-12 w-12 animate-pulse rounded-md bg-muted motion-reduce:animate-none" />
        </div>
        <div className="flex min-w-0 flex-1 flex-col justify-between gap-2 sm:flex-row sm:items-center sm:gap-4">
          <div className="flex min-w-0 flex-1 flex-col justify-between gap-2">
            <div className="space-y-1.5">
              <div className="h-4 w-4/5 animate-pulse rounded bg-muted motion-reduce:animate-none" />
              <div className="h-4 w-3/5 animate-pulse rounded bg-muted motion-reduce:animate-none" />
            </div>
            <div className="flex items-center gap-2">
              <div className="h-2 w-2 animate-pulse rounded-full bg-muted motion-reduce:animate-none" />
              <div className="h-3 w-20 animate-pulse rounded bg-muted motion-reduce:animate-none" />
              <div className="h-3 w-16 animate-pulse rounded bg-muted/80 motion-reduce:animate-none" />
            </div>
          </div>
          <div className="flex items-center justify-between gap-2 sm:shrink-0 sm:flex-col sm:items-end sm:justify-between sm:self-stretch">
            <div className="h-5 w-24 animate-pulse rounded bg-muted motion-reduce:animate-none" />
            <div className="h-9 w-24 animate-pulse rounded-lg bg-muted/80 motion-reduce:animate-none" />
          </div>
        </div>
      </div>
    );
  }

  return (
    <div
      aria-hidden="true"
      className="flex h-full flex-col overflow-hidden rounded-xl border border-border bg-card shadow-sm"
    >
      <div className="flex aspect-square w-full items-center justify-center border-b border-border/70 bg-muted/35 p-3">
        <div className="h-20 w-20 animate-pulse rounded-lg bg-muted motion-reduce:animate-none" />
      </div>
      <div className="flex flex-1 flex-col p-2.5 sm:p-3">
        <div className="space-y-1.5">
          <div className="h-3.5 w-5/6 animate-pulse rounded bg-muted motion-reduce:animate-none" />
          <div className="h-3.5 w-2/3 animate-pulse rounded bg-muted motion-reduce:animate-none" />
        </div>
        <div className="mt-2.5 space-y-1">
          <div className="h-5 w-24 animate-pulse rounded bg-muted motion-reduce:animate-none" />
          <div className="h-3 w-16 animate-pulse rounded bg-muted/75 motion-reduce:animate-none" />
        </div>
        <div className="mt-2 flex items-center justify-between gap-1.5">
          <div className="flex items-center gap-1.5">
            <div className="h-2 w-2 animate-pulse rounded-full bg-muted motion-reduce:animate-none" />
            <div className="h-3 w-16 animate-pulse rounded bg-muted motion-reduce:animate-none" />
          </div>
          <div className="h-4 w-12 animate-pulse rounded-md bg-muted/80 motion-reduce:animate-none" />
        </div>
        <div className="mt-auto pt-2.5">
          <div className="h-9 w-full animate-pulse rounded-lg bg-muted/80 motion-reduce:animate-none" />
        </div>
      </div>
    </div>
  );
};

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
  view = "grid",
  emptyMessage,
  onResetFilters,
  errorTitle = "Грешка при вчитување",
  errorDescription = "Проверете дали API серверот е активен",
  onRetry,
  className = "",
}: CatalogGridProps) => {
  const renderedKeyRef = useRef(filterKey);
  if (!isPlaceholderData && items !== undefined)
    renderedKeyRef.current = filterKey;

  const layoutClass =
    view === "list"
      ? "flex flex-col gap-2 sm:gap-2.5"
      : "grid grid-cols-2 items-stretch gap-2.5 sm:grid-cols-3 sm:gap-3 lg:grid-cols-4 xl:grid-cols-5 2xl:grid-cols-6";

  if (isLoading && items === undefined) {
    const skeletonCount = view === "list" ? 8 : 12;
    return (
      <div className={`${layoutClass} ${className}`} aria-busy="true">
        <span className="sr-only">Се вчитуваат производите…</span>
        {Array.from({ length: skeletonCount }).map((_, i) => (
          <ProductCardSkeleton key={i} view={view} />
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
        <h2 className="font-heading text-lg font-bold text-foreground">
          {errorTitle}
        </h2>
        <p className="mt-1.5 text-sm text-muted-foreground">
          {errorDescription}
        </p>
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
          <p className="font-heading text-base font-bold text-foreground">
            Нема пронајдени производи
          </p>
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
          key={renderedKeyRef.current}
          aria-busy={isPlaceholderData}
          className={`${layoutClass} transition-opacity duration-150 motion-reduce:transition-none ${isPlaceholderData ? "opacity-65" : "opacity-100"} ${className}`}
        >
          {items.map((group) => (
            <ProductCard
              key={group.group_id}
              group={group}
              showCategory={showCategory}
              view={view}
            />
          ))}
        </div>
      )}
      <Pagination
        page={page}
        totalPages={totalPages}
        onPageChange={onPageChange}
      />
    </>
  );
};

export default CatalogGrid;
