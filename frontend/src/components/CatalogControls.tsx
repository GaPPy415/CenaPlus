import { ArrowDownWideNarrow, ArrowUpNarrowWide, ChevronDown } from "lucide-react";
import type { SearchSortBy, SortBy, SortDir } from "@/lib/api";
import {
  PER_PAGE_OPTIONS,
  SEARCH_SORT_DIR_LABELS,
  SORT_OPTIONS,
  type PerPageOption,
} from "@/lib/catalog";

interface SortControlProps<T extends SearchSortBy = SortBy> {
  sortBy: T;
  sortDir: SortDir;
  onSortByChange: (next: T) => void;
  onToggleDir: () => void;
  options?: ReadonlyArray<{ value: T; label: string }>;
}

export const SortControl = <T extends SearchSortBy = SortBy>({
  sortBy,
  sortDir,
  onSortByChange,
  onToggleDir,
  options = SORT_OPTIONS as ReadonlyArray<{ value: T; label: string }>,
}: SortControlProps<T>) => {
  const dirLabel = SEARCH_SORT_DIR_LABELS[sortBy][sortDir];

  return (
    <div className="flex items-center gap-2">
      <label
        htmlFor="catalog-sort-select"
        className="shrink-0 text-xs font-medium text-muted-foreground sm:text-sm"
      >
        Подреди:
      </label>
      <div className="inline-flex items-stretch overflow-hidden rounded-lg border border-border bg-card shadow-sm">
        <div className="relative">
          <select
            id="catalog-sort-select"
            value={sortBy}
            onChange={(e) => onSortByChange(e.target.value as T)}
            className="min-h-[38px] cursor-pointer appearance-none bg-transparent py-1.5 pl-3 pr-8 text-sm font-medium text-foreground transition-colors duration-150 hover:bg-accent/50 focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-inset focus-visible:ring-ring"
          >
            {options.map((opt) => (
              <option key={opt.value} value={opt.value} className="bg-popover text-popover-foreground">
                {opt.label}
              </option>
            ))}
          </select>
          <ChevronDown
            className="pointer-events-none absolute right-2 top-1/2 h-4 w-4 -translate-y-1/2 text-muted-foreground"
            aria-hidden="true"
          />
        </div>
        <button
          type="button"
          onClick={onToggleDir}
          title={dirLabel}
          aria-label={`Насока на подредување: ${dirLabel}. Кликни за промена.`}
          aria-pressed={sortDir === "desc"}
          className="inline-flex min-h-[38px] min-w-[38px] cursor-pointer items-center justify-center border-l border-border px-2 text-primary transition-colors duration-150 hover:bg-accent/60 focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-inset focus-visible:ring-ring"
        >
          {sortDir === "asc" ? (
            <ArrowUpNarrowWide className="h-4 w-4" aria-hidden="true" />
          ) : (
            <ArrowDownWideNarrow className="h-4 w-4" aria-hidden="true" />
          )}
        </button>
      </div>
    </div>
  );
};

interface PerPageControlProps {
  perPage: PerPageOption;
  onChange: (next: PerPageOption) => void;
}

export const PerPageControl = ({ perPage, onChange }: PerPageControlProps) => (
  <div className="flex items-center gap-2">
    <span className="shrink-0 text-xs font-medium text-muted-foreground sm:text-sm">
      По страна:
    </span>
    <div
      role="group"
      aria-label="Производи по страна"
      className="inline-flex items-center rounded-lg border border-border bg-muted/50 p-0.5 shadow-sm"
    >
      {PER_PAGE_OPTIONS.map((option) => (
        <button
          key={option}
          type="button"
          onClick={() => onChange(option)}
          aria-pressed={perPage === option}
          className={`min-h-[34px] min-w-[36px] cursor-pointer rounded-md px-2.5 text-sm font-semibold tabular-nums transition-colors duration-150 focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring ${
            perPage === option
              ? "bg-primary text-primary-foreground shadow-sm"
              : "text-muted-foreground hover:bg-card hover:text-foreground"
          }`}
        >
          {option}
        </button>
      ))}
    </div>
  </div>
);
