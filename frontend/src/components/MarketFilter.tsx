import type { ReactNode } from "react";
import {
  Check,
  Percent,
  SlidersHorizontal,
  Store,
  X,
} from "lucide-react";
import {
  Sheet,
  SheetContent,
  SheetHeader,
  SheetTitle,
} from "@/components/ui/sheet";
import { MARKET_INFO } from "@/lib/categories";
import { ACTIVE_MARKET_KEYS } from "@/lib/categoryMeta";
import { cn } from "@/lib/utils";

const MarketDot = ({ color }: { color: string }) => (
  <span
    aria-hidden="true"
    className="h-2.5 w-2.5 shrink-0 rounded-full ring-1 ring-black/15 dark:ring-white/20"
    style={{ backgroundColor: color }}
  />
);

export const MarketFilterSidebar = ({
  selectedMarkets,
  onToggleMarket,
  onResetMarkets,
  onSaleOnly = false,
  onToggleOnSale,
  onResetAll,
}: {
  selectedMarkets: string[];
  onToggleMarket: (k: string) => void;
  onResetMarkets: () => void;
  onSaleOnly?: boolean;
  onToggleOnSale?: () => void;
  onResetAll?: () => void;
}) => {
  const activeCount = selectedMarkets.length + (onSaleOnly ? 1 : 0);
  const handleReset = onResetAll ?? onResetMarkets;

  return (
    <aside
      aria-label="Филтри"
      className="hidden lg:sticky lg:top-24 lg:block lg:self-start"
    >
      <div className="w-full rounded-xl border border-border bg-card p-3 shadow-sm">
        {onToggleOnSale && (
          <div className="mb-2.5 border-b border-border pb-2.5">
            <button
              type="button"
              role="switch"
              aria-checked={onSaleOnly}
              onClick={onToggleOnSale}
              className={cn(
                "flex min-h-[38px] w-full cursor-pointer items-center justify-between gap-1.5 rounded-lg border px-2 py-1.5 text-left text-[13px] font-medium transition-colors duration-150 focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring",
                onSaleOnly
                  ? "border-sale-border bg-sale-soft text-sale-soft-foreground"
                  : "border-border bg-background text-foreground hover:border-primary/30 hover:bg-accent/50",
              )}
            >
              <span className="flex min-w-0 items-center gap-1.5">
                <Percent
                  className={cn(
                    "h-3.5 w-3.5 shrink-0",
                    onSaleOnly ? "text-sale-soft-foreground" : "text-sale",
                  )}
                  aria-hidden="true"
                />
                <span className="whitespace-nowrap">Само на акција</span>
              </span>
              <span
                aria-hidden="true"
                className={cn(
                  "relative inline-flex h-[18px] w-8 shrink-0 items-center rounded-full transition-colors duration-150 motion-reduce:transition-none",
                  onSaleOnly ? "bg-sale" : "bg-muted-foreground/25",
                )}
              >
                <span
                  className={cn(
                    "inline-block h-3.5 w-3.5 rounded-full bg-white shadow-sm transition-transform duration-150 motion-reduce:transition-none",
                    onSaleOnly ? "translate-x-[16px]" : "translate-x-[2px]",
                  )}
                />
              </span>
            </button>
          </div>
        )}

        <div className="mb-2 flex items-center justify-between gap-2 border-b border-border pb-2">
          <h2 className="flex min-w-0 items-center gap-2 font-heading text-sm font-bold text-foreground">
            <Store
              className="h-4 w-4 shrink-0 text-primary"
              aria-hidden="true"
            />
            <span className="truncate">Продавници</span>
          </h2>
          {selectedMarkets.length > 0 && (
            <span className="shrink-0 rounded-full bg-primary px-2 py-0.5 text-[11px] font-bold tabular-nums text-primary-foreground">
              {selectedMarkets.length}
            </span>
          )}
        </div>

        <div className="space-y-0.5">
          {ACTIVE_MARKET_KEYS.map((key) => {
            const info = MARKET_INFO[key];
            const active = selectedMarkets.includes(key);
            return (
              <button
                key={key}
                type="button"
                onClick={() => onToggleMarket(key)}
                aria-pressed={active}
                className={cn(
                  "flex min-h-[34px] w-full cursor-pointer items-center gap-2 rounded-lg px-2 py-1 text-left text-sm transition-colors duration-150 focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring",
                  active
                    ? "bg-accent font-semibold text-accent-foreground"
                    : "font-medium text-muted-foreground hover:bg-muted/70 hover:text-foreground",
                )}
              >
                <span
                  aria-hidden="true"
                  className={cn(
                    "flex h-4 w-4 shrink-0 items-center justify-center rounded border transition-colors duration-150",
                    active
                      ? "border-primary bg-primary text-primary-foreground"
                      : "border-input bg-background",
                  )}
                >
                  {active && <Check className="h-3 w-3 stroke-[3]" />}
                </span>
                <MarketDot color={info.color} />
                <span className="truncate">{info.name}</span>
              </button>
            );
          })}
        </div>

        <div
          aria-hidden={activeCount === 0}
          className={cn(
            "grid transition-[grid-template-rows,opacity,margin] duration-150 ease-out motion-reduce:transition-none",
            activeCount > 0
              ? "mt-3 grid-rows-[1fr] opacity-100"
              : "mt-0 grid-rows-[0fr] opacity-0",
          )}
        >
          <div
            className={cn(
              "overflow-hidden",
              activeCount > 0 ? "visible" : "invisible",
            )}
          >
            <div className="border-t border-border pt-3">
              <button
                type="button"
                onClick={handleReset}
                className="flex min-h-[36px] w-full cursor-pointer items-center justify-center gap-1.5 rounded-lg border border-border bg-muted/50 px-2.5 py-1 text-xs font-semibold text-muted-foreground transition-colors duration-150 hover:border-primary/30 hover:bg-accent hover:text-accent-foreground focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring"
              >
                <X className="h-3.5 w-3.5 shrink-0" aria-hidden="true" />
                <span className="tabular-nums">Ресетирај ({activeCount})</span>
              </button>
            </div>
          </div>
        </div>
      </div>
    </aside>
  );
};

export const MobileFilterButton = ({
  activeCount,
  onClick,
  className,
}: {
  activeCount: number;
  onClick: () => void;
  className?: string;
}) => (
  <button
    type="button"
    onClick={onClick}
    className={cn(
      "inline-flex min-h-[38px] cursor-pointer items-center gap-1.5 rounded-lg border px-3 py-1.5 text-sm font-medium transition-colors duration-150 focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring lg:hidden",
      activeCount > 0
        ? "border-primary/40 bg-accent text-accent-foreground hover:bg-accent/80"
        : "border-border bg-card text-foreground hover:border-primary/40 hover:bg-accent/60",
      className,
    )}
  >
    <SlidersHorizontal className="h-4 w-4 text-primary" aria-hidden="true" />
    <span>Филтри</span>
    {activeCount > 0 && (
      <span className="rounded-full bg-primary px-1.5 py-0.5 text-[11px] font-bold leading-none tabular-nums text-primary-foreground">
        {activeCount}
      </span>
    )}
  </button>
);

export const MarketFilterActivePills = ({
  open,
  selectedMarkets,
  onToggleMarket,
  onResetMarkets,
  onSaleOnly = false,
  onToggleOnSale,
  onResetAll,
  className = "mb-4",
}: {
  open: boolean;
  selectedMarkets: string[];
  onToggleMarket: (k: string) => void;
  onResetMarkets: () => void;
  onSaleOnly?: boolean;
  onToggleOnSale?: () => void;
  onResetAll?: () => void;
  className?: string;
}) => {
  if (open || (selectedMarkets.length === 0 && !onSaleOnly)) return null;
  const handleReset = onResetAll ?? onResetMarkets;
  return (
    <div
      aria-label="Активни филтри"
      className={cn("flex flex-wrap items-center gap-2 lg:hidden", className)}
    >
      {onSaleOnly && onToggleOnSale && (
        <button
          type="button"
          onClick={onToggleOnSale}
          aria-label="Отстрани Само на акција"
          className="inline-flex min-h-[34px] cursor-pointer items-center gap-1.5 rounded-full border border-sale-border bg-sale-soft px-3 py-1 text-xs font-semibold text-sale-soft-foreground transition-colors duration-150 hover:bg-sale-soft/80 focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring"
        >
          <Percent className="h-3.5 w-3.5" aria-hidden="true" />
          <span>На акција</span>
          <X className="h-3.5 w-3.5 opacity-80" aria-hidden="true" />
        </button>
      )}
      {selectedMarkets.map((key) => {
        const info = MARKET_INFO[key];
        return info ? (
          <button
            key={key}
            type="button"
            onClick={() => onToggleMarket(key)}
            aria-label={`Отстрани ${info.name}`}
            className="inline-flex min-h-[34px] cursor-pointer items-center gap-1.5 rounded-full border border-primary/40 bg-accent px-3 py-1 text-xs font-semibold text-accent-foreground transition-colors duration-150 hover:bg-accent/80 focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring"
          >
            <MarketDot color={info.color} />
            <span>{info.name}</span>
            <X className="h-3.5 w-3.5 opacity-80" aria-hidden="true" />
          </button>
        ) : null;
      })}
      <button
        type="button"
        onClick={handleReset}
        className="inline-flex min-h-[34px] cursor-pointer items-center rounded-full px-2.5 py-1 text-xs font-medium text-muted-foreground transition-colors hover:bg-accent hover:text-accent-foreground focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring"
      >
        Ресетирај сè
      </button>
    </div>
  );
};

export const MobileFilterSheet = ({
  open,
  onOpenChange,
  selectedMarkets,
  onToggleMarket,
  onSaleOnly,
  onToggleOnSale,
  onResetAll,
  extraContent,
  extraActiveCount = 0,
}: {
  open: boolean;
  onOpenChange: (open: boolean) => void;
  selectedMarkets: string[];
  onToggleMarket: (k: string) => void;
  onSaleOnly: boolean;
  onToggleOnSale: () => void;
  onResetAll: () => void;
  extraContent?: ReactNode;
  extraActiveCount?: number;
}) => {
  const activeCount =
    selectedMarkets.length + (onSaleOnly ? 1 : 0) + extraActiveCount;
  return (
    <Sheet open={open} onOpenChange={onOpenChange}>
      <SheetContent
        side="bottom"
        className="flex flex-col gap-0 p-0 lg:hidden"
      >
        <SheetHeader className="border-b border-border px-4 py-3.5 text-left">
          <SheetTitle className="flex items-center gap-2 font-heading text-base font-bold">
            <SlidersHorizontal
              className="h-4 w-4 text-primary"
              aria-hidden="true"
            />
            <span>Филтри</span>
          </SheetTitle>
        </SheetHeader>

        <div className="flex-1 space-y-5 overflow-y-auto px-4 py-4">
          <button
            type="button"
            role="switch"
            aria-checked={onSaleOnly}
            onClick={onToggleOnSale}
            className={cn(
              "flex min-h-[44px] w-full cursor-pointer items-center justify-between gap-2 rounded-xl border px-3 py-2 text-left text-sm font-medium transition-colors duration-150 focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring",
              onSaleOnly
                ? "border-sale-border bg-sale-soft text-sale-soft-foreground"
                : "border-border bg-background text-foreground hover:border-primary/30 hover:bg-accent/50",
            )}
          >
            <span className="flex min-w-0 items-center gap-2">
              <Percent
                className={cn(
                  "h-4 w-4 shrink-0",
                  onSaleOnly ? "text-sale-soft-foreground" : "text-sale",
                )}
                aria-hidden="true"
              />
              <span>Само на акција</span>
            </span>
            <span
              aria-hidden="true"
              className={cn(
                "relative inline-flex h-5 w-9 shrink-0 items-center rounded-full transition-colors duration-150 motion-reduce:transition-none",
                onSaleOnly ? "bg-sale" : "bg-muted-foreground/25",
              )}
            >
              <span
                className={cn(
                  "inline-block h-3.5 w-3.5 rounded-full bg-white shadow-sm transition-transform duration-150 motion-reduce:transition-none",
                  onSaleOnly ? "translate-x-[18px]" : "translate-x-[3px]",
                )}
              />
            </span>
          </button>

          <div>
            <div className="mb-2.5 flex items-center justify-between gap-2">
              <span className="flex items-center gap-1.5 font-heading text-sm font-bold text-foreground">
                <Store className="h-4 w-4 text-primary" aria-hidden="true" />
                <span>Продавници</span>
              </span>
              {selectedMarkets.length > 0 && (
                <span className="rounded-full bg-primary px-2 py-0.5 text-[11px] font-bold tabular-nums text-primary-foreground">
                  {selectedMarkets.length}
                </span>
              )}
            </div>
            <div className="flex flex-wrap gap-2">
              {ACTIVE_MARKET_KEYS.map((key) => {
                const info = MARKET_INFO[key];
                const active = selectedMarkets.includes(key);
                return (
                  <button
                    key={key}
                    type="button"
                    onClick={() => onToggleMarket(key)}
                    aria-pressed={active}
                    className={cn(
                      "inline-flex min-h-[36px] cursor-pointer items-center gap-1.5 rounded-full border px-3 py-1 text-sm transition-colors duration-150 focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring",
                      active
                        ? "border-primary/50 bg-accent font-semibold text-accent-foreground shadow-sm"
                        : "border-border bg-background font-medium text-foreground/80 hover:border-primary/30 hover:bg-muted/60 hover:text-foreground",
                    )}
                  >
                    <MarketDot color={info.color} />
                    <span>{info.name}</span>
                    {active && (
                      <Check
                        className="h-3.5 w-3.5 text-primary"
                        aria-hidden="true"
                      />
                    )}
                  </button>
                );
              })}
            </div>
          </div>

          {extraContent}
        </div>

        <div className="flex items-center gap-2.5 border-t border-border bg-background px-4 py-3">
          <button
            type="button"
            onClick={onResetAll}
            disabled={activeCount === 0}
            className="inline-flex min-h-[42px] flex-1 cursor-pointer items-center justify-center gap-1.5 rounded-lg border border-border bg-muted/50 px-3 text-sm font-semibold text-foreground transition-colors hover:bg-accent disabled:cursor-not-allowed disabled:opacity-50 focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring"
          >
            <X className="h-4 w-4" aria-hidden="true" />
            <span>Ресетирај</span>
          </button>
          <button
            type="button"
            onClick={() => onOpenChange(false)}
            className="inline-flex min-h-[42px] flex-[2] cursor-pointer items-center justify-center rounded-lg bg-primary px-4 text-sm font-semibold text-primary-foreground shadow-sm transition-colors hover:bg-primary/90 focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring"
          >
            Прикажи резултати
          </button>
        </div>
      </SheetContent>
    </Sheet>
  );
};
