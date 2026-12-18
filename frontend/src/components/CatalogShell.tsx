import type { ReactNode } from "react";
import type { GroupedProduct } from "@/lib/api";
import type { ViewMode } from "@/lib/catalog";
import CatalogGrid from "@/components/CatalogGrid";
import {
  MarketFilterActivePills,
  MarketFilterSidebar,
  MobileFilterSheet,
} from "@/components/MarketFilter";

interface CatalogShellProps {
  selectedMarkets: string[];
  onToggleMarket: (key: string) => void;
  onResetMarkets: () => void;
  onSaleOnly: boolean;
  onToggleOnSale: () => void;
  onResetSidebarFilters: () => void;
  mobileFiltersOpen: boolean;
  onMobileFiltersOpenChange: (open: boolean) => void;
  mobileFilterExtra?: ReactNode;
  mobileFilterExtraCount?: number;
  pillsClassName?: string;
  view?: ViewMode;
  items: GroupedProduct[] | undefined;
  isLoading: boolean;
  isError: boolean;
  isPlaceholderData: boolean;
  filterKey: string;
  page: number;
  totalPages: number;
  onPageChange: (next: number) => void;
  showCategory?: boolean;
  gridClassName?: string;
  emptyMessage: string;
  onResetAllFilters?: () => void;
  errorTitle?: string;
  errorDescription?: string;
  onRetry?: () => void;
  children: ReactNode;
}

const CatalogShell = ({
  selectedMarkets,
  onToggleMarket,
  onResetMarkets,
  onSaleOnly,
  onToggleOnSale,
  onResetSidebarFilters,
  mobileFiltersOpen,
  onMobileFiltersOpenChange,
  mobileFilterExtra,
  mobileFilterExtraCount = 0,
  pillsClassName,
  view = "grid",
  items,
  isLoading,
  isError,
  isPlaceholderData,
  filterKey,
  page,
  totalPages,
  onPageChange,
  showCategory = false,
  gridClassName,
  emptyMessage,
  onResetAllFilters,
  errorTitle,
  errorDescription,
  onRetry,
  children,
}: CatalogShellProps) => (
  <main className="w-full py-5 sm:py-8">
    <div className="mx-auto grid w-full max-w-[1600px] grid-cols-1 gap-5 px-3 sm:px-6 lg:grid-cols-[13rem_minmax(0,1fr)] xl:grid-cols-[13.5rem_minmax(0,1fr)] xl:gap-6 xl:px-8">
      <MarketFilterSidebar
        selectedMarkets={selectedMarkets}
        onToggleMarket={onToggleMarket}
        onResetMarkets={onResetMarkets}
        onSaleOnly={onSaleOnly}
        onToggleOnSale={onToggleOnSale}
        onResetAll={onResetSidebarFilters}
      />
      <div className="min-w-0">
        {children}
        <MarketFilterActivePills
          open={mobileFiltersOpen}
          selectedMarkets={selectedMarkets}
          onToggleMarket={onToggleMarket}
          onResetMarkets={onResetMarkets}
          onSaleOnly={onSaleOnly}
          onToggleOnSale={onToggleOnSale}
          onResetAll={onResetAllFilters ?? onResetSidebarFilters}
          className={pillsClassName}
        />
        <MobileFilterSheet
          open={mobileFiltersOpen}
          onOpenChange={onMobileFiltersOpenChange}
          selectedMarkets={selectedMarkets}
          onToggleMarket={onToggleMarket}
          onSaleOnly={onSaleOnly}
          onToggleOnSale={onToggleOnSale}
          onResetAll={onResetAllFilters ?? onResetSidebarFilters}
          extraContent={mobileFilterExtra}
          extraActiveCount={mobileFilterExtraCount}
        />
        <CatalogGrid
          view={view}
          items={items}
          isLoading={isLoading}
          isError={isError}
          isPlaceholderData={isPlaceholderData}
          filterKey={filterKey}
          page={page}
          totalPages={totalPages}
          onPageChange={onPageChange}
          showCategory={showCategory}
          className={gridClassName}
          emptyMessage={emptyMessage}
          onResetFilters={onResetAllFilters}
          errorTitle={errorTitle}
          errorDescription={errorDescription}
          onRetry={onRetry}
        />
      </div>
    </div>
  </main>
);

export default CatalogShell;
