import { Suspense, lazy, useEffect } from "react";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { BrowserRouter, Routes, Route, useLocation } from "react-router-dom";
import { ThemeProvider } from "next-themes";
import { CartProvider } from "@/context/CartContext";
import Header from "@/components/Header";
import Footer from "@/components/Footer";
import Index from "./pages/Index";

const SearchResults = lazy(() => import("./pages/SearchResults"));
const ProductDetail = lazy(() => import("./pages/ProductDetail"));
const Manufacturers = lazy(() => import("./pages/Manufacturers"));
const ManufacturerView = lazy(() => import("./pages/ManufacturerView"));
const NotFound = lazy(() => import("./pages/NotFound"));

const queryClient = new QueryClient({
  defaultOptions: {
    queries: {
      staleTime: 5 * 60 * 1000,
      gcTime: 15 * 60 * 1000,
      retry: 1,
      refetchOnWindowFocus: false,
    },
  },
});

const ScrollToTop = () => {
  const { pathname, search } = useLocation();
  const params = new URLSearchParams(search);
  const category = params.get("category");
  const sub = params.get("sub");
  const groupId = params.get("g_id");
  const manufacturer = params.get("manufacturer_name");
  const query = params.get("q");

  useEffect(() => {
    window.scrollTo(0, 0);
  }, [pathname, category, sub, groupId, manufacturer, query]);
  return null;
};

const PageFallback = () => (
  <div className="container mx-auto max-w-6xl px-4 py-16" role="status" aria-live="polite">
    <div className="h-6 w-48 rounded bg-muted" />
    <span className="sr-only">Се вчитува…</span>
  </div>
);

const App = () => (
  <QueryClientProvider client={queryClient}>
    <ThemeProvider attribute="class" defaultTheme="system" enableSystem>
      <CartProvider>
        <BrowserRouter>
          <ScrollToTop />
          <div className="min-h-screen flex flex-col">
            <Header />
            <div className="flex-1">
              <Suspense fallback={<PageFallback />}>
                <Routes>
                  <Route path="/" element={<Index />} />
                  <Route path="/search" element={<SearchResults />} />
                  <Route path="/product" element={<ProductDetail />} />
                  <Route path="/manufacturers" element={<Manufacturers />} />
                  <Route path="/manufacturer" element={<ManufacturerView />} />
                  <Route path="*" element={<NotFound />} />
                </Routes>
              </Suspense>
            </div>
            <Footer />
          </div>
        </BrowserRouter>
      </CartProvider>
    </ThemeProvider>
  </QueryClientProvider>
);

export default App;
