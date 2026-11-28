import { useEffect, useRef, useState } from "react";
import { Link } from "react-router-dom";
import { Check, Copy, Minus, Plus, ShoppingCart, Trash2, X } from "lucide-react";
import { formatCartAsText, useCart } from "@/context/CartContext";
import { Sheet, SheetContent, SheetHeader, SheetTitle, SheetTrigger } from "@/components/ui/sheet";
import { Button } from "@/components/ui/button";
import { MARKET_INFO } from "@/lib/categories";
import { getDiscountPercent } from "@/lib/sale";

const money = (n: number) => `${Math.round(n)} ден.`;

const CartSidebar = () => {
  const { items, itemsByMarket, updateQuantity, removeItem, clearCart, totalPrice, totalItems, totalSaleSavings } =
    useCart();
  const [open, setOpen] = useState(false);
  const [copied, setCopied] = useState(false);
  const [confirmClear, setConfirmClear] = useState(false);
  const timer = useRef<number>();

  useEffect(() => () => window.clearTimeout(timer.current), []);
  useEffect(() => {
    if (items.length === 0) setConfirmClear(false);
  }, [items.length]);

  const copyList = async () => {
    try {
      await navigator.clipboard.writeText(formatCartAsText(items));
      setCopied(true);
      window.clearTimeout(timer.current);
      timer.current = window.setTimeout(() => setCopied(false), 2000);
    } catch {
      /* clipboard unavailable */
    }
  };

  return (
    <Sheet
      open={open}
      onOpenChange={(nextOpen) => {
        setOpen(nextOpen);
        if (!nextOpen) setConfirmClear(false);
      }}
    >
      <SheetTrigger asChild>
        <Button variant="ghost" className="relative h-10 shrink-0 gap-1.5 px-2.5" aria-label="Кошничка">
          <span className="relative">
            <ShoppingCart className="h-5 w-5" aria-hidden="true" />
            {totalItems > 0 && (
              <span className="absolute -right-2 -top-2 flex h-4 min-w-4 items-center justify-center rounded-full bg-primary px-1 text-[10px] font-bold leading-none text-primary-foreground tabular-nums">
                {totalItems}
              </span>
            )}
          </span>
          {totalItems > 0 && (
            <span className="ml-1 hidden text-sm font-semibold tabular-nums sm:inline">{money(totalPrice)}</span>
          )}
        </Button>
      </SheetTrigger>
      <SheetContent className="flex w-full flex-col sm:max-w-md">
        <SheetHeader className="border-b border-border pb-4">
          <SheetTitle className="flex items-center gap-2 font-heading">
            <ShoppingCart className="h-5 w-5" aria-hidden="true" />
            Кошничка
          </SheetTitle>
        </SheetHeader>

        <div className="flex-1 overflow-y-auto py-4">
          {items.length === 0 ? (
            <div className="flex h-full flex-col items-center justify-center gap-2 px-6 text-center">
              <ShoppingCart className="h-12 w-12 text-muted-foreground/40" aria-hidden="true" />
              <p className="font-heading text-lg font-bold">Кошничката е празна</p>
              <p className="text-sm text-muted-foreground">
                Додади производи за да ја видиш листата поделена по маркет и вкупната сума.
              </p>
            </div>
          ) : (
            <div className="space-y-6">
              {itemsByMarket.map((group) => {
                const info = MARKET_INFO[group.market];
                return (
                  <section key={group.market} aria-label={info?.name ?? group.market}>
                    <div className="mb-2 flex items-center justify-between gap-2">
                      <h3 className="flex items-center gap-2 font-heading text-sm font-bold">
                        <span
                          className="h-3 w-3 rounded-full border border-foreground/10"
                          style={{ backgroundColor: info?.color }}
                          aria-hidden="true"
                        />
                        {info?.name ?? group.market}
                        <span className="text-xs font-medium text-muted-foreground">({group.count})</span>
                      </h3>
                      <span className="text-sm font-semibold tabular-nums">{money(group.subtotal)}</span>
                    </div>
                    <ul className="space-y-2">
                      {group.items.map((item) => {
                        const { product, quantity, groupId } = item;
                        const onSale = getDiscountPercent(product.price, product.regular_price) !== null;
                        const title = (
                          <span className="line-clamp-2 text-sm font-medium leading-snug">{product.name}</span>
                        );
                        return (
                          <li key={product.product_id} className="flex gap-3 rounded-lg border border-border bg-card p-2">
                            <div className="image-stage h-16 w-16 shrink-0 rounded-md border border-border">
                              {product.image && (
                                <img
                                  src={product.image}
                                  alt=""
                                  loading="lazy"
                                  className="h-full w-full object-contain p-1"
                                  onError={(e) => {
                                    (e.target as HTMLImageElement).src = "/placeholder.svg";
                                  }}
                                />
                              )}
                            </div>
                            <div className="flex min-w-0 flex-1 flex-col justify-between gap-2">
                              <div className="flex items-start justify-between gap-1">
                                {groupId ? (
                                  <Link
                                    to={`/product?g_id=${encodeURIComponent(groupId)}`}
                                    onClick={() => setOpen(false)}
                                    className="min-w-0 hover:underline"
                                  >
                                    {title}
                                  </Link>
                                ) : (
                                  <div className="min-w-0">{title}</div>
                                )}
                                <Button
                                  variant="ghost"
                                  size="icon"
                                  className="-mr-1 -mt-1 h-7 w-7 shrink-0 text-muted-foreground hover:text-destructive"
                                  aria-label={`Отстрани: ${product.name}`}
                                  onClick={() => removeItem(product.product_id)}
                                >
                                  <X className="h-4 w-4" aria-hidden="true" />
                                </Button>
                              </div>
                              <div className="flex items-center justify-between gap-2">
                                <div className="flex items-center rounded-md bg-muted p-0.5">
                                  <Button
                                    variant="ghost"
                                    size="icon"
                                    className="h-7 w-7 rounded-sm"
                                    aria-label={`Намали количина: ${product.name}`}
                                    onClick={() => updateQuantity(product.product_id, quantity - 1)}
                                  >
                                    <Minus className="h-3 w-3" aria-hidden="true" />
                                  </Button>
                                  <span className="w-6 text-center text-sm font-semibold tabular-nums" aria-live="polite">
                                    {quantity}
                                  </span>
                                  <Button
                                    variant="ghost"
                                    size="icon"
                                    className="h-7 w-7 rounded-sm"
                                    aria-label={`Зголеми количина: ${product.name}`}
                                    onClick={() => updateQuantity(product.product_id, quantity + 1)}
                                  >
                                    <Plus className="h-3 w-3" aria-hidden="true" />
                                  </Button>
                                </div>
                                <div className="flex flex-col items-end tabular-nums">
                                  {onSale && (
                                    <del
                                      className="text-[11px] leading-none text-muted-foreground"
                                      aria-label={`Редовна цена ${money((product.regular_price as number) * quantity)}`}
                                    >
                                      {money((product.regular_price as number) * quantity)}
                                    </del>
                                  )}
                                  <span className="text-sm font-bold">{money(product.price * quantity)}</span>
                                </div>
                              </div>
                            </div>
                          </li>
                        );
                      })}
                    </ul>
                  </section>
                );
              })}
            </div>
          )}
        </div>

        {items.length > 0 && (
          <div className="mt-auto space-y-3 border-t border-border pt-4">
            <div className="space-y-1 tabular-nums">
              {totalSaleSavings > 0 && (
                <div className="flex items-center justify-between text-sm font-medium text-sale-soft-foreground">
                  <span>Заштеда од акции</span>
                  <span>-{money(totalSaleSavings)}</span>
                </div>
              )}
              <div className="flex items-center justify-between text-lg font-bold">
                <span className="font-heading">Вкупно</span>
                <span>{money(totalPrice)}</span>
              </div>
            </div>
            <div className="flex flex-wrap items-center gap-2">
              <Button onClick={copyList} className="flex-1">
                {copied ? <Check aria-hidden="true" /> : <Copy aria-hidden="true" />}
                <span aria-live="polite">{copied ? "Копирано!" : "Копирај листа"}</span>
              </Button>
              {confirmClear ? (
                <div className="flex items-center gap-1" role="group" aria-label="Потврда за празнење">
                  <span className="text-sm text-muted-foreground">Да испразниме?</span>
                  <Button variant="destructive" size="sm" onClick={() => { clearCart(); setConfirmClear(false); }}>
                    Да
                  </Button>
                  <Button variant="ghost" size="sm" onClick={() => setConfirmClear(false)}>
                    Откажи
                  </Button>
                </div>
              ) : (
                <Button variant="outline" onClick={() => setConfirmClear(true)}>
                  <Trash2 aria-hidden="true" />
                  Испразни
                </Button>
              )}
            </div>
          </div>
        )}
      </SheetContent>
    </Sheet>
  );
};

export default CartSidebar;
