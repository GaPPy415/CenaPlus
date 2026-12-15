import {
  Baby,
  Beef,
  Carrot,
  Cigarette,
  Coffee,
  Cookie,
  Croissant,
  CupSoda,
  Fish,
  HeartPulse,
  Home,
  Milk,
  Package,
  PawPrint,
  Shirt,
  Snowflake,
  Soup,
  SprayCan,
  Sparkles,
  Wheat,
  Wine,
  type LucideIcon,
} from "lucide-react";
import { MARKET_INFO } from "@/lib/categories";

export interface AisleGroup {
  id: string;
  label: string;
  categories: string[];
}
export interface CategoryMeta {
  icon: LucideIcon;
  aisle: string;
  tint: string;
}

export const AISLE_GROUPS: AisleGroup[] = [
  {
    id: "pantry",
    label: "Храна и пекара",
    categories: [
      "Основни намирници",
      "Сосови, намази и конзерви",
      "Пекара",
      "Слатки и грицки",
    ],
  },
  {
    id: "fresh",
    label: "Свежо и замрзнато",
    categories: [
      "Млечни производи",
      "Месо и ладна трпеза",
      "Риба и морска храна",
      "Овошје и зеленчук",
      "Замрзната храна",
    ],
  },
  {
    id: "drinks",
    label: "Пијалоци и тутун",
    categories: [
      "Топли пијалоци",
      "Безалкохолни пијалоци",
      "Алкохолни пијалоци",
      "Тутун и никотин",
    ],
  },
  {
    id: "home",
    label: "Дом, нега и останато",
    categories: [
      "Здравје и исхрана",
      "Лична хигиена",
      "Домашна хемија",
      "Бебиња и деца",
      "Миленици",
      "Дом и домаќинство",
      "Облека",
      "Разно",
    ],
  },
];

const T = {
  amber: "bg-amber-100 text-amber-800 dark:bg-amber-500/15 dark:text-amber-300",
  green:
    "bg-emerald-100 text-emerald-800 dark:bg-emerald-500/15 dark:text-emerald-300",
  blue: "bg-sky-100 text-sky-800 dark:bg-sky-500/15 dark:text-sky-300",
  rose: "bg-rose-100 text-rose-800 dark:bg-rose-500/15 dark:text-rose-300",
  violet:
    "bg-violet-100 text-violet-800 dark:bg-violet-500/15 dark:text-violet-300",
  slate: "bg-slate-200 text-slate-700 dark:bg-slate-500/20 dark:text-slate-300",
};

export const CATEGORY_META: Record<string, CategoryMeta> = {
  "Основни намирници": { icon: Wheat, aisle: "pantry", tint: T.amber },
  "Сосови, намази и конзерви": { icon: Soup, aisle: "pantry", tint: T.rose },
  Пекара: { icon: Croissant, aisle: "pantry", tint: T.amber },
  "Слатки и грицки": { icon: Cookie, aisle: "pantry", tint: T.rose },
  "Млечни производи": { icon: Milk, aisle: "fresh", tint: T.blue },
  "Месо и ладна трпеза": { icon: Beef, aisle: "fresh", tint: T.rose },
  "Риба и морска храна": { icon: Fish, aisle: "fresh", tint: T.blue },
  "Овошје и зеленчук": { icon: Carrot, aisle: "fresh", tint: T.green },
  "Замрзната храна": { icon: Snowflake, aisle: "fresh", tint: T.blue },
  "Топли пијалоци": { icon: Coffee, aisle: "drinks", tint: T.amber },
  "Безалкохолни пијалоци": { icon: CupSoda, aisle: "drinks", tint: T.blue },
  "Алкохолни пијалоци": { icon: Wine, aisle: "drinks", tint: T.violet },
  "Тутун и никотин": { icon: Cigarette, aisle: "drinks", tint: T.slate },
  "Здравје и исхрана": { icon: HeartPulse, aisle: "home", tint: T.green },
  "Лична хигиена": { icon: Sparkles, aisle: "home", tint: T.violet },
  "Домашна хемија": { icon: SprayCan, aisle: "home", tint: T.blue },
  "Бебиња и деца": { icon: Baby, aisle: "home", tint: T.rose },
  Миленици: { icon: PawPrint, aisle: "home", tint: T.amber },
  "Дом и домаќинство": { icon: Home, aisle: "home", tint: T.slate },
  Облека: { icon: Shirt, aisle: "home", tint: T.violet },
  Разно: { icon: Package, aisle: "home", tint: T.slate },
};

export const ACTIVE_MARKET_KEYS: string[] = Object.keys(MARKET_INFO).sort(
  (a, b) => MARKET_INFO[a].name.localeCompare(MARKET_INFO[b].name, "mk"),
);
