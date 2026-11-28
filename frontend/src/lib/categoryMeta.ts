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
  /** Tailwind classes for the icon tile; readable in light and dark. */
  tint: string;
}

export const AISLE_GROUPS: AisleGroup[] = [
  {
    id: "pantry",
    label: "Храна и пекара",
    categories: ["Основни намирници", "Сосови, намази и конзерви", "Пекара", "Слатки и грицки"],
  },
  {
    id: "fresh",
    label: "Свежо и замрзнато",
    categories: ["Млечни производи", "Месо и ладна трпеза", "Риба и морска храна", "Овошје и зеленчук", "Замрзната храна"],
  },
  {
    id: "drinks",
    label: "Пијалоци и тутун",
    categories: ["Топли пијалоци", "Безалкохолни пијалоци", "Алкохолни пијалоци", "Тутун и никотин"],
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

const AMBER = "bg-amber-100 text-amber-800 dark:bg-amber-500/15 dark:text-amber-300";
const GREEN = "bg-emerald-100 text-emerald-800 dark:bg-emerald-500/15 dark:text-emerald-300";
const BLUE = "bg-sky-100 text-sky-800 dark:bg-sky-500/15 dark:text-sky-300";
const ROSE = "bg-rose-100 text-rose-800 dark:bg-rose-500/15 dark:text-rose-300";
const VIOLET = "bg-violet-100 text-violet-800 dark:bg-violet-500/15 dark:text-violet-300";
const SLATE = "bg-slate-200 text-slate-700 dark:bg-slate-500/20 dark:text-slate-300";

export const CATEGORY_META: Record<string, CategoryMeta> = {
  "Основни намирници": { icon: Wheat, aisle: "pantry", tint: AMBER },
  "Сосови, намази и конзерви": { icon: Soup, aisle: "pantry", tint: ROSE },
  "Пекара": { icon: Croissant, aisle: "pantry", tint: AMBER },
  "Слатки и грицки": { icon: Cookie, aisle: "pantry", tint: ROSE },
  "Млечни производи": { icon: Milk, aisle: "fresh", tint: BLUE },
  "Месо и ладна трпеза": { icon: Beef, aisle: "fresh", tint: ROSE },
  "Риба и морска храна": { icon: Fish, aisle: "fresh", tint: BLUE },
  "Овошје и зеленчук": { icon: Carrot, aisle: "fresh", tint: GREEN },
  "Замрзната храна": { icon: Snowflake, aisle: "fresh", tint: BLUE },
  "Топли пијалоци": { icon: Coffee, aisle: "drinks", tint: AMBER },
  "Безалкохолни пијалоци": { icon: CupSoda, aisle: "drinks", tint: BLUE },
  "Алкохолни пијалоци": { icon: Wine, aisle: "drinks", tint: VIOLET },
  "Тутун и никотин": { icon: Cigarette, aisle: "drinks", tint: SLATE },
  "Здравје и исхрана": { icon: HeartPulse, aisle: "home", tint: GREEN },
  "Лична хигиена": { icon: Sparkles, aisle: "home", tint: VIOLET },
  "Домашна хемија": { icon: SprayCan, aisle: "home", tint: BLUE },
  "Бебиња и деца": { icon: Baby, aisle: "home", tint: ROSE },
  "Миленици": { icon: PawPrint, aisle: "home", tint: AMBER },
  "Дом и домаќинство": { icon: Home, aisle: "home", tint: SLATE },
  "Облека": { icon: Shirt, aisle: "home", tint: VIOLET },
  "Разно": { icon: Package, aisle: "home", tint: SLATE },
};

export const ACTIVE_MARKET_KEYS: string[] = Object.keys(MARKET_INFO).sort((a, b) =>
  MARKET_INFO[a].name.localeCompare(MARKET_INFO[b].name, "mk")
);
