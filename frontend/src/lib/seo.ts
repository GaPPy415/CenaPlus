import { useEffect } from "react";
import type { ProductDetail } from "@/lib/api";
import { MARKET_INFO } from "@/lib/categories";
import { safeExternalHref } from "@/lib/utils";

export const SITE_URL = "https://cenaplus.net";
export const SITE_NAME = "CenaPlus";
export const DEFAULT_OG_IMAGE = "https://cenaplus.net/og-image.svg";
export const GITHUB_URL = "https://github.com/GaPPy415/CenaPlus";

export interface SeoConfig {
  title: string;
  description: string;
  canonicalPath?: string;
  robots?: string;
  ogType?: string;
  ogImage?: string;
  jsonLd?: object | object[];
}

export function absoluteUrl(path = "/"): string {
  const p = path.startsWith("/") ? path : `/${path}`;
  return encodeURI(`${SITE_URL}${p}`).replace(/%25([0-9A-F]{2})/g, "%$1");
}

export const categoryPath = (main: string, sub?: string) =>
  `/?category=${encodeURIComponent(main)}${sub ? `&sub=${encodeURIComponent(sub)}` : ""}`;

const LD_ATTR = "data-cenaplus-ld";

function upsertHeadTag(
  selector: string,
  tag: "meta" | "link",
  attrs: Record<string, string>,
) {
  let el = document.head.querySelector(selector);
  if (!el) {
    el = document.createElement(tag);
    document.head.appendChild(el);
  }
  for (const [k, v] of Object.entries(attrs)) el.setAttribute(k, v);
}

const removeLd = () =>
  document.head
    .querySelectorAll(`script[${LD_ATTR}]`)
    .forEach((n) => n.remove());

export function applySeo(config: SeoConfig) {
  const url = absoluteUrl(config.canonicalPath ?? "/");
  const image = config.ogImage ?? DEFAULT_OG_IMAGE;
  document.title = config.title;
  upsertHeadTag('link[rel="canonical"]', "link", {
    rel: "canonical",
    href: url,
  });

  const metas: Array<["name" | "property", string, string]> = [
    ["name", "description", config.description],
    ["name", "robots", config.robots ?? "index, follow"],
    ["property", "og:title", config.title],
    ["property", "og:description", config.description],
    ["property", "og:url", url],
    ["property", "og:type", config.ogType ?? "website"],
    ["property", "og:image", image],
    ["property", "og:site_name", SITE_NAME],
    ["property", "og:locale", "mk_MK"],
    ["name", "twitter:card", "summary_large_image"],
    ["name", "twitter:title", config.title],
    ["name", "twitter:description", config.description],
    ["name", "twitter:image", image],
  ];
  for (const [attr, key, content] of metas)
    upsertHeadTag(`meta[${attr}="${key}"]`, "meta", { [attr]: key, content });

  removeLd();
  if (config.jsonLd) {
    const nodes = Array.isArray(config.jsonLd)
      ? config.jsonLd
      : [config.jsonLd];
    const script = document.createElement("script");
    script.type = "application/ld+json";
    script.setAttribute(LD_ATTR, "true");
    script.textContent = JSON.stringify({
      "@context": "https://schema.org",
      "@graph": nodes,
    }).replace(/</g, "\\u003c");
    document.head.appendChild(script);
  }
}

export function useSeo(config: SeoConfig) {
  const ldKey = config.jsonLd ? JSON.stringify(config.jsonLd) : "";
  useEffect(() => {
    applySeo(config);
    return removeLd;
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [
    config.title,
    config.description,
    config.canonicalPath,
    config.robots,
    config.ogType,
    config.ogImage,
    ldKey,
  ]);
}

export const buildWebsiteSchema = () => ({
  "@type": "WebSite",
  "@id": `${SITE_URL}/#website`,
  url: `${SITE_URL}/`,
  name: SITE_NAME,
  inLanguage: "mk",
  potentialAction: {
    "@type": "SearchAction",
    target: {
      "@type": "EntryPoint",
      urlTemplate: `${SITE_URL}/search?q={search_term_string}`,
    },
    "query-input": "required name=search_term_string",
  },
});

export const buildOrganizationSchema = () => ({
  "@type": "Organization",
  "@id": `${SITE_URL}/#organization`,
  name: SITE_NAME,
  url: `${SITE_URL}/`,
  logo: `${SITE_URL}/favicon.svg`,
  sameAs: [GITHUB_URL],
});

export const buildBreadcrumbSchema = (
  items: { name: string; path: string }[],
) => ({
  "@type": "BreadcrumbList",
  itemListElement: items.map((it, i) => ({
    "@type": "ListItem",
    position: i + 1,
    name: it.name,
    item: absoluteUrl(it.path),
  })),
});

export const buildFaqSchema = (
  faqs: { question: string; answer: string }[],
) => ({
  "@type": "FAQPage",
  mainEntity: faqs.map((f) => ({
    "@type": "Question",
    name: f.question,
    acceptedAnswer: { "@type": "Answer", text: f.answer },
  })),
});

export const buildCategoryItemListSchema = (categories: string[]) => ({
  "@type": "ItemList",
  itemListElement: categories.map((c, i) => ({
    "@type": "ListItem",
    position: i + 1,
    name: c,
    url: absoluteUrl(categoryPath(c)),
  })),
});

export const buildCollectionPageSchema = (opts: {
  name: string;
  description: string;
  path: string;
  numberOfItems?: number;
}) => ({
  "@type": "CollectionPage",
  name: opts.name,
  description: opts.description,
  url: absoluteUrl(opts.path),
  inLanguage: "mk",
  isPartOf: { "@id": `${SITE_URL}/#website` },
  ...(opts.numberOfItems != null ? { numberOfItems: opts.numberOfItems } : {}),
});

export function buildProductSchema(detail: ProductDetail) {
  const { group, offers } = detail;
  const priced = offers.filter((o) => typeof o.price === "number");
  const inStock = priced.filter((o) => o.in_stock);
  const prices = (inStock.length ? inStock : priced).map((o) => o.price);
  const image = offers.find((o) => o.image)?.image ?? undefined;
  const brand = group.manufacturer_display_name || group.manufacturer;

  return {
    "@type": "Product",
    name: group.product_name || group.group_name,
    category: group.main_category,
    ...(image ? { image } : {}),
    ...(brand ? { brand: { "@type": "Brand", name: brand } } : {}),
    offers: {
      "@type": "AggregateOffer",
      priceCurrency: "MKD",
      lowPrice: prices.length ? Math.min(...prices) : 0,
      highPrice: prices.length ? Math.max(...prices) : 0,
      offerCount: offers.length,
      offers: offers.map((o) => {
        const safeUrl = safeExternalHref(o.link);
        return {
          "@type": "Offer",
          price: o.price,
          priceCurrency: "MKD",
          availability: o.in_stock
            ? "https://schema.org/InStock"
            : "https://schema.org/OutOfStock",
          seller: {
            "@type": "Organization",
            name: MARKET_INFO[o.market]?.name ?? o.market,
          },
          ...(safeUrl ? { url: safeUrl } : {}),
        };
      }),
    },
  };
}

export const HOME_FAQS: { question: string; answer: string }[] = [
  {
    question: "Што е CenaPlus?",
    answer:
      "CenaPlus е бесплатна веб-страница за споредба на цените на производи од македонски маркети. Ги собира јавно објавените ценовници, ги групира истите производи од различни маркети и ги прикажува цените една до друга.",
  },
  {
    question: "Кои маркети ги споредува CenaPlus?",
    answer:
      "CenaPlus ги следи Веро, КАМ, Стокомак, Жито Маркет, SPAR, Ramstore, Reptil, Kipper, ДИМ Маркет, Зур и Елида. BigShop е поддржан, но моментално е паузиран. За повеќе маркети се покриени продавниците во Скопје.",
  },
  {
    question: "Колку често се освежуваат цените?",
    answer:
      "Цените се освежуваат со редовно повторно собирање на јавните ценовници на маркетите. Датумот на последна промена се гледа на страницата на производот. Цената во продавница може да се разликува од објавената.",
  },
  {
    question: "Дали CenaPlus е бесплатен?",
    answer:
      "Да. CenaPlus е целосно бесплатен, без регистрација и без претплата. Кодот е јавно достапен на GitHub.",
  },
  {
    question: "Како се споредуваат и групираат производите?",
    answer:
      "Истиот производ од различни маркети се препознава според производителот, големината на пакувањето и сличноста на називот. Потоа сите понуди се ставаат во една група, па може да се види најевтината цена и колку се штеди.",
  },
  {
    question: "Може ли да купам производи преку CenaPlus?",
    answer:
      "Не. CenaPlus само ги споредува јавните ценовници и не продава производи. Кошничката е локален список за купување зачуван во вашиот прелистувач, кој ја збира вкупната цена по маркет.",
  },
];
