import { useEffect } from "react";
import type { ProductDetail } from "@/lib/api";
import { MARKET_INFO } from "@/lib/categories";

export const SITE_URL = "https://cenaplus.net";
export const SITE_NAME = "CenaPlus";
export const DEFAULT_OG_IMAGE = "https://cenaplus.net/og-image.svg";
export const GITHUB_URL = "https://github.com/GaPPy415/CenaPlus";

export interface SeoConfig {
  title: string;
  description: string;
  /** Site-relative path, e.g. "/?category=Млеко" */
  canonicalPath?: string;
  robots?: string;
  ogType?: string;
  ogImage?: string;
  jsonLd?: object | object[];
}

/** Compose an absolute URL from a site-relative path (encodes non-ASCII safely). */
export function absoluteUrl(path = "/"): string {
  const p = path.startsWith("/") ? path : `/${path}`;
  return encodeURI(`${SITE_URL}${p}`).replace(/%25([0-9A-F]{2})/g, "%$1");
}

/** Build a site-relative category path with proper encoding. */
export function categoryPath(main: string, sub?: string): string {
  let p = `/?category=${encodeURIComponent(main)}`;
  if (sub) p += `&sub=${encodeURIComponent(sub)}`;
  return p;
}

const LD_ATTR = "data-cenaplus-ld";

function upsertMeta(attr: "name" | "property", key: string, content: string) {
  let el = document.head.querySelector<HTMLMetaElement>(`meta[${attr}="${key}"]`);
  if (!el) {
    el = document.createElement("meta");
    el.setAttribute(attr, key);
    document.head.appendChild(el);
  }
  el.setAttribute("content", content);
}

function upsertCanonical(href: string) {
  let el = document.head.querySelector<HTMLLinkElement>('link[rel="canonical"]');
  if (!el) {
    el = document.createElement("link");
    el.setAttribute("rel", "canonical");
    document.head.appendChild(el);
  }
  el.setAttribute("href", href);
}

function removeLd() {
  document.head.querySelectorAll(`script[${LD_ATTR}]`).forEach((n) => n.remove());
}

export function applySeo(config: SeoConfig) {
  const url = absoluteUrl(config.canonicalPath ?? "/");
  const image = config.ogImage ?? DEFAULT_OG_IMAGE;
  document.title = config.title;
  upsertMeta("name", "description", config.description);
  upsertMeta("name", "robots", config.robots ?? "index, follow");
  upsertCanonical(url);
  upsertMeta("property", "og:title", config.title);
  upsertMeta("property", "og:description", config.description);
  upsertMeta("property", "og:url", url);
  upsertMeta("property", "og:type", config.ogType ?? "website");
  upsertMeta("property", "og:image", image);
  upsertMeta("property", "og:site_name", SITE_NAME);
  upsertMeta("property", "og:locale", "mk_MK");
  upsertMeta("name", "twitter:card", "summary_large_image");
  upsertMeta("name", "twitter:title", config.title);
  upsertMeta("name", "twitter:description", config.description);
  upsertMeta("name", "twitter:image", image);

  removeLd();
  if (config.jsonLd) {
    const nodes = Array.isArray(config.jsonLd) ? config.jsonLd : [config.jsonLd];
    const script = document.createElement("script");
    script.type = "application/ld+json";
    script.setAttribute(LD_ATTR, "true");
    script.textContent = JSON.stringify({ "@context": "https://schema.org", "@graph": nodes }).replace(
      /</g,
      "\\u003c",
    );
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

// ---------- Schema builders ----------

export function buildWebsiteSchema() {
  return {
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
  };
}

export function buildOrganizationSchema() {
  return {
    "@type": "Organization",
    "@id": `${SITE_URL}/#organization`,
    name: SITE_NAME,
    url: `${SITE_URL}/`,
    logo: `${SITE_URL}/favicon.svg`,
    sameAs: [GITHUB_URL],
  };
}

export function buildBreadcrumbSchema(items: { name: string; path: string }[]) {
  return {
    "@type": "BreadcrumbList",
    itemListElement: items.map((it, i) => ({
      "@type": "ListItem",
      position: i + 1,
      name: it.name,
      item: absoluteUrl(it.path),
    })),
  };
}

export function buildFaqSchema(faqs: { question: string; answer: string }[]) {
  return {
    "@type": "FAQPage",
    mainEntity: faqs.map((f) => ({
      "@type": "Question",
      name: f.question,
      acceptedAnswer: { "@type": "Answer", text: f.answer },
    })),
  };
}

export function buildCategoryItemListSchema(categories: string[]) {
  return {
    "@type": "ItemList",
    itemListElement: categories.map((c, i) => ({
      "@type": "ListItem",
      position: i + 1,
      name: c,
      url: absoluteUrl(categoryPath(c)),
    })),
  };
}

export function buildCollectionPageSchema(opts: {
  name: string;
  description: string;
  path: string;
  numberOfItems?: number;
}) {
  return {
    "@type": "CollectionPage",
    name: opts.name,
    description: opts.description,
    url: absoluteUrl(opts.path),
    inLanguage: "mk",
    isPartOf: { "@id": `${SITE_URL}/#website` },
    ...(opts.numberOfItems != null ? { numberOfItems: opts.numberOfItems } : {}),
  };
}

export function buildProductSchema(detail: ProductDetail) {
  const { group, offers } = detail;
  const name = group.product_name || group.group_name;
  const priced = offers.filter((o) => typeof o.price === "number");
  const inStock = priced.filter((o) => o.in_stock);
  const basis = inStock.length ? inStock : priced;
  const prices = basis.map((o) => o.price);
  const image = offers.find((o) => o.image)?.image ?? undefined;
  const brand = group.manufacturer_display_name || group.manufacturer;

  return {
    "@type": "Product",
    name,
    category: group.main_category,
    ...(image ? { image } : {}),
    ...(brand ? { brand: { "@type": "Brand", name: brand } } : {}),
    offers: {
      "@type": "AggregateOffer",
      priceCurrency: "MKD",
      lowPrice: prices.length ? Math.min(...prices) : 0,
      highPrice: prices.length ? Math.max(...prices) : 0,
      offerCount: offers.length,
      offers: offers.map((o) => ({
        "@type": "Offer",
        price: o.price,
        priceCurrency: "MKD",
        availability: o.in_stock ? "https://schema.org/InStock" : "https://schema.org/OutOfStock",
        seller: { "@type": "Organization", name: MARKET_INFO[o.market]?.name ?? o.market },
        ...(o.link ? { url: o.link } : {}),
      })),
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
