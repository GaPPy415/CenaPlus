// @vitest-environment jsdom
/* eslint-disable @typescript-eslint/no-explicit-any */
import { afterEach, describe, expect, it } from "vitest";
import { renderHook } from "@testing-library/react";
import { readFileSync } from "node:fs";
import { resolve } from "node:path";
import categoriesJson from "../../../shared/categories.json";
import type { ProductDetail } from "@/lib/api";
import {
  HOME_FAQS,
  buildBreadcrumbSchema,
  buildFaqSchema,
  buildProductSchema,
  buildWebsiteSchema,
  useSeo,
} from "@/lib/seo";
import { safeExternalHref } from "@/lib/utils";

const pub = (f: string) =>
  readFileSync(resolve(__dirname, "../../public", f), "utf8");

const detail = {
  group: {
    group_id: "g1",
    group_name: "Млеко",
    main_category: "Млечни производи",
    sub_category: "Млеко",
    product_name: "Млеко 1л",
    manufacturer: "bitola",
    manufacturer_display_name: "Млекара Битола",
  },
  offers: [
    {
      market: "vero",
      price: 50,
      in_stock: true,
      image: "https://x/i.jpg",
      link: "https://vero/p",
    },
    {
      market: "spar",
      price: 70,
      in_stock: true,
      image: null,
      link: "javascript:alert(1)",
    },
    { market: "ramstore", price: 90, in_stock: false, image: null, link: null },
  ],
} as unknown as ProductDetail;

describe("safeExternalHref", () => {
  it("allows only http(s) URLs", () => {
    expect(safeExternalHref("https://vero.mk/p")).toBe("https://vero.mk/p");
    expect(safeExternalHref(" HTTP://example.com ")).toBe("HTTP://example.com");
    expect(safeExternalHref("javascript:alert(1)")).toBeNull();
    expect(safeExternalHref("data:text/html,<script>")).toBeNull();
    expect(safeExternalHref(null)).toBeNull();
  });
});

describe("schema builders", () => {
  it("builds Product with AggregateOffer in MKD and strips unsafe links", () => {
    const p: any = buildProductSchema(detail);
    expect(p["@type"]).toBe("Product");
    expect(p.brand.name).toBe("Млекара Битола");
    expect(p.offers).toMatchObject({
      "@type": "AggregateOffer",
      priceCurrency: "MKD",
      lowPrice: 50,
      highPrice: 70,
      offerCount: 3,
    });
    expect(p.offers.offers[0].availability).toBe("https://schema.org/InStock");
    expect(p.offers.offers[2].availability).toBe(
      "https://schema.org/OutOfStock",
    );
    expect(p.offers.offers[0].seller.name).toBe("Веро");
    expect(p.offers.offers[0].url).toBe("https://vero/p");
    expect(p.offers.offers[1].url).toBeUndefined();
  });

  it("builds FAQPage, BreadcrumbList and WebSite", () => {
    expect(HOME_FAQS).toHaveLength(6);
    expect((buildFaqSchema(HOME_FAQS) as any).mainEntity).toHaveLength(6);
    const bc: any = buildBreadcrumbSchema([
      { name: "Почетна", path: "/" },
      { name: "Млеко", path: "/?category=Млеко" },
    ]);
    expect(bc.itemListElement[1].position).toBe(2);
    expect(bc.itemListElement[1].item).toContain("category=%D0%9C");
    const ws: any = buildWebsiteSchema();
    expect(ws.potentialAction.target.urlTemplate).toBe(
      "https://cenaplus.net/search?q={search_term_string}",
    );
  });
});

describe("useSeo", () => {
  afterEach(() => {
    document.head.innerHTML = "";
  });

  it("sets tags and removes JSON-LD on unmount", () => {
    const { unmount } = renderHook(() =>
      useSeo({
        title: "T",
        description: "D",
        canonicalPath: "/product?g_id=g1",
        jsonLd: buildWebsiteSchema(),
      }),
    );
    expect(document.title).toBe("T");
    expect(
      document.head
        .querySelector('meta[name="description"]')
        ?.getAttribute("content"),
    ).toBe("D");
    expect(
      document.head
        .querySelector('link[rel="canonical"]')
        ?.getAttribute("href"),
    ).toBe("https://cenaplus.net/product?g_id=g1");
    expect(
      document.head
        .querySelector('meta[property="og:locale"]')
        ?.getAttribute("content"),
    ).toBe("mk_MK");
    expect(
      document.head
        .querySelector('meta[name="twitter:card"]')
        ?.getAttribute("content"),
    ).toBe("summary_large_image");
    expect(
      JSON.parse(
        document.head.querySelector("script[data-cenaplus-ld]")!.textContent!,
      )["@graph"][0]["@type"],
    ).toBe("WebSite");
    unmount();
    expect(
      document.head.querySelectorAll("script[data-cenaplus-ld]"),
    ).toHaveLength(0);
  });

  it("does not duplicate meta tags across rerenders", () => {
    const { rerender } = renderHook(
      ({ t }) => useSeo({ title: t, description: "D" }),
      { initialProps: { t: "A" } },
    );
    rerender({ t: "B" });
    expect(document.title).toBe("B");
    expect(
      document.head.querySelectorAll('meta[name="description"]'),
    ).toHaveLength(1);
  });
});

describe("static SEO files", () => {
  it("sitemap lists all categories and subcategories", () => {
    const xml = pub("sitemap.xml");
    expect(Object.keys(categoriesJson)).toHaveLength(21);
    expect(Object.values(categoriesJson).flat()).toHaveLength(120);
    expect(xml.match(/<loc>[^<]*\?category=[^&<]*<\/loc>/g)).toHaveLength(21);
    expect(xml.match(/&amp;sub=/g)).toHaveLength(120);
    expect(xml).not.toContain("/za-nas");
  });

  it("robots.txt mentions AI bots, applies disallow rules to them, and lists the sitemap", () => {
    const r = pub("robots.txt");
    const [allowedGroup] = r.split(/\r?\n\r?\n/);
    for (const bot of [
      "GPTBot",
      "OAI-SearchBot",
      "ClaudeBot",
      "PerplexityBot",
      "Google-Extended",
    ])
      expect(allowedGroup).toContain(`User-agent: ${bot}`);
    expect(allowedGroup).toContain("Allow: /");
    expect(allowedGroup).toContain("Disallow: /api/");
    expect(allowedGroup).toContain("Disallow: /search");
    expect(r).toContain("User-agent: CCBot");
    expect(r).toContain("Sitemap: https://cenaplus.net/sitemap.xml");
  });
});
