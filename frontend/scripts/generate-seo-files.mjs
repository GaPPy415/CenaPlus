// Generates public/sitemap.xml and public/llms.txt from ../shared/categories.json.
// Usage: node scripts/generate-seo-files.mjs [--check]
import { readFileSync, writeFileSync, existsSync } from "node:fs";
import { dirname, resolve } from "node:path";
import { fileURLToPath } from "node:url";

const here = dirname(fileURLToPath(import.meta.url));
const publicDir = resolve(here, "../public");
const categories = JSON.parse(readFileSync(resolve(here, "../../shared/categories.json"), "utf8"));
const SITE = "https://cenaplus.net";

const xmlEscape = (s) =>
  s.replace(/&/g, "&amp;").replace(/</g, "&lt;").replace(/>/g, "&gt;").replace(/"/g, "&quot;");

const catUrl = (main, sub) =>
  `${SITE}/?category=${encodeURIComponent(main)}${sub ? `&sub=${encodeURIComponent(sub)}` : ""}`;

const urls = [
  { loc: `${SITE}/`, priority: "1.0" },
  { loc: `${SITE}/za-nas`, priority: "0.5" },
];
for (const [main, subs] of Object.entries(categories)) {
  urls.push({ loc: catUrl(main), priority: "0.8" });
  for (const sub of subs) urls.push({ loc: catUrl(main, sub), priority: "0.6" });
}

const sitemap =
  `<?xml version="1.0" encoding="UTF-8"?>\n` +
  `<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">\n` +
  urls
    .map((u) => `  <url>\n    <loc>${xmlEscape(u.loc)}</loc>\n    <priority>${u.priority}</priority>\n  </url>`)
    .join("\n") +
  `\n</urlset>\n`;

const markets = [
  ["Веро", "HTML ценовник"],
  ["КАМ", "PDF ценовник"],
  ["Стокомак", "HTML ценовник"],
  ["Жито Маркет", "HTML ценовник"],
  ["SPAR", "API (продавници во Скопје)"],
  ["Ramstore", "HTML ценовник (15 продавници во Скопје)"],
  ["Reptil", "WooCommerce"],
  ["Kipper", "AJAX ценовник (Скопје)"],
  ["ДИМ Маркет", "AJAX ценовник"],
  ["Зур", "AJAX ценовник"],
  ["Елида", "HTML ценовник"],
  ["BigShop", "WooCommerce (моментално паузиран)"],
];

const llms =
  `# CenaPlus\n\n` +
  `> CenaPlus е бесплатна веб-страница за споредба на цени на производи во 12 македонски маркети. ` +
  `Ги собира јавните ценовници, ги групира истите производи и ги прикажува цените една до друга. ` +
  `CenaPlus не продава производи; кошничката е локален список за купување.\n\n` +
  `## Маркети\n\n` +
  markets.map(([n, s]) => `- ${n}: ${s}`).join("\n") +
  `\n\n## Категории\n\n` +
  Object.entries(categories)
    .map(
      ([main, subs]) =>
        `- [${main}](${catUrl(main)}): ` + subs.map((s) => `[${s}](${catUrl(main, s)})`).join(", "),
    )
    .join("\n") +
  `\n\n## Главни страници\n\n` +
  `- [Почетна](${SITE}/): преглед на категории и производи\n` +
  `- [Пребарување](${SITE}/search?q=млеко): пребарување по производ или производител (/search?q=...)\n` +
  `- Производ (/product?g_id=...): сите понуди и цени за еден производ по маркет\n` +
  `- Производител (/manufacturer?manufacturer_name=...): сите производи на еден производител\n\n` +
  `## За нас\n\n` +
  `- [За CenaPlus](${SITE}/za-nas): што е CenaPlus, како работи и често поставувани прашања\n` +
  `- [Изворен код](https://github.com/GaPPy415/CenaPlus): отворен код на GitHub\n`;

const files = { "sitemap.xml": sitemap, "llms.txt": llms };
const check = process.argv.includes("--check");
let stale = false;
for (const [name, content] of Object.entries(files)) {
  const p = resolve(publicDir, name);
  if (check) {
    const cur = existsSync(p) ? readFileSync(p, "utf8") : null;
    if (cur !== content) {
      console.error(`${name} is stale; run: node scripts/generate-seo-files.mjs`);
      stale = true;
    }
  } else {
    writeFileSync(p, content);
    console.log(`wrote public/${name}`);
  }
}
if (stale) process.exit(1);
