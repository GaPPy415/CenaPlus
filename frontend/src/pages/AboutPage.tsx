import { Link } from "react-router-dom";
import { Github } from "lucide-react";
import { MARKET_INFO } from "@/lib/categories";
import {
  GITHUB_URL,
  HOME_FAQS,
  buildBreadcrumbSchema,
  buildFaqSchema,
  buildOrganizationSchema,
  useSeo,
} from "@/lib/seo";

const MARKETS: { key: string; source: string; scope: string; status: string }[] = [
  { key: "vero", source: "HTML ценовник", scope: "Според објавениот ценовник", status: "Активен" },
  { key: "kam", source: "PDF ценовник", scope: "Според објавениот ценовник", status: "Активен" },
  { key: "stokomak", source: "HTML ценовник", scope: "Според објавениот ценовник", status: "Активен" },
  { key: "zito", source: "HTML ценовник", scope: "Според објавениот ценовник", status: "Активен" },
  { key: "spar", source: "API", scope: "Продавници во Скопје", status: "Активен" },
  { key: "ramstore", source: "HTML ценовник", scope: "15 продавници во Скопје", status: "Активен" },
  { key: "reptil", source: "WooCommerce", scope: "Онлајн продавница", status: "Активен" },
  { key: "kipper", source: "AJAX ценовник", scope: "Продавници во Скопје", status: "Активен" },
  { key: "dim", source: "AJAX ценовник", scope: "Според објавениот ценовник", status: "Активен" },
  { key: "zur", source: "AJAX ценовник", scope: "Според објавениот ценовник", status: "Активен" },
  { key: "elida", source: "HTML ценовник", scope: "Според објавениот ценовник", status: "Активен" },
  { key: "bigshop", source: "WooCommerce", scope: "Онлајн продавница", status: "Моментално паузиран" },
];

const STEPS = [
  { title: "Собираме јавни ценовници", text: "Редовно ги читаме ценовниците што маркетите самите ги објавуваат." },
  { title: "Категоризираме и групираме", text: "Секој производ добива категорија, а истите производи од различни маркети се ставаат во иста група." },
  { title: "Ги споредуваме цените и акциите", text: "За секоја група ја покажуваме најевтината понуда, акциските цени и колку се штеди." },
  { title: "Составувате кошничка по маркет", text: "Во локалниот список за купување се гледа вкупната сума за секој маркет посебно." },
];

const ABOUT_FAQS = [
  ...HOME_FAQS,
  {
    question: "Дали цените секогаш се точни?",
    answer:
      "Цените доаѓаат од јавни ценовници и може да се променат или да заостануваат. Пред купување проверете ја цената во продавницата.",
  },
];

const DESCRIPTION =
  "CenaPlus е бесплатна споредба на цени од 12 македонски маркети. Дознајте како работи, кои маркети ги следиме и од каде доаѓаат податоците.";

const AboutPage = () => {
  useSeo({
    title: "За CenaPlus: споредба на цени во македонски маркети",
    description: DESCRIPTION,
    canonicalPath: "/za-nas",
    jsonLd: [
      {
        "@type": "WebPage",
        "@id": "https://cenaplus.net/za-nas#webpage",
        url: "https://cenaplus.net/za-nas",
        name: "За CenaPlus",
        description: DESCRIPTION,
        inLanguage: "mk",
        about: { "@id": "https://cenaplus.net/#organization" },
      },
      buildOrganizationSchema(),
      buildBreadcrumbSchema([
        { name: "Почетна", path: "/" },
        { name: "За нас", path: "/za-nas" },
      ]),
      buildFaqSchema(ABOUT_FAQS),
    ],
  });

  return (
    <main className="container mx-auto max-w-4xl px-4 py-10">
      <nav aria-label="Навигациска патека" className="text-sm text-muted-foreground">
        <Link to="/" className="hover:underline">Почетна</Link> / <span>За нас</span>
      </nav>

      <h1 className="mt-4 font-heading text-3xl font-bold text-foreground sm:text-4xl">
        За CenaPlus: споредба на цени во македонски маркети
      </h1>

      <section className="mt-8 rounded-xl border border-border bg-card p-5" aria-labelledby="what">
        <h2 id="what" className="font-heading text-xl font-semibold text-foreground">Што е CenaPlus?</h2>
        <p className="mt-2 max-w-prose leading-relaxed text-foreground">
          CenaPlus е бесплатна веб-страница што ги споредува цените на намирници и други производи од 12 македонски
          маркети. Ги собира јавно објавените ценовници, ги групира истите производи и ги прикажува една до друга,
          за брзо да ја најдете најевтината понуда и акциите.
        </p>
      </section>

      <section className="mt-10" aria-labelledby="markets">
        <h2 id="markets" className="font-heading text-xl font-semibold text-foreground">Кои маркети ги следиме</h2>
        <div className="mt-4 overflow-x-auto rounded-xl border border-border bg-card">
          <table className="w-full text-left text-sm">
            <caption className="sr-only">Маркети, извор на податоци и покриеност</caption>
            <thead className="border-b border-border bg-muted/50 text-muted-foreground">
              <tr>
                <th scope="col" className="px-4 py-3 font-medium">Маркет</th>
                <th scope="col" className="px-4 py-3 font-medium">Извор на податоци</th>
                <th scope="col" className="px-4 py-3 font-medium">Покриеност</th>
                <th scope="col" className="px-4 py-3 font-medium">Статус</th>
              </tr>
            </thead>
            <tbody>
              {MARKETS.map((m) => (
                <tr key={m.key} className="border-b border-border last:border-0">
                  <th scope="row" className="px-4 py-3 font-medium text-foreground">
                    <span className="inline-flex items-center gap-2">
                      <span
                        aria-hidden="true"
                        className="h-3 w-3 shrink-0 rounded-full"
                        style={{ backgroundColor: MARKET_INFO[m.key]?.color }}
                      />
                      {MARKET_INFO[m.key]?.name ?? m.key}
                    </span>
                  </th>
                  <td className="px-4 py-3 text-foreground">{m.source}</td>
                  <td className="px-4 py-3 text-foreground">{m.scope}</td>
                  <td className="px-4 py-3 text-foreground">{m.status}</td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
        <p className="mt-3 max-w-prose text-sm text-muted-foreground">
          BigShop е моментално паузиран и неговите цени не се освежуваат додека собирањето не се врати.
        </p>
      </section>

      <section className="mt-10" aria-labelledby="how">
        <h2 id="how" className="font-heading text-xl font-semibold text-foreground">Како работи</h2>
        <ol className="mt-4 space-y-3">
          {STEPS.map((s, i) => (
            <li key={s.title} className="flex gap-4 rounded-xl border border-border bg-card p-4">
              <span className="flex h-8 w-8 shrink-0 items-center justify-center rounded-full bg-accent font-heading font-bold text-primary">
                {i + 1}
              </span>
              <div>
                <h3 className="font-semibold text-foreground">{s.title}</h3>
                <p className="mt-1 max-w-prose text-sm text-muted-foreground">{s.text}</p>
              </div>
            </li>
          ))}
        </ol>
      </section>

      <section className="mt-10" aria-labelledby="faq">
        <h2 id="faq" className="font-heading text-xl font-semibold text-foreground">Често поставувани прашања</h2>
        <div className="mt-4 space-y-2">
          {ABOUT_FAQS.map((f) => (
            <details key={f.question} className="group rounded-xl border border-border bg-card px-4 py-3">
              <summary className="min-h-[24px] cursor-pointer font-medium text-foreground focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring">
                {f.question}
              </summary>
              <p className="mt-2 max-w-prose text-sm leading-relaxed text-muted-foreground">{f.answer}</p>
            </details>
          ))}
        </div>
      </section>

      <section className="mt-10 rounded-xl border border-border bg-card p-5" aria-labelledby="open">
        <h2 id="open" className="font-heading text-xl font-semibold text-foreground">Транспарентност и отворен код</h2>
        <p className="mt-2 max-w-prose text-sm leading-relaxed text-muted-foreground">
          Изворниот код на CenaPlus е јавен. Цените потекнуваат од јавни ценовници на маркетите, може да се променат
          во секое време и да се разликуваат од цената на полица. CenaPlus не продава производи и не е поврзан со
          маркетите.
        </p>
        <a
          href={GITHUB_URL}
          target="_blank"
          rel="noopener noreferrer"
          className="mt-4 inline-flex min-h-[44px] items-center gap-2 rounded-lg border border-border px-4 text-sm font-medium text-foreground hover:bg-accent focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring"
        >
          <Github className="h-4 w-4" aria-hidden="true" />
          Кодот на GitHub
        </a>
      </section>

      <div className="mt-10 text-center">
        <Link
          to="/"
          className="inline-flex min-h-[44px] items-center rounded-lg bg-primary px-6 text-sm font-medium text-primary-foreground hover:bg-primary/90 focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring"
        >
          Разгледај ги категориите
        </Link>
      </div>
    </main>
  );
};

export default AboutPage;

