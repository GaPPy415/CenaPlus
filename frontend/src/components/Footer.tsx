import { Link } from "react-router-dom";
import { Github } from "lucide-react";
import BrandLogo from "@/components/BrandLogo";

const POPULAR_CATEGORIES = [
  "Млечни производи",
  "Овошје и зеленчук",
  "Месо и ладна трпеза",
  "Пекара",
  "Топли пијалоци",
  "Домашна хемија",
];
const linkClass =
  "rounded-sm text-muted-foreground transition-colors hover:text-foreground focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring";

const Footer = () => (
  <footer className="mt-16 border-t border-border bg-card">
    <div className="mx-auto grid w-full max-w-[1600px] gap-8 px-3 py-10 text-sm sm:grid-cols-2 sm:px-6 lg:grid-cols-3 xl:px-8">
      <div className="space-y-3">
        <BrandLogo />
        <p className="max-w-xs text-muted-foreground">
          Споредуваме цени од јавните ценовници на македонските маркети.
          Податоците се освежуваат секој ден.
        </p>
      </div>
      <nav aria-labelledby="footer-categories">
        <h2
          id="footer-categories"
          className="mb-3 font-heading text-base font-bold"
        >
          Популарни категории
        </h2>
        <ul className="space-y-2">
          {POPULAR_CATEGORIES.map((c) => (
            <li key={c}>
              <Link
                to={`/?category=${encodeURIComponent(c)}`}
                className={linkClass}
              >
                {c}
              </Link>
            </li>
          ))}
        </ul>
      </nav>
      <nav aria-labelledby="footer-links">
        <h2 id="footer-links" className="mb-3 font-heading text-base font-bold">
          Корисни врски
        </h2>
        <ul className="space-y-2">
          <li>
            <Link to="/" className={linkClass}>
              Почетна
            </Link>
          </li>
          <li>
            <Link to="/manufacturers" className={linkClass}>
              Производители
            </Link>
          </li>
          <li>
            <a
              href="https://github.com/GaPPy415/CenaPlus"
              target="_blank"
              rel="noopener noreferrer"
              className={`${linkClass} inline-flex items-center gap-2`}
            >
              <Github className="h-4 w-4" aria-hidden="true" /> GitHub
            </a>
          </li>
        </ul>
      </nav>
    </div>
    <div className="border-t border-border">
      <p className="mx-auto w-full max-w-[1600px] px-3 py-4 text-xs text-muted-foreground sm:px-6 xl:px-8">
        © {new Date().getFullYear()} CenaPlus. Цените може да се променат;
        проверете ја цената во маркетот.
      </p>
    </div>
  </footer>
);

export default Footer;
