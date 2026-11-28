import { cn } from "@/lib/utils";

interface BrandLogoProps {
  className?: string;
  /** Hide the wordmark and show the emblem only. */
  iconOnly?: boolean;
}

const BrandLogo = ({ className, iconOnly = false }: BrandLogoProps) => (
  <span className={cn("inline-flex items-center gap-2", className)}>
    <svg viewBox="0 0 32 32" className="h-7 w-7 shrink-0 text-primary" aria-hidden="true" focusable="false">
      <path
        d="M4 5.5A1.5 1.5 0 0 1 5.5 4h9.8a3 3 0 0 1 2.1.88l9.7 9.7a3 3 0 0 1 0 4.24l-7.9 7.9a3 3 0 0 1-4.24 0l-9.7-9.7A3 3 0 0 1 4 15.3V5.5Z"
        fill="currentColor"
      />
      <circle cx="10" cy="10" r="2" fill="hsl(var(--card))" />
      <path d="M17.5 13v8M13.5 17h8" stroke="hsl(var(--card))" strokeWidth="2.4" strokeLinecap="round" />
    </svg>
    <span
      className={cn(
        "font-heading text-xl font-extrabold tracking-tight text-foreground",
        iconOnly && "sr-only"
      )}
    >
      CenaPlus
    </span>
  </span>
);

export default BrandLogo;
