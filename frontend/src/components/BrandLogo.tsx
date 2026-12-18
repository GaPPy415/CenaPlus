import { useEffect, useState } from "react";
import { Store } from "lucide-react";
import { cn } from "@/lib/utils";

interface BrandLogoProps {
  className?: string;
  iconOnly?: boolean;
}

const BrandLogo = ({ className, iconOnly = false }: BrandLogoProps) => (
  <span className={cn("inline-flex items-center gap-2", className)}>
    <svg
      viewBox="0 0 32 32"
      className="h-7 w-7 shrink-0 text-primary"
      aria-hidden="true"
      focusable="false"
    >
      <path
        d="M4 5.5A1.5 1.5 0 0 1 5.5 4h9.8a3 3 0 0 1 2.1.88l9.7 9.7a3 3 0 0 1 0 4.24l-7.9 7.9a3 3 0 0 1-4.24 0l-9.7-9.7A3 3 0 0 1 4 15.3V5.5Z"
        fill="currentColor"
      />
      <circle cx="10" cy="10" r="2" fill="hsl(var(--card))" />
      <path
        d="M17.5 13v8M13.5 17h8"
        stroke="hsl(var(--card))"
        strokeWidth="2.4"
        strokeLinecap="round"
      />
    </svg>
    <span
      className={cn(
        "font-heading text-xl font-extrabold tracking-tight text-foreground",
        iconOnly && "sr-only",
      )}
    >
      CenaPlus
    </span>
  </span>
);

const AVATAR_SIZES = {
  xs: "h-5 w-5 rounded-full p-0.5 text-[10px]",
  sm: "h-7 w-7 rounded-md p-0.5 text-[11px]",
  md: "h-12 w-12 rounded-xl p-1.5 text-base shadow-sm",
  lg: "h-14 w-14 rounded-xl p-1.5 text-xl shadow-sm",
} as const;

export const BrandAvatar = ({
  logo,
  name,
  size = "md",
  fallback = "monogram",
  decorative = false,
}: {
  logo?: string | null;
  name: string;
  size?: keyof typeof AVATAR_SIZES;
  fallback?: "monogram" | "store";
  decorative?: boolean;
}) => {
  const [failed, setFailed] = useState(false);
  useEffect(() => {
    setFailed(false);
  }, [logo]);

  if (logo && !failed) {
    return (
      <span
        className={cn(
          "flex shrink-0 items-center justify-center overflow-hidden border border-border bg-white",
          AVATAR_SIZES[size],
        )}
      >
        <img
          src={logo}
          alt={decorative ? "" : name}
          aria-hidden={decorative || undefined}
          loading="lazy"
          onError={() => setFailed(true)}
          className="max-h-full max-w-full object-contain"
        />
      </span>
    );
  }
  if (fallback === "store") {
    return (
      <Store className="h-3.5 w-3.5 shrink-0 text-primary" aria-hidden="true" />
    );
  }
  const monogram = name.trim()
    ? Array.from(name.trim()).slice(0, 2).join("").toLocaleUpperCase("mk-MK")
    : "ПР";
  return (
    <span
      aria-hidden="true"
      className={cn(
        "flex shrink-0 items-center justify-center border border-primary/20 bg-accent font-heading font-bold text-accent-foreground",
        AVATAR_SIZES[size],
      )}
    >
      {monogram}
    </span>
  );
};

export default BrandLogo;
