import { cn } from "@/lib/utils";

/** Two side-by-side Results elements; when one is hidden the other takes the full width. */
export function PairGrid({ items }: { items: React.ReactNode[] }) {
  const shown = items.filter(Boolean);
  if (shown.length === 0) return null;
  return <div className={cn("grid gap-6", shown.length > 1 && "md:grid-cols-2")}>{shown}</div>;
}
