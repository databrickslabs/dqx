import { useTranslation } from "react-i18next";
import { ChevronDown, Play } from "lucide-react";
import { Button } from "@/components/ui/button";
import { DropdownMenu, DropdownMenuContent, DropdownMenuItem, DropdownMenuTrigger } from "@/components/ui/dropdown-menu";
import { Tooltip, TooltipContent, TooltipTrigger } from "@/components/ui/tooltip";
import { DEFAULT_RUN_SCAN_MODE, type ScanMode } from "@/lib/scan-mode";
import { cn } from "@/lib/utils";

interface RunSplitButtonProps {
  label: string;
  onRun: (scanMode: ScanMode) => void;
  compact?: boolean;
  disabled?: boolean;
}

/** Run split button for list pages: the main action runs incrementally, the menu offers Run full. */
export function RunSplitButton({ label, onRun, compact = false, disabled = false }: RunSplitButtonProps) {
  const { t } = useTranslation();
  const variant = compact ? "ghost" : "outline";
  const size = compact ? "h-7" : "h-7 text-xs";
  const main = (
    <Button
      variant={variant}
      size="sm"
      className={cn(size, "rounded-r-none", compact ? "w-7 p-0" : "gap-1")}
      aria-label={label}
      disabled={disabled}
      onClick={() => onRun(DEFAULT_RUN_SCAN_MODE)}
    >
      <Play className={compact ? "h-3.5 w-3.5" : "h-3 w-3"} />
      {!compact && label}
    </Button>
  );
  return (
    <div className="inline-flex">
      {compact ? (
        <Tooltip>
          <TooltipTrigger asChild>{main}</TooltipTrigger>
          <TooltipContent>{label}</TooltipContent>
        </Tooltip>
      ) : (
        main
      )}
      <DropdownMenu>
        <DropdownMenuTrigger asChild>
          <Button
            variant={variant}
            size="sm"
            className={cn(size, "rounded-l-none px-1", !compact && "border-l-0")}
            aria-label={t("scan.runMenuAria")}
            disabled={disabled}
          >
            <ChevronDown className="h-3 w-3" />
          </Button>
        </DropdownMenuTrigger>
        <DropdownMenuContent align="end">
          <DropdownMenuItem onSelect={() => onRun("full")}>{t("scan.runFull")}</DropdownMenuItem>
        </DropdownMenuContent>
      </DropdownMenu>
    </div>
  );
}
