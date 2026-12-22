import type { FilterSidebarAlertProps } from "../FilterSidebarAlert/FilterSidebarAlert";
import { formatNumber } from "../../../utils/number";
import { SIDEBAR_ITEMS_LIMIT } from "../constants";

export type FilterSidebarFieldsAlert = FilterSidebarAlertProps;

type GetFilterSidebarFieldsAlertParams = {
  error: string | Error;
  isReady: boolean;
  isSearchRequired: boolean;
  fieldCount: number;
  loadAll?: () => void;
  loading: boolean;
};

export const getFilterSidebarFieldsAlerts = ({
  error,
  isReady,
  isSearchRequired,
  fieldCount,
  loadAll,
  loading,
}: GetFilterSidebarFieldsAlertParams): FilterSidebarFieldsAlert[] => {
  const alerts: FilterSidebarFieldsAlert[] = [];

  if (error) {
    alerts.push({
      variant: "error",
      title: "Failed to load fields",
      message: error,
    });
  }

  if (loadAll) {
    alerts.push({
      variant: "warning",
      title: "Showing fields from loaded logs",
      action: { label: "Load all", onClick: loadAll, disabled: loading },
    });
  }

  if (!isReady) return alerts;

  if (fieldCount > SIDEBAR_ITEMS_LIMIT) {
    alerts.push({
      variant: "warning",
      title: `Showing only ${formatNumber(SIDEBAR_ITEMS_LIMIT)} of ${fieldCount} fields`,
      message: "Search to narrow the results.",
    });
  }

  if (fieldCount === 0 && !isSearchRequired) {
    alerts.push({
      variant: "info",
      title: "No fields found",
    });
  }

  return alerts;
};
