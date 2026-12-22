import { useCallback, useEffect, useMemo, useState } from "preact/compat";
import type { Logs } from "../../../api/types";
import { useDebounceCallback } from "../../../hooks/useDebounceCallback";
import { useQueryState } from "../../../state/query/QueryStateContext";
import { formatNumber } from "../../../utils/number";
import { ExtraFilter, ExtraFilterOperator } from "../../ExtraFilters/types";
import { buildExtraFilterParams } from "../../ExtraFilters/utils/buildExtraFilterParams";
import { isStreamFilter } from "../../ExtraFilters/utils/isStreamFilter";
import { SIDEBAR_ITEMS_LIMIT, SIDEBAR_SEARCH_THRESHOLD } from "../constants";
import type { FilterSidebarAlertProps } from "../FilterSidebarAlert/FilterSidebarAlert";
import { filterSidebarItemsBySearch } from "../utils/filterSidebarItems";
import { getFieldValuesFromLogs } from "../utils/getFieldsFromLogs";
import { sortSidebarItems } from "../utils/sortSidebarItems";
import { useFetchFilterValues } from "./useFetchFilterValues";
import type { FilterSidebarFieldScope } from "./useFilterSidebarFields";
import { useFilterSidebarSort } from "./useFilterSidebarSort";

type FilterSidebarFieldValuesOptions = {
  scope: FilterSidebarFieldScope;
  fieldName: string;
  query?: string;
  logs: Logs[];
  isLocalSource: boolean;
  extraFilters: ExtraFilter[];
  isValuesOpen: boolean;
  search: string;
};

export const useFilterSidebarFieldValues = ({
  scope,
  fieldName,
  query,
  logs,
  isLocalSource,
  extraFilters,
  isValuesOpen,
  search,
}: FilterSidebarFieldValuesOptions) => {
  const { appliedPeriod } = useQueryState();
  const { sort } = useFilterSidebarSort();
  const {
    fetchValues,
    values: serverValues,
    loading: serverLoading,
    error: serverError,
    abort,
    resetResult } = useFetchFilterValues(scope);
  const [isServerSearch, setIsServerSearch] = useState(false);
  const searchOnServer = !isLocalSource && isServerSearch;
  const loading = !isLocalSource && serverLoading;
  const error = isLocalSource ? "" : serverError;
  const isStreamScope = scope === "stream";

  const filtersByName = useMemo(() => extraFilters.filter(filter =>
    filter.field === fieldName && Boolean(isStreamFilter(filter)) === isStreamScope
  ), [extraFilters, fieldName, isStreamScope]);

  const extraParams = useMemo(() => buildExtraFilterParams(extraFilters.filter(filter =>
    filter.field !== fieldName || Boolean(isStreamFilter(filter)) !== isStreamScope
  )), [extraFilters, fieldName, isStreamScope]);
  const extraParamsKey = extraParams.toString();

  const loadValues = useCallback(async (filter?: string) => {
    if (!appliedPeriod || isLocalSource) return;

    const data = await fetchValues({ query, field: fieldName, period: appliedPeriod, extraParams, filter });
    if (data === undefined) return;
    if (!filter?.trim()) setIsServerSearch(data.length > SIDEBAR_ITEMS_LIMIT);
  }, [appliedPeriod, isLocalSource, fetchValues, query, fieldName, extraParamsKey]);

  const debouncedFetchValues = useDebounceCallback(loadValues, 300);
  const debouncedSearchValues = useDebounceCallback(loadValues, 300);

  useEffect(() => {
    setIsServerSearch(false);
    if (isLocalSource) {
      resetResult();
      return;
    }
    if (!isValuesOpen) return;

    debouncedFetchValues();

    return () => {
      debouncedFetchValues.cancel();
      abort();
    };
  }, [isLocalSource, isValuesOpen, loadValues, debouncedFetchValues, abort, resetResult]);

  useEffect(() => {
    if (!isValuesOpen || !searchOnServer) return;

    debouncedSearchValues(search.trim());

    return () => {
      debouncedSearchValues.cancel();
      abort();
    };
  }, [isValuesOpen, search, searchOnServer, debouncedSearchValues, abort]);

  const needsLocalValues = isValuesOpen || filtersByName.length > 0;
  const sourceValues = useMemo(() => {
    if (!isLocalSource) return serverValues;
    return needsLocalValues ? getFieldValuesFromLogs(logs, fieldName) : [];
  }, [fieldName, isLocalSource, logs, needsLocalValues, serverValues]);

  const allValues = useMemo(() => {
    const missingValues = filtersByName.filter(filter => {
      const isAnyValue = filter.value === "" && filter.operator === ExtraFilterOperator.NotEquals;
      return !isAnyValue && !sourceValues.some(item => item.value === filter.value);
    });
    const uniqueValues = new Set(missingValues.map(filter => filter.value));
    return [...sourceValues, ...Array.from(uniqueValues, value => ({ value, hits: 0 }))];
  }, [filtersByName, sourceValues]);

  const values = useMemo(() => {
    const targetValues = searchOnServer && search.trim() ? sourceValues : allValues;
    const sortedValues = sortSidebarItems(targetValues, sort);
    return searchOnServer ? sortedValues : filterSidebarItemsBySearch(sortedValues, search);
  }, [allValues, search, searchOnServer, sort, sourceValues]);

  const isLimitExceeded = sourceValues.length > SIDEBAR_ITEMS_LIMIT;

  const isReady = !loading && !error;
  let alert: FilterSidebarAlertProps | null = null;
  if (isReady && values.length > SIDEBAR_ITEMS_LIMIT) {
    alert = {
      variant: "warning",
      title: `Showing only ${formatNumber(SIDEBAR_ITEMS_LIMIT)} values`,
      message: "Search to narrow the results.",
    };
  } else if (isReady && (isLocalSource || !isLimitExceeded) && search.trim() && !values.length) {
    alert = { variant: "info", title: "No values found" };
  }

  return {
    filtersByName,
    loading,
    error,
    alert,
    needsSearch: searchOnServer || allValues.length > SIDEBAR_SEARCH_THRESHOLD.value || search.length > 0,
    values: values.slice(0, SIDEBAR_ITEMS_LIMIT),
  };
};
