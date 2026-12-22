import type { Logs, LogsFieldValues } from "../../../api/types";
import type { ExtraFilter } from "../../ExtraFilters/types";
import { FilterSidebarFieldsAlert, getFilterSidebarFieldsAlerts } from "../utils/getFilterSidebarFieldsAlert";
import {
  DEFAULT_FILTER_SIDEBAR_SORT,
  SIDEBAR_ITEMS_LIMIT,
  SIDEBAR_SEARCH_THRESHOLD
} from "../constants";
import { useMemo } from "preact/compat";
import { isStreamFilter } from "../../ExtraFilters/utils/isStreamFilter";
import { sortSidebarItems } from "../utils/sortSidebarItems";
import { filterSidebarItemsBySearch } from "../utils/filterSidebarItems";
import { FilterSidebarFieldsRequestState } from "./useFilterSidebarFieldsRequest";
import { getFieldsFromLogs } from "../utils/getFieldsFromLogs";
import { NOISE_FIELDS, STREAM_FIELDS } from "../../../constants/logFields";

type FilterSidebarFieldsState = {
  loading: boolean;
  fields: LogsFieldValues[];
  alerts: FilterSidebarFieldsAlert[];
  needsSearch: boolean;
  isLocalFields: boolean;
};

export type FilterSidebarFieldScope = "stream" | "field";

type FilterSidebarFieldsOptions = {
  scope: FilterSidebarFieldScope;
  extraFilters: ExtraFilter[];
  logs?: Logs[];
  search: string;
  request: FilterSidebarFieldsRequestState;
  excludedFields?: string[];
}

export const useFilterSidebarFields = (options: FilterSidebarFieldsOptions): FilterSidebarFieldsState => {
  const {
    serverFields,
    isServerSearch,
    isLoaded,
    loading,
    error,
    loadAll,
  } = options.request;

  const isStreamScope = options.scope === "stream";
  const isLocalFields = !isStreamScope && !isLoaded;
  const isReady = (isLoaded || isLocalFields) && !loading && !error;

  const sourceFields = useMemo(() => {
    const excludedFields = new Set([...NOISE_FIELDS, ...STREAM_FIELDS, ...(options.excludedFields ?? [])]);
    return isLocalFields
      ? getFieldsFromLogs(options.logs ?? [], excludedFields)
      : serverFields.filter(f => !excludedFields.has(f.value));
  }, [isLocalFields, options.logs, serverFields, options.excludedFields]);

  const isSearchRequired = isServerSearch && !options.search.trim();

  const missingSelectedFields: LogsFieldValues[] = useMemo(() => {
    const missingFields = options.extraFilters.filter(f =>
      (Boolean(isStreamFilter(f)) === isStreamScope) &&
      !sourceFields.some(v => v.value === f.field)
    );

    const uniqMissingFields = [...new Set(missingFields.map(f => f.field))];
    return uniqMissingFields.map(value => ({ value, hits: 0 }));
  }, [sourceFields, options.extraFilters, isStreamScope]);

  const allFields = useMemo(() => {
    return [...sourceFields, ...missingSelectedFields];
  }, [sourceFields, missingSelectedFields]);

  const fields = useMemo(() => {
    const targetFields = isServerSearch && options.search.trim() ? sourceFields : allFields;
    const sortedValues = sortSidebarItems(targetFields, DEFAULT_FILTER_SIDEBAR_SORT);
    return isServerSearch ? sortedValues : filterSidebarItemsBySearch(sortedValues, options.search);
  }, [allFields, sourceFields, options.search, isServerSearch]);

  const alerts = getFilterSidebarFieldsAlerts({
    error,
    isReady,
    isSearchRequired,
    fieldCount: fields.length,
    loadAll: isLocalFields ? loadAll : undefined,
    loading,
  });

  return {
    alerts,
    loading,
    fields: fields.slice(0, SIDEBAR_ITEMS_LIMIT),
    needsSearch: isServerSearch || allFields.length > SIDEBAR_SEARCH_THRESHOLD.field,
    isLocalFields,
  };
};
