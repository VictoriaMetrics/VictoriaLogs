import { useCallback, useEffect, useMemo, useState } from "preact/compat";
import { useTenants } from "../components/Configurators/GlobalSettings/TenantsConfiguration/hooks/useTenants";
import { useExtraFilters } from "../components/ExtraFilters/hooks/useExtraFilters";
import { useHitsChartConfig } from "../pages/QueryPage/HitsPanel/hooks/useHitsChartConfig";
import { getFieldNamesCacheKey, useFetchFieldNames } from "../pages/OverviewPage/hooks/useFetchFieldNames";
import { useOverviewState } from "../state/overview/OverviewStateContext";
import useEventListener from "./useEventListener";
import { addRecentGroupByField, buildGroupByOptions, getRecentGroupByFields } from "../utils/groupByFields";
import { TimeParams } from "../types";
import { useFetchWithTenants } from "./useFetchWithTenants";

interface Options {
  query?: string;
  // Selectors with the same period share cached field names, so pass the page period instead of calling useTimePeriod().
  period: TimeParams;
  loadedFieldNames?: string[];
}

const EMPTY_FIELDS: string[] = [];

export const useGroupByFields = ({ query, period, loadedFieldNames = EMPTY_FIELDS }: Options) => {
  const { tenantsKey } = useTenants();
  const { tenantRequestKey } = useFetchWithTenants();

  const { extraParams } = useExtraFilters();
  const { start, end } = period;
  const { groupFieldHits: { value: groupBy, set: setGroupBy } } = useHitsChartConfig();
  const { fetchFieldNames, loading, error } = useFetchFieldNames();
  const { fieldNamesCache } = useOverviewState();

  // Use only the cache entry for the current params, so a response for other params can't appear.
  const cachedFieldNames = fieldNamesCache.get(getFieldNamesCacheKey({ period: { start, end }, query, extraParams }, tenantRequestKey));

  const [recentFields, setRecentFields] = useState<string[]>(() => getRecentGroupByFields(tenantsKey));

  const refreshRecentFields = useCallback(() => {
    setRecentFields(getRecentGroupByFields(tenantsKey));
  }, [tenantsKey]);

  useEffect(refreshRecentFields, [refreshRecentFields]);
  useEventListener("storage", refreshRecentFields);

  const loadFields = useCallback(() => {
    // Updating the latest result re-renders the Overview field names table, which may scroll the page and close the dropdown.
    void fetchFieldNames({ period: { start, end }, extraParams, skipNoiseFields: true, query, updateLatest: false });
  }, [start, end, extraParams.toString(), fetchFieldNames, query]);

  const selectField = useCallback((field: string) => {
    setGroupBy(field);
    setRecentFields(addRecentGroupByField(tenantsKey, field));
  }, [tenantsKey, setGroupBy]);

  const options = useMemo(() => {
    const fetchedFields = cachedFieldNames?.map(f => f.value) ?? EMPTY_FIELDS;
    return buildGroupByOptions({
      current: groupBy,
      recent: recentFields,
      loaded: loadedFieldNames,
      fetched: fetchedFields,
    });
  }, [groupBy, recentFields, loadedFieldNames, cachedFieldNames]);

  return {
    value: groupBy,
    options,
    isLoading: loading,
    error: error ? String(error) : "",
    loadFields,
    selectField,
  };
};
