import { useCallback, useEffect, useMemo, useState } from "preact/compat";
import { useQueryState } from "../../../state/query/QueryStateContext";
import { SIDEBAR_ITEMS_LIMIT } from "../constants";
import { useFetchStreamFieldNames } from "../../../pages/OverviewPage/hooks/useFetchStreamNames";
import { useDebounceCallback } from "../../../hooks/useDebounceCallback";
import { FilterSidebarFieldScope } from "./useFilterSidebarFields";
import { useFetchFieldNames } from "../../../pages/OverviewPage/hooks/useFetchFieldNames";
import { LogsFieldValues } from "../../../api/types";

type FilterSidebarFieldsRerquestOptions = {
  scope: FilterSidebarFieldScope;
  query: string;
  extraParams: URLSearchParams;
  search: string;
}

export type FilterSidebarFieldsRequestState = {
  serverFields: LogsFieldValues[];
  isServerSearch: boolean;
  isLoaded: boolean;
  loading: boolean;
  error: string | Error;
  loadAll: () => Promise<void>;
};

const useFetch = (isScopeStream: boolean) => {
  const streams = useFetchStreamFieldNames();
  const fields = useFetchFieldNames();
  const { loading, error, abort } = isScopeStream ? streams : fields;

  return {
    serverFields: isScopeStream ? streams.streamFieldNames : fields.fieldNames,
    fetchNames: isScopeStream ? streams.fetchStreamFieldNames : fields.fetchFieldNames,
    loading,
    error,
    abort,
  };
};

export const useFilterSidebarFieldsRequest = ({
  scope,
  query,
  extraParams,
  search,
}: FilterSidebarFieldsRerquestOptions): FilterSidebarFieldsRequestState => {
  const { appliedPeriod } = useQueryState();
  const isStreamScope = scope === "stream";
  const extraParamsKey = extraParams.toString();

  const {
    serverFields,
    fetchNames,
    loading,
    error,
    abort,
  } = useFetch(isStreamScope);

  const fetchParams = useMemo(() => {
    if (!appliedPeriod) return null;

    return {
      query,
      period: appliedPeriod,
      extraParams: extraParams,
      skipNoiseFields: true,
      skipStreamFields: true,
      ignorePipes: true,
      updateLatest: false,
    };
  }, [appliedPeriod, query, extraParamsKey]);

  const [isServerSearch, setIsServerSearch] = useState(false);
  const [isLoaded, setIsLoaded] = useState(false);
  const [requestedParams, setRequestedParams] = useState<typeof fetchParams>(null);

  const fetchFields = useCallback(async (filter?: string) => {
    if (!fetchParams) return;

    setRequestedParams(fetchParams);
    const data = await fetchNames({ ...fetchParams, filter });

    if (data === undefined) return;

    setIsLoaded(true);
    setIsServerSearch(!!filter?.trim() || data.length > SIDEBAR_ITEMS_LIMIT);
  }, [fetchNames, fetchParams]);

  const debouncedInitialLoad = useDebounceCallback(fetchFields, 300);
  const debouncedSearch = useDebounceCallback(fetchFields, 300);

  useEffect(() => {
    setIsLoaded(false);
    setIsServerSearch(false);
    setRequestedParams(null);

    if (isStreamScope) debouncedInitialLoad();

    return () => {
      debouncedInitialLoad.cancel();
      debouncedSearch.cancel();
      abort();
    };
  }, [isStreamScope, fetchFields, debouncedInitialLoad, debouncedSearch, abort]);

  useEffect(() => {
    const filter = search.trim();
    if (!isServerSearch) return;

    debouncedSearch(filter);

    return () => {
      debouncedSearch.cancel();
      abort();
    };
  }, [search, isServerSearch]);

  return {
    serverFields,
    isServerSearch,
    isLoaded,
    loading,
    error: requestedParams === fetchParams ? error : "",
    loadAll: () => fetchFields(search.trim()),
  };
};
