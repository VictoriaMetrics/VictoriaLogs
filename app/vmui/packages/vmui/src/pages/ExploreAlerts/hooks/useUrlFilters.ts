import { useCallback } from "preact/compat";
import { NavigateOptions, useSearchParams } from "react-router-dom";

/** Stores the filters in the URL, so the filtered page can be shared. */
export const useUrlFilters = () => {
  const [searchParams, setSearchParams] = useSearchParams();

  const setFilter = useCallback((key: string, values: string[], options?: NavigateOptions) => {
    setSearchParams(prev => {
      const next = new URLSearchParams(prev);
      next.delete(key);
      values.filter(Boolean).forEach(value => next.append(key, value));
      return next;
    }, options);
  }, [setSearchParams]);

  const search = searchParams.get("search") || "";
  const setSearch = useCallback((value: string) => setFilter("search", [value], { replace: true }), [setFilter]);

  const getFilter = (key: string) => searchParams.getAll(key);

  // Select calls onChange with the clicked value, or with an empty value when all the values must be cleared.
  const createToggleFilter = (key: string) => (value: string) => {
    const values = getFilter(key);
    if (!value) return setFilter(key, []);
    setFilter(key, values.includes(value) ? values.filter(v => v !== value) : [...values, value]);
  };

  return { search, setSearch, getFilter, createToggleFilter };
};
