import { useMemo } from "preact/compat";
import { useSearchParams } from "react-router-dom";
import { TenantMode } from "./useTenantMode";
import { ALL_TENANTS, LOGS_URL_PARAMS } from "../../../../../constants/logs";
import { getLegacyTenantSearchParams, saveTenantSelection } from "../utils";
export const useTenants = () => {
  const [searchParams, setSearchParams] = useSearchParams();

  const urlTenants = searchParams.getAll(LOGS_URL_PARAMS.TENANT);
  const legacyUrlTenants = getLegacyTenantSearchParams(searchParams).getAll(LOGS_URL_PARAMS.TENANT);

  // Memoize tenants to avoid unnecessary re-renders when the search params change but the tenants remain the same.
  const selectedTenants = urlTenants.length ? urlTenants : legacyUrlTenants;
  const tenantsStr = JSON.stringify(selectedTenants);
  const tenants = useMemo<string[]>(() => JSON.parse(tenantsStr), [tenantsStr]);
  const tenantsKey = tenants.includes(ALL_TENANTS) ? "" : tenants.toSorted().join(", ");

  const setTenants = (
    nextTenants: string[],
    tenantMode: TenantMode,
    options?: { replace?: boolean }
  ) => {
    const next = new URLSearchParams(searchParams);

    // Removes legacy parameters when updating the tenant selection.
    next.delete("accountID");
    next.delete("projectID");

    next.delete(LOGS_URL_PARAMS.TENANT);
    next.set(LOGS_URL_PARAMS.TENANT_MODE, tenantMode);

    nextTenants.forEach(tenant => next.append(LOGS_URL_PARAMS.TENANT, tenant));
    saveTenantSelection(nextTenants, tenantMode);
    setSearchParams(next, options);

    return nextTenants;
  };

  return {
    tenants,
    tenantsKey,
    setTenants,
  };
};
