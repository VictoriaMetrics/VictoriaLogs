import { useSearchParams } from "react-router-dom";
import { useCallback } from "preact/compat";
import { useTenants } from "./useTenants";
import { ALL_TENANTS, DEFAULT_TENANT_ID, LOGS_URL_PARAMS } from "../../../../../constants/logs";
import { getStoredTenantMode, isValidTenantMode } from "../utils";

export type TenantMode = "single" | "multitenant";

export const useTenantMode = (availableTenants?: string[]) => {
  const [searchParams] = useSearchParams();
  const { tenants, setTenants } = useTenants();

  const fromUrl = searchParams.get(LOGS_URL_PARAMS.TENANT_MODE);
  const tenantMode = isValidTenantMode(fromUrl) ? fromUrl : getStoredTenantMode();

  const setTenantMode = useCallback((mode: TenantMode): void => {
    if (mode === tenantMode) return;

    let nextTenants = tenants;

    if (mode === "single") {
      const selectedTenant = tenants.find(id => id !== ALL_TENANTS);
      nextTenants = [selectedTenant || availableTenants?.[0] || DEFAULT_TENANT_ID];
    }

    setTenants(nextTenants, mode, { replace: true });
  }, [tenantMode, tenants, availableTenants, setTenants]);

  return {
    tenantMode,
    setTenantMode
  };
};
