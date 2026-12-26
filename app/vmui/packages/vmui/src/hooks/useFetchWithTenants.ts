import { useTenants } from "../components/Configurators/GlobalSettings/TenantsConfiguration/hooks/useTenants";
import { useCallback } from "preact/compat";
import { useTenantMode } from "../components/Configurators/GlobalSettings/TenantsConfiguration/hooks/useTenantMode";
import { ALL_TENANTS, DEFAULT_TENANT_ID } from "../constants/logs";
import { isEmptyTenantSelection } from "../components/Configurators/GlobalSettings/TenantsConfiguration/utils";

type TenantRequestInit = Omit<RequestInit, "body" | "method"> & {
  method: "POST";
  body?: URLSearchParams;
};

export type FetchWithTenants = (
  input: string | URL,
  init: TenantRequestInit,
) => Promise<Response>;

export const useFetchWithTenants = () => {
  const { tenants, tenantsKey } = useTenants();
  const { tenantMode } = useTenantMode();
  const isMultitenant = tenantMode === "multitenant";
  const isAllSelected = tenants.includes(ALL_TENANTS);
  const singleTenant = tenants.find(tenant => tenant !== ALL_TENANTS) || DEFAULT_TENANT_ID;

  const isTenantSelectionEmpty = isEmptyTenantSelection(tenantMode, tenants);

  const tenantRequestKey = isMultitenant
    ? `Tenants: ${isAllSelected ? "select all" : tenantsKey || "no selection"}`
    : `Tenant: ${singleTenant}`;

  const fetchWithTenants = useCallback<FetchWithTenants>(async (input, init) => {
    const url = new URL(input, document.baseURI);
    const headers = new Headers(init.headers);
    const body = new URLSearchParams(init.body);

    if (!isMultitenant) {
      const [accountID, projectID] = singleTenant.split(":");
      headers.set("AccountID", accountID);
      headers.set("ProjectID", projectID);
    } else {
      headers.set("AccountID", "multitenant");
      if (tenants.length && !isAllSelected) {
        url.searchParams.set("tenant_ids", tenants.join(","));
      }
    }

    if (isTenantSelectionEmpty) {
      throw new DOMException("Select at least one tenant", "AbortError");
    }

    return fetch(url, { ...init, headers, body });
  }, [tenants, isMultitenant, isAllSelected, singleTenant]);

  return {
    fetchWithTenants,
    isMultitenant,
    tenantRequestKey,
    isTenantSelectionEmpty
  };
};
