import { TenantMode } from "./hooks/useTenantMode";
import { getFromStorage, saveToStorage } from "../../../../utils/storage";
import { ALL_TENANTS, DEFAULT_TENANT_ID, DEFAULT_TENANT_MODE, LOGS_URL_PARAMS } from "../../../../constants/logs";

const MODE_STORAGE_KEY = "TENANT_MODE";
const SELECTED_STORAGE_KEY = "LAST_SELECTED_TENANT_IDS";

export const isValidTenantMode = (mode: unknown): mode is TenantMode => {
  return mode === "single" || mode === "multitenant";
};

export const getStoredTenantMode = (): TenantMode => {
  const mode = getFromStorage(MODE_STORAGE_KEY);
  return isValidTenantMode(mode) ? mode : DEFAULT_TENANT_MODE;
};

export const getTenantModeRedirectSearch = (
  search: string,
  savedTenantIds: string[] = [],
  isInitialLocation: boolean = false
): string | undefined => {
  const params = new URLSearchParams(search);
  const originalSearch = params.toString();

  const modeFromUrl = params.get(LOGS_URL_PARAMS.TENANT_MODE);
  const mode = isValidTenantMode(modeFromUrl) ? modeFromUrl : getStoredTenantMode();

  if (mode !== modeFromUrl) {
    params.set(LOGS_URL_PARAMS.TENANT_MODE, mode);
  }

  const hasTenantInUrl = [LOGS_URL_PARAMS.TENANT, "accountID", "projectID"].some(key => params.has(key));

  if (isInitialLocation && !hasTenantInUrl) {
    if (mode === "single") {
      const tenantId = savedTenantIds.find(id => id !== ALL_TENANTS) ?? DEFAULT_TENANT_ID;
      params.set(LOGS_URL_PARAMS.TENANT, tenantId);
    } else {
      const tenantIds = savedTenantIds.length ? savedTenantIds : [ALL_TENANTS];
      tenantIds.forEach(id => params.append(LOGS_URL_PARAMS.TENANT, id));
    }
  }

  const nextSearch = params.toString();
  return nextSearch === originalSearch ? undefined : `?${nextSearch}`;
};

export const saveTenantSelection = (tenantIds: string[], mode: TenantMode): void => {
  saveToStorage(SELECTED_STORAGE_KEY, tenantIds);
  saveToStorage(MODE_STORAGE_KEY, mode);
};

export const getStoredTenantIds = (): string[] => {
  const value = getFromStorage(SELECTED_STORAGE_KEY);
  if (!Array.isArray(value)) return [];
  return value.filter((id): id is string => id === ALL_TENANTS || (typeof id === "string" && /^\d+:\d+$/.test(id)));
};

// Supports legacy accountID/projectID URLs used before tenant multi-select was introduced in November 2026.
export const getLegacyTenantSearchParams = (source: URLSearchParams): URLSearchParams => {
  const params = new URLSearchParams();
  const accountID = source.get("accountID");
  const projectID = source.get("projectID");

  if (accountID || projectID) {
    params.set(LOGS_URL_PARAMS.TENANT, `${accountID || "0"}:${projectID || "0"}`);
  }

  return params;
};

export const getTenantSearchParams = (source: URLSearchParams): URLSearchParams => {
  const tenants = source.getAll(LOGS_URL_PARAMS.TENANT);
  const tenantMode = source.get(LOGS_URL_PARAMS.TENANT_MODE);

  const params = tenants.length
    ? new URLSearchParams()
    : getLegacyTenantSearchParams(source);


  if (tenantMode) params.set(LOGS_URL_PARAMS.TENANT_MODE, tenantMode);

  tenants.forEach(tenant => params.append(LOGS_URL_PARAMS.TENANT, tenant));

  return params;
};

export const isEmptyTenantSelection = (mode: TenantMode, tenantIds: string[]) => {
  return mode === "multitenant" && tenantIds.length === 0;
};
