import { DATE_TIME_FORMAT } from "./date";
import { getIsMobile } from "../hooks/useDeviceDetect";
import { MSG_FIELD, STREAM_FIELD, STREAM_ID_FIELD, TIME_FIELD } from "./logFields";
import { TenantMode } from "../components/Configurators/GlobalSettings/TenantsConfiguration/hooks/useTenantMode";

export const LOGS_STREAM_CONTEXT_KEYS = [STREAM_ID_FIELD, TIME_FIELD];
export const LOGS_DOCS_URL = "https://docs.victoriametrics.com/victorialogs";

export const LOGS_DEFAULT_LIMIT = 50;
export const LOGS_CONFIRM_THRESHOLD = 1000;
export const LOGS_MAX_LIMIT = 10000;

export const LOGS_LIMIT_HITS = 5;

export const LOGS_BAR_COUNT_DEFAULT = getIsMobile() ? 24 : 96;
export const LOGS_INTERVALS_COUNT = 7;

export const WITHOUT_GROUPING = "none";

export const GROUP_BY_RECENT_LIMIT = 10;

// Default values for the logs configurators.
export const LOGS_GROUP_BY = WITHOUT_GROUPING;
export const LOGS_DISPLAY_FIELDS = MSG_FIELD;
export const LOGS_DATE_FORMAT = DATE_TIME_FORMAT;

// URL parameters for the logs page.
export const LOGS_URL_PARAMS = {
  QUERY: "query",
  LIMIT: "limit",
  GROUP_BY: "groupBy",
  DISPLAY_FIELDS: "displayFields",
  NO_WRAP_LINES: "noWrapLines",
  COMPACT_GROUP_HEADER: "compactGroupHeader",
  ROWS_PER_PAGE: "rows_per_page",
  COLUMNS: "columns",
  TENANT: "tenant",
  TENANT_MODE: "tenant_mode",
};

// Maximum values for the logs autocomplete.
export const MAX_QUERY_FIELDS = 1;
export const MAX_QUERIES_HISTORY = 25;

// Default fields for the table.
export const DEFAULT_COMMON_FIELDS = [TIME_FIELD, MSG_FIELD];
export const DEFAULT_STREAM_FIELDS = [STREAM_FIELD];

// Hits chart labels.
export const OTHER_HITS_LABEL = "other fields";
export const LOADING_HITS_LABEL = "__vmui_loading_hits__";

// Default tenant ID for single-tenant mode.
export const DEFAULT_TENANT_ID = "0:0";
export const ALL_TENANTS = "all";

export const DEFAULT_TENANT_MODE: TenantMode = "single";
