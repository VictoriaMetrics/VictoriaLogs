import { FC, useEffect, useMemo } from "preact/compat";
import { useFetchLogs } from "../../QueryPage/hooks/useFetchLogs";
import { useExtraFilters } from "../../../components/ExtraFilters/hooks/useExtraFilters";
import { useFieldFilter, useStreamFieldFilter } from "../hooks/useFieldFilter";
import QueryPageBody from "../../QueryPage/QueryPageBody/QueryPageBody";
import Alert from "../../../components/Main/Alert/Alert";
import { ExtraFilterOperator } from "../../../components/ExtraFilters/types";
import { useState } from "react";
import SelectLimit from "../../../components/Main/Pagination/SelectLimit/SelectLimit";
import "./style.scss";
import { Link, useSearchParams } from "react-router-dom";
import Button from "../../../components/Main/Button/Button";
import { CopyIcon, DoneIcon, ExternalLinkIcon } from "../../../components/Main/Icons";
import useCopyToClipboard from "../../../hooks/useCopyToClipboard";
import router from "../../../router";
import { getTenantSearchParams } from "../../../components/Configurators/GlobalSettings/TenantsConfiguration/utils";
import { escapeForLogsQLString } from "../../../utils/regexp";
import { filterToExpr } from "../../../components/ExtraFilters/utils/buildExprFromExtraFilters";
import { useTimePeriod } from "../../QueryPage/hooks/useTimePeriod";
import { TimeParams, TimePeriod } from "../../../types";
import { timeParamsToDateRange } from "../../../utils/time";
import { useFetchWithTenants } from "../../../hooks/useFetchWithTenants";
import { DEFAULT_TENANT_ID, LOGS_URL_PARAMS } from "../../../constants/logs";

const operator = ExtraFilterOperator.Equals;

const getQueryFromArray = (field: string, values: string[]) => {
  const escapeValues = values.map(v => `"${escapeForLogsQLString(v)}"`);
  return `${field}:in(\n${escapeValues.join(",\n")}\n)`;
};

interface Props {
  period: TimeParams;
}

const OverviewLogs: FC<Props> = ({ period }) => {
  const [searchParams] = useSearchParams();

  const { relativeTime, getUrlParams } = useTimePeriod();
  const { logs, isLoading, error, fetchLogs, abort } = useFetchLogs();
  const { extraParams } = useExtraFilters();
  const { fieldFilter, fieldValueFilters } = useFieldFilter();
  const { streamFieldFilter, streamFieldValueFilters } = useStreamFieldFilter();
  const { tenantRequestKey } = useFetchWithTenants();
  const copyToClipboard = useCopyToClipboard();

  const [copied, setCopied] = useState<boolean>(false);
  const [limit, setLimit] = useState(10);
  const hidePreviewLogs = useMemo(() => Boolean(searchParams.get("hide_logs")), [searchParams]);

  const query = useMemo(() => {
    const queryParts: string[] = [];

    if (streamFieldFilter && streamFieldValueFilters.length) {
      const filterByStream = getQueryFromArray(streamFieldFilter, streamFieldValueFilters);
      queryParts.push(filterByStream);
    } else if (streamFieldFilter) {
      const filterByStream = filterToExpr({ field: streamFieldFilter, value: "*", operator });
      queryParts.push(filterByStream);
    }

    if (fieldFilter && fieldValueFilters.length) {
      const filterByField = getQueryFromArray(fieldFilter, fieldValueFilters);
      queryParts.push(filterByField);
    } else if (fieldFilter) {
      const filterByField = filterToExpr({ field: fieldFilter, value: "*", operator });
      queryParts.push(filterByField);
    }

    const extraFieldsFilters = extraParams.getAll("extra_filters");
    const extraStreamFilters = extraParams.getAll("extra_stream_filters");
    const extraFilters = extraFieldsFilters.concat(extraStreamFilters);
    if (extraFilters.length) {
      queryParts.push(...extraFilters);
    }

    return queryParts.length ? queryParts.join("\n") : "*";
  }, [period, fieldFilter, fieldValueFilters, streamFieldFilter, streamFieldValueFilters, extraParams]);

  const linkToLogs = useMemo(() => {
    const nextPeriod: TimePeriod = timeParamsToDateRange(period);

    const params = new URLSearchParams({ query });
    const periodOptions = relativeTime ? { nextRelativeTime: relativeTime } : { nextPeriod };
    const timeParams = getUrlParams(periodOptions);

    timeParams.forEach((value, key) => {
      params.set(key, value);
    });

    const tenantParams = getTenantSearchParams(searchParams);

    if (tenantParams.get(LOGS_URL_PARAMS.TENANT_MODE) === "single" && !tenantParams.has(LOGS_URL_PARAMS.TENANT)) {
      tenantParams.set(LOGS_URL_PARAMS.TENANT, DEFAULT_TENANT_ID);
    }

    tenantParams.forEach((value, key) => params.append(key, value));

    return `${router.home}?${params.toString()}`;
  }, [query, period, relativeTime, searchParams]);

  const handleCopyQuery  = async () => {
    await copyToClipboard(query, "Query has been copied");
    setCopied(true);
  };

  useEffect(() => {
    abort();
    if (hidePreviewLogs) return;
    void fetchLogs({ query, period, limit });
  }, [query, period, limit, hidePreviewLogs, tenantRequestKey]);

  useEffect(() => {
    if (copied === null) return;
    const timeout = setTimeout(() => setCopied(false), 2000);
    return () => clearTimeout(timeout);
  }, [copied]);

  return (
    <div className="vm-overview-logs vm-block">
      <div className="vm-overview-logs-header">
        <span className="vm-title">Query:</span>
        <div className="vm-overview-logs-query">
          <p className="vm-overview-logs-query__expr">{query}</p>

        </div>
        <div className="vm-overview-logs-header__actions">
          <SelectLimit
            label="Limit"
            limit={limit}
            onChange={setLimit}
          />
          <Button
            size="small"
            variant="text"
            startIcon={copied ? <DoneIcon/> : <CopyIcon/>}
            onClick={handleCopyQuery}
          >
            {copied ? "Copied" : "Copy query"}
          </Button>
          <Link
            to={linkToLogs}
            target="_blank"
            rel="noreferrer"
          >
            <Button
              size="small"
              variant="text"
              startIcon={<ExternalLinkIcon/>}
            >
              Open query
            </Button>
          </Link>
        </div>
      </div>
      <div>
        {error && (
          <Alert
            title="Failed to load logs"
            variant="error"
          >
            {error}
          </Alert>
        )}
        {!error && (
          <QueryPageBody
            isPreview
            data={logs}
            period={period}
            isLoading={isLoading}
          />
        )}
      </div>
    </div>
  );
};

export default OverviewLogs;
