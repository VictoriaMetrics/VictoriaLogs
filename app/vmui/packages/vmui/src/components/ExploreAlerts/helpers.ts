import router from "../../router";
import { AlertsGroup, AlertsRule } from "../../types/alerts";
import { getDurationFromMilliseconds, vmDate } from "../../utils/time";
import { DATE_TIME_FORMAT } from "../../constants/date";
import { getTenantSearchParams } from "../../hooks/useTenant";

export const formatSeconds = (seconds: number) => getDurationFromMilliseconds(seconds * 1000);

// vmalert returns 0001-01-01T00:00:00Z for rules, which weren't evaluated yet.
const isZeroTime = (time: string) => !time || time.startsWith("0001-");

export const formatTime = (time: string) => isZeroTime(time) ? "Never" : vmDate(time).tz().format(DATE_TIME_FORMAT);

export const getRuleState = ({ alerts, health, state }: AlertsRule) => {
  if (alerts?.length) return state;
  return health === "ok" ? state || "ok" : "unhealthy";
};

const countValues = (values: string[]) => values.reduce<Record<string, number>>((acc, value) => {
  acc[value] = (acc[value] || 0) + 1;
  return acc;
}, {});

/** Returns the number of rules per state */
export const getGroupStates = (rules: AlertsRule[]) => countValues(rules.map(getRuleState));

/** Returns the number of active alerts per state, or the rule state if there are no active alerts */
export const getRuleStates = (rule: AlertsRule) => {
  return countValues(rule.alerts?.length ? rule.alerts.map(a => a.state) : [getRuleState(rule)]);
};

interface RulesFilter {
  types: string[];
  states: string[];
  search: string;
}

export const filterGroups = (groups: AlertsGroup[], { types, states, search }: RulesFilter): AlertsGroup[] => {
  const needle = search.trim().toLowerCase();
  const isFound = (value: string) => value.toLowerCase().includes(needle);

  return groups
    .map(group => {
      const isGroupFound = isFound(group.name) || isFound(group.file);
      const rules = group.rules.filter(rule => (
        (!types.length || types.includes(rule.type)) &&
        (!states.length || states.includes(getRuleState(rule))) &&
        (isGroupFound || isFound(rule.name))
      ));
      return { ...group, rules };
    })
    .filter(({ rules }) => rules.length > 0);
};

const getGroupTenant = (group: AlertsGroup) => {
  const params = new URLSearchParams();
  group.headers?.forEach(header => {
    const [name, value] = header.split(":").map(s => s.trim());
    if (name.toLowerCase() === "accountid") params.set("accountID", value);
    if (name.toLowerCase() === "projectid") params.set("projectID", value);
  });
  return params;
};

/**
 * Returns a link to the Query page for the given rule query.
 * The link selects the same time range and tenant as vmalert used for the evaluation at the given time.
 */
export const getQueryLink = (query: string, time: string, group: AlertsGroup, currentParams: URLSearchParams) => {
  const groupTenant = getGroupTenant(group);
  const params = groupTenant.toString() ? groupTenant : getTenantSearchParams(currentParams);

  params.set("query", query);
  if (!isZeroTime(time)) {
    params.set("g0.range_input", formatSeconds(group.interval));
    params.set("g0.end_input", time);
    params.set("g0.relative_time", "none");
  }
  return `${router.home}?${params}`;
};

const ITEM_PARAMS = ["group_id", "rule_id", "alert_id"] as const;

type ItemParams = Partial<Record<typeof ITEM_PARAMS[number], string>>;

/** Selects the item shown in the modal and keeps the page filters */
export const setItemParams = (currentParams: URLSearchParams, item: ItemParams = {}) => {
  const params = new URLSearchParams(currentParams);
  ITEM_PARAMS.forEach(key => {
    const value = item[key];
    if (value) params.set(key, value);
    else params.delete(key);
  });
  return params;
};
