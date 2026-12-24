import { describe, expect, it } from "vitest";
import { ActiveAlert, AlertsGroup, AlertsRule } from "../../types/alerts";
import { filterGroups, getQueryLink, getRuleState, getRuleStates, setItemParams } from "./helpers";

const getRule = (rule: Partial<AlertsRule>) => ({ name: "", state: "", health: "ok", type: "alerting", ...rule }) as AlertsRule;
const getGroup = (group: Partial<AlertsGroup>) => ({ name: "", file: "", interval: 60, rules: [], ...group }) as AlertsGroup;
const alerts = [{ state: "firing" }, { state: "firing" }, { state: "pending" }] as ActiveAlert[];

describe("getRuleState", () => {
  it("returns inactive for a healthy alerting rule without results", () => {
    // VictoriaLogs doesn't return the number of fetched series, so the missing number must not be treated as `no match`.
    expect(getRuleState(getRule({ state: "inactive" }))).toBe("inactive");
  });

  it("returns ok for a healthy recording rule", () => {
    expect(getRuleState(getRule({ type: "recording" }))).toBe("ok");
  });

  it("returns unhealthy when the last evaluation failed", () => {
    expect(getRuleState(getRule({ state: "inactive", health: "err" }))).toBe("unhealthy");
  });

  it("keeps firing when the last evaluation failed while there are active alerts", () => {
    expect(getRuleState(getRule({ state: "firing", health: "err", alerts }))).toBe("firing");
  });
});

describe("getRuleStates", () => {
  it("counts active alerts per state", () => {
    expect(getRuleStates(getRule({ state: "firing", alerts }))).toEqual({ firing: 2, pending: 1 });
  });

  it("returns the rule state when there are no active alerts", () => {
    expect(getRuleStates(getRule({ state: "inactive" }))).toEqual({ inactive: 1 });
  });
});

describe("filterGroups", () => {
  const groups = [
    getGroup({
      name: "Nginx",
      file: "/etc/rules.yml",
      rules: [
        getRule({ name: "TooManyErrors", state: "firing", alerts }),
        getRule({ name: "requests:rate", type: "recording" }),
      ],
    }),
  ];
  const getRuleNames = (types: string[], states: string[], search: string) => (
    filterGroups(groups, { types, states, search }).flatMap(({ rules }) => rules.map(({ name }) => name))
  );

  it("returns all the rules without filters", () => {
    expect(getRuleNames([], [], "")).toEqual(["TooManyErrors", "requests:rate"]);
  });

  it("filters by type and state", () => {
    expect(getRuleNames(["recording"], [], "")).toEqual(["requests:rate"]);
    expect(getRuleNames([], ["firing"], "")).toEqual(["TooManyErrors"]);
    expect(getRuleNames(["recording"], ["firing"], "")).toEqual([]);
  });

  it("searches by rule, group and file name", () => {
    expect(getRuleNames([], [], " toomany ")).toEqual(["TooManyErrors"]);
    expect(getRuleNames([], [], "nginx")).toHaveLength(2);
    expect(getRuleNames([], [], "rules.yml")).toHaveLength(2);
  });
});

describe("getQueryLink", () => {
  const query = "error | stats by (app) count() hits | filter hits:>10";
  const getLinkParams = (time: string, group: AlertsGroup, currentParams = "") => {
    const link = getQueryLink(query, time, group, new URLSearchParams(currentParams));
    return Object.fromEntries(new URLSearchParams(link.split("?")[1]));
  };

  it("selects the time range used by vmalert", () => {
    expect(getLinkParams("2026-12-25T00:17:00Z", getGroup({}))).toEqual({
      query,
      "g0.range_input": "1m",
      "g0.end_input": "2026-12-25T00:17:00Z",
      "g0.relative_time": "none",
    });
  });

  it("uses the default time range for the rule, which wasn't evaluated yet", () => {
    expect(getLinkParams("0001-01-01T00:00:00Z", getGroup({}))).toEqual({ query });
  });

  it("uses the tenant from the group headers", () => {
    const group = getGroup({ headers: ["AccountID: 5", "ProjectID: 7"] });
    expect(getLinkParams("", group, "accountID=1")).toEqual({ query, accountID: "5", projectID: "7" });
  });

  it("uses the current tenant when the group has no tenant", () => {
    expect(getLinkParams("", getGroup({}), "accountID=1&search=foo")).toEqual({ query, accountID: "1" });
  });
});

describe("setItemParams", () => {
  it("replaces the selected item and keeps the filters", () => {
    const params = new URLSearchParams("state=firing&group_id=1&rule_id=2");
    expect(setItemParams(params, { group_id: "1", alert_id: "3" }).toString()).toBe("state=firing&group_id=1&alert_id=3");
    expect(setItemParams(params).toString()).toBe("state=firing");
  });
});
