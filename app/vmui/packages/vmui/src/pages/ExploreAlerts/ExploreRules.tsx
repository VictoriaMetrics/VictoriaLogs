import { FC, useMemo } from "preact/compat";
import { useSearchParams } from "react-router-dom";
import classNames from "classnames";
import { getGroupsUrl } from "../../api/explore-alerts";
import { AlertsGroup } from "../../types/alerts";
import { useAppState } from "../../state/common/StateContext";
import { useTimeState } from "../../state/time/TimeStateContext";
import Accordion from "../../components/Main/Accordion/Accordion";
import Alert from "../../components/Main/Alert/Alert";
import LineLoader from "../../components/Main/LineLoader/LineLoader";
import AlertsFilters, { FilterSelect } from "../../components/ExploreAlerts/AlertsFilters/AlertsFilters";
import BaseRule from "../../components/ExploreAlerts/BaseRule";
import ItemHeader, { DetailsLink } from "../../components/ExploreAlerts/ItemHeader/ItemHeader";
import {
  filterGroups,
  getGroupStates,
  getRuleState,
  getRuleStates,
  setItemParams
} from "../../components/ExploreAlerts/helpers";
import ExploreItem from "./ExploreItem";
import { useFetchVmalert } from "./hooks/useFetchVmalert";
import { useUrlFilters } from "./hooks/useUrlFilters";
import "./style.scss";

const RULE_TYPES = ["alerting", "recording"];

interface GroupsResponse {
  data: { groups: AlertsGroup[] };
}

const ExploreRules: FC = () => {
  useTimeState(); // Update the displayed time when the timezone changes.
  const { serverUrl } = useAppState();
  const [searchParams] = useSearchParams();
  const { data, error, isLoading, refresh } = useFetchVmalert<GroupsResponse>(getGroupsUrl(serverUrl));
  const { search, setSearch, getFilter, createToggleFilter } = useUrlFilters();

  const groups = data?.data.groups || [];
  const types = getFilter("type");
  const states = getFilter("state");

  const allStates = useMemo(() => (
    [...new Set(groups.flatMap(({ rules }) => rules.map(getRuleState)))].sort()
  ), [data]);

  const filteredGroups = filterGroups(groups, { types, states, search });

  return (
    <div className="vm-alerts">
      {isLoading && <LineLoader/>}
      <AlertsFilters
        search={search}
        searchPlaceholder="Filter by rule, group or file name"
        onChangeSearch={setSearch}
        onRefresh={refresh}
      >
        <FilterSelect
          label="Rule type"
          values={types}
          list={RULE_TYPES}
          onChange={createToggleFilter("type")}
        />
        <FilterSelect
          label="State"
          values={states}
          list={allStates}
          onChange={createToggleFilter("state")}
        />
      </AlertsFilters>

      {error && <Alert variant="error">{error}</Alert>}
      {data && !filteredGroups.length && <Alert variant="info">No rules found</Alert>}

      {filteredGroups.map(group => (
        <div
          className="vm-block vm-block_empty-padding vm-alerts-group"
          key={group.id}
        >
          <Accordion
            title={(
              <ItemHeader
                type="group"
                name={group.name}
                description={group.file}
                states={getGroupStates(group.rules)}
              >
                <DetailsLink params={setItemParams(searchParams, { group_id: group.id })}/>
              </ItemHeader>
            )}
          >
            {group.rules.map(rule => (
              <div
                className={classNames("vm-alerts-rule", `vm-alerts-rule_${getRuleState(rule)}`)}
                key={rule.id}
              >
                <Accordion
                  title={(
                    <ItemHeader
                      type={rule.type}
                      name={rule.name}
                      states={getRuleStates(rule)}
                    >
                      <DetailsLink params={setItemParams(searchParams, { group_id: group.id, rule_id: rule.id })}/>
                    </ItemHeader>
                  )}
                >
                  <BaseRule
                    rule={rule}
                    group={group}
                  />
                </Accordion>
              </div>
            ))}
          </Accordion>
        </div>
      ))}

      {data && <ExploreItem groups={groups}/>}
    </div>
  );
};

export default ExploreRules;
