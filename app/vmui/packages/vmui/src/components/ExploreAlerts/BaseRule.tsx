import { FC } from "preact/compat";
import { useSearchParams } from "react-router-dom";
import { getRuleUrl } from "../../api/explore-alerts";
import { useFetchVmalert } from "../../pages/ExploreAlerts/hooks/useFetchVmalert";
import { useAppState } from "../../state/common/StateContext";
import { AlertsGroup, AlertsRule, AlertsRuleWithUpdates } from "../../types/alerts";
import Alert from "../Main/Alert/Alert";
import { LabelBadges, StateBadges } from "./Badges/Badges";
import DetailsTable from "./DetailsTable/DetailsTable";
import { DetailsLink } from "./ItemHeader/ItemHeader";
import QueryRow from "./QueryRow";
import RuleUpdates from "./RuleUpdates";
import { formatSeconds, formatTime, setItemParams } from "./helpers";

interface BaseRuleProps {
  rule: AlertsRule;
  group: AlertsGroup;
  showUpdates?: boolean;
}

const BaseRule: FC<BaseRuleProps> = ({ rule, group, showUpdates = false }) => {
  const { serverUrl } = useAppState();
  const [searchParams] = useSearchParams();

  // The history of evaluations isn't returned in the list of groups, so it is fetched separately.
  const { data, error } = useFetchVmalert<AlertsRuleWithUpdates>(getRuleUrl(serverUrl, group.id, rule.id));
  const updates = data?.updates || [];

  return (
    <>
      <DetailsTable
        rows={[
          ["Query", (
            <QueryRow
              key="query"
              query={rule.query}
              // vmalert evaluates rules with a delay, so the evaluation timestamp is older than lastEvaluation.
              time={updates[0]?.at || rule.lastEvaluation}
              group={group}
            />
          )],
          ["For", rule.duration && formatSeconds(rule.duration)],
          ["Keep firing for", rule.keep_firing_for && formatSeconds(rule.keep_firing_for)],
          ["Last evaluation", formatTime(rule.lastEvaluation)],
          ["Last error", rule.lastError && (
            <Alert
              key="error"
              variant="error"
            >
              {rule.lastError}
            </Alert>
          )],
          ["Labels", rule.labels && <LabelBadges labels={rule.labels}/>],
        ]}
      />
      <DetailsTable
        title="Annotations"
        rows={Object.entries(rule.annotations || {})}
      />
      {!!rule.alerts?.length && (
        <div className="vm-alerts-table-wrapper">
          <h3 className="vm-alerts-table__title">Alerts</h3>
          <table className="vm-alerts-table">
            <thead>
              <tr>
                <th>Active since</th>
                <th>State</th>
                <th>Value</th>
                <th>Labels</th>
                <th/>
              </tr>
            </thead>
            <tbody>
              {rule.alerts.map(alert => (
                <tr key={alert.id}>
                  <td>{formatTime(alert.activeAt)}</td>
                  <td><StateBadges states={{ [alert.state]: 1 }}/></td>
                  <td>{alert.value}</td>
                  <td><LabelBadges labels={alert.labels || {}}/></td>
                  <td><DetailsLink params={setItemParams(searchParams, { group_id: group.id, alert_id: alert.id })}/></td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      )}
      {showUpdates && error && <Alert variant="error">{error}</Alert>}
      {showUpdates && !!updates.length && (
        <RuleUpdates
          updates={updates}
          maxUpdates={data?.max_updates_entries || 0}
        />
      )}
    </>
  );
};

export default BaseRule;
