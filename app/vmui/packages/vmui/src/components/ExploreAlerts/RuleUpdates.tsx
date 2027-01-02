import { FC } from "preact/compat";
import { AlertsRuleUpdate } from "../../types/alerts";
import { formatRequestDuration } from "../../utils/time";
import { formatTime } from "./helpers";

interface RuleUpdatesProps {
  updates: AlertsRuleUpdate[];
  maxUpdates: number;
}

const RuleUpdates: FC<RuleUpdatesProps> = ({ updates, maxUpdates }) => (
  <div className="vm-alerts-table-wrapper">
    <h3 className="vm-alerts-table__title">Last updates {updates.length}/{maxUpdates}</h3>
    <table className="vm-alerts-table">
      <thead>
        <tr>
          <th>Updated at</th>
          <th>Results returned</th>
          <th>Duration</th>
          <th>Evaluation timestamp</th>
        </tr>
      </thead>
      <tbody>
        {updates.map(update => (
          <tr key={update.time}>
            <td>{formatTime(update.time)}</td>
            <td>{update.samples}</td>
            <td>{formatRequestDuration(update.duration / 1e6)}</td>
            <td>{formatTime(update.at)}</td>
          </tr>
        ))}
      </tbody>
    </table>
  </div>
);

export default RuleUpdates;
