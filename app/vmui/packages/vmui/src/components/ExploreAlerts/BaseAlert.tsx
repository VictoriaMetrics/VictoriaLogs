import { FC } from "preact/compat";
import { ActiveAlert, AlertsGroup } from "../../types/alerts";
import { LabelBadges } from "./Badges/Badges";
import DetailsTable from "./DetailsTable/DetailsTable";
import QueryRow from "./QueryRow";
import { formatTime } from "./helpers";

interface BaseAlertProps {
  alert: ActiveAlert;
  group: AlertsGroup;
}

const BaseAlert: FC<BaseAlertProps> = ({ alert, group }) => (
  <>
    <DetailsTable
      rows={[
        ["Query", (
          <QueryRow
            key="query"
            query={alert.expression}
            time={alert.activeAt}
            group={group}
          />
        )],
        ["Active since", formatTime(alert.activeAt)],
        ["Value", alert.value],
        ["Labels", alert.labels && <LabelBadges labels={alert.labels}/>],
      ]}
    />
    <DetailsTable
      title="Annotations"
      rows={Object.entries(alert.annotations || {})}
    />
  </>
);

export default BaseAlert;
