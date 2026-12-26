import { FC } from "preact/compat";
import { AlertsGroup } from "../../types/alerts";
import { Badges, LabelBadges } from "./Badges/Badges";
import DetailsTable from "./DetailsTable/DetailsTable";
import { formatSeconds, formatTime } from "./helpers";

const BaseGroup: FC<{ group: AlertsGroup }> = ({ group }) => (
  <DetailsTable
    rows={[
      ["File", group.file],
      ["Interval", formatSeconds(group.interval)],
      ["Last evaluation", formatTime(group.lastEvaluation)],
      ["Eval offset", group.eval_offset && formatSeconds(group.eval_offset)],
      ["Eval delay", group.eval_delay && formatSeconds(group.eval_delay)],
      ["Concurrency", group.concurrency],
      ["Labels", group.labels && <LabelBadges labels={group.labels}/>],
      ["Params", group.params && <Badges items={group.params}/>],
      ["Headers", group.headers && <Badges items={group.headers}/>],
      ["Notifier headers", group.notifier_headers && <Badges items={group.notifier_headers}/>],
    ]}
  />
);

export default BaseGroup;
