import { FC, ReactNode } from "preact/compat";
import { useSearchParams } from "react-router-dom";
import { AlertsGroup } from "../../types/alerts";
import Alert from "../../components/Main/Alert/Alert";
import Modal from "../../components/Main/Modal/Modal";
import BaseAlert from "../../components/ExploreAlerts/BaseAlert";
import BaseGroup from "../../components/ExploreAlerts/BaseGroup";
import BaseRule from "../../components/ExploreAlerts/BaseRule";
import ItemHeader, { CopyLinkButton } from "../../components/ExploreAlerts/ItemHeader/ItemHeader";
import { getGroupStates, getRuleStates, setItemParams } from "../../components/ExploreAlerts/helpers";

interface ItemContent {
  header: ReactNode;
  body: ReactNode;
}

const getItemContent = (groups: AlertsGroup[], params: URLSearchParams): ItemContent | null => {
  const ruleId = params.get("rule_id");
  const alertId = params.get("alert_id");
  const group = groups.find(g => g.id === params.get("group_id"));
  if (!group) return null;

  if (ruleId) {
    const rule = group.rules.find(r => r.id === ruleId);
    return rule ? {
      header: (
        <ItemHeader
          type={rule.type}
          name={rule.name}
          description={group.name}
          states={getRuleStates(rule)}
        >
          <CopyLinkButton/>
        </ItemHeader>
      ),
      body: (
        <BaseRule
          key={rule.id}
          rule={rule}
          group={group}
          showUpdates
        />
      ),
    } : null;
  }

  if (alertId) {
    const alert = group.rules.flatMap(r => r.alerts || []).find(a => a.id === alertId);
    return alert ? {
      header: (
        <ItemHeader
          type="alert"
          name={alert.name}
          description={group.name}
          states={{ [alert.state]: 1 }}
        >
          <CopyLinkButton/>
        </ItemHeader>
      ),
      body: (
        <BaseAlert
          alert={alert}
          group={group}
        />
      ),
    } : null;
  }

  return {
    header: (
      <ItemHeader
        type="group"
        name={group.name}
        states={getGroupStates(group.rules)}
      >
        <CopyLinkButton/>
      </ItemHeader>
    ),
    body: <BaseGroup group={group}/>,
  };
};

/** Shows details for the group, rule or alert selected in the URL */
const ExploreItem: FC<{ groups: AlertsGroup[] }> = ({ groups }) => {
  const [searchParams, setSearchParams] = useSearchParams();
  if (!searchParams.has("group_id")) return null;

  const content = getItemContent(groups, searchParams);
  const handleClose = () => setSearchParams(prev => setItemParams(prev));

  return (
    <Modal
      className="vm-alerts-modal"
      title={content?.header || "Not found"}
      onClose={handleClose}
    >
      {content?.body || (
        <Alert variant="info">The item is missing. The rule could be changed, or the alert could be resolved.</Alert>
      )}
    </Modal>
  );
};

export default ExploreItem;
