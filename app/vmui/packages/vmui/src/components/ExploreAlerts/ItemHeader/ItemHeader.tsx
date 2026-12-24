import { FC, MouseEvent, ReactNode } from "preact/compat";
import { Link } from "react-router-dom";
import Tooltip from "../../Main/Tooltip/Tooltip";
import Button from "../../Main/Button/Button";
import { AlertingRuleIcon, AlertIcon, DetailsIcon, GroupIcon, LinkIcon, RecordingRuleIcon } from "../../Main/Icons";
import useCopyToClipboard from "../../../hooks/useCopyToClipboard";
import { StateBadges } from "../Badges/Badges";
import "./style.scss";

const ITEM_TYPES = {
  group: { title: "Group", icon: <GroupIcon/> },
  alerting: { title: "Alerting rule", icon: <AlertingRuleIcon/> },
  recording: { title: "Recording rule", icon: <RecordingRuleIcon/> },
  alert: { title: "Alert", icon: <AlertIcon/> },
};

interface ItemHeaderProps {
  type: keyof typeof ITEM_TYPES;
  name: string;
  description?: string;
  states: Record<string, number>;
  children: ReactNode;
}

const ItemHeader: FC<ItemHeaderProps> = ({ type, name, description, states, children }) => {
  const { title, icon } = ITEM_TYPES[type];

  return (
    <div className="vm-alerts-item-header">
      <Tooltip title={title}>
        <div className="vm-alerts-item-header__icon">{icon}</div>
      </Tooltip>
      <div className="vm-alerts-item-header__name">
        {name}
        {description && <div className="vm-alerts-item-header__description">{description}</div>}
      </div>
      <StateBadges states={states}/>
      {children}
    </div>
  );
};

export default ItemHeader;

export const DetailsLink: FC<{ params: URLSearchParams }> = ({ params }) => (
  <Tooltip title="Show details">
    <Button
      as={Link}
      to={{ search: params.toString() }}
      variant="text"
      color="gray"
      size="small"
      startIcon={<DetailsIcon/>}
      aria-label="Show details"
      // Do not toggle the accordion the link is placed in.
      onClick={(e: MouseEvent<HTMLAnchorElement>) => e.stopPropagation()}
    />
  </Tooltip>
);

export const CopyLinkButton: FC = () => {
  const copyToClipboard = useCopyToClipboard();
  const handleCopy = () => copyToClipboard(window.location.href, "Link has been copied");

  return (
    <Button
      variant="outlined"
      color="gray"
      size="small"
      startIcon={<LinkIcon/>}
      onClick={handleCopy}
    >
      Copy link
    </Button>
  );
};
