import { FC } from "preact/compat";
import { ErrorIcon, InfoIcon, WarningIcon } from "../../Main/Icons";
import { useCallback } from "react";
import classNames from "classnames";
import Button from "../../Main/Button/Button";
import "./style.scss";

export type FilterSidebarAlertProps = {
  title: string;
  message?: string | Error;
  variant: "info" | "warning" | "error";
  isVisible?: boolean;
  action?: {
    label: string;
    onClick: () => void;
    disabled?: boolean;
  };
}

const FilterSidebarAlert: FC<FilterSidebarAlertProps> = ({
  title, message, variant = "info", isVisible = false, action,
}) => {

  const Icon = useCallback(() => {
    switch (variant) {
      case "warning":
        return <WarningIcon/>;
      case "error":
        return <ErrorIcon/>;
      default:
        return <InfoIcon/>;
    }
  }, [variant]);

  if (!isVisible) return null;

  return (
    <div
      className={classNames({
        "vm-filter-sidebar-alert": true,
        [`vm-filter-sidebar-alert_${variant}`]: true,
        "vm-filter-sidebar-alert_with-action": !!action,
      })}
    >
      <div className="vm-filter-sidebar-alert__icon"><Icon/></div>
      <div className="vm-filter-sidebar-alert__title">{title}</div>
      {action && (
        <Button
          type="button"
          size="small"
          variant="outlined"
          color="gray"
          disabled={action.disabled}
          onClick={action.onClick}
        >
          {action.label}
        </Button>
      )}
      {message && <div className="vm-filter-sidebar-alert__message">{String(message)}</div>}
    </div>
  );
};

export default FilterSidebarAlert;
