import { FC, ReactNode } from "preact/compat";
import classNames from "classnames";
import useDeviceDetect from "../../../hooks/useDeviceDetect";
import Button from "../../Main/Button/Button";
import { RefreshIcon, SearchIcon } from "../../Main/Icons";
import Select from "../../Main/Select/Select";
import TextField from "../../Main/TextField/TextField";
import "./style.scss";

interface FilterSelectProps {
  label: string;
  values: string[];
  list: string[];
  onChange: (value: string) => void;
}

export const FilterSelect: FC<FilterSelectProps> = ({ label, values, list, onChange }) => (
  <div className="vm-alerts-filters__select">
    <Select
      label={label}
      value={values}
      list={list}
      placeholder={values.length ? "" : "All"}
      clearable={values.length > 0}
      onChange={onChange}
    />
  </div>
);

interface AlertsFiltersProps {
  search: string;
  searchPlaceholder: string;
  onChangeSearch: (value: string) => void;
  onRefresh: () => void;
  children: ReactNode;
}

const AlertsFilters: FC<AlertsFiltersProps> = ({ search, searchPlaceholder, onChangeSearch, onRefresh, children }) => {
  const { isMobile } = useDeviceDetect();

  return (
    <div
      className={classNames({
        "vm-alerts-filters": true,
        "vm-alerts-filters_mobile": isMobile,
        "vm-block": true,
        "vm-block_mobile": isMobile,
      })}
    >
      {children}
      <div className="vm-alerts-filters__search">
        <TextField
          label="Search"
          value={search}
          placeholder={searchPlaceholder}
          startIcon={<SearchIcon/>}
          onChange={onChangeSearch}
        />
      </div>
      <Button
        variant="text"
        startIcon={<RefreshIcon/>}
        onClick={onRefresh}
      >
        Refresh
      </Button>
    </div>
  );
};

export default AlertsFilters;
