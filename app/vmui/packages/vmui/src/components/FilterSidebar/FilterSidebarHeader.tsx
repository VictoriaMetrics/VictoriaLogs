import { FC } from "preact/compat";
import "../Table/TableSettings/style.scss";
import "./style.scss";
import FilterSidebarActions from "./FilterSidebarActions/FilterSidebarActions";
import { FilterIcon } from "../Main/Icons";



type Props = {
  onResetWidth: () => void;
  onClose: () => void;
}

const FilterSidebarHeader: FC<Props> = ({
  onClose,
  onResetWidth,
}) => {
  return (
    <div className="vm-filter-sidebar-header vm-filter-sidebar-header_main vm-table-settings-section-header">
      <div className="vm-filter-sidebar-header__icon"><FilterIcon/></div>
      <div className="vm-table-settings-section-header__title">Filters</div>
      <FilterSidebarActions
        onResetWidth={onResetWidth}
        onClose={onClose}
      />
    </div>
  );
};

export default FilterSidebarHeader;
