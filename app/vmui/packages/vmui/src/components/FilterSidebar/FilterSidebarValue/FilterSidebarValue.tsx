import { FC, useMemo } from "preact/compat";
import { LogsFieldValues } from "../../../api/types";
import { formatNumberShort } from "../../../utils/number";


import "./style.scss";
import classNames from "classnames";
import { ExtraFilter, ExtraFilterOperator } from "../../ExtraFilters/types";
import Checkbox from "../../Main/Checkbox/Checkbox";
import { useAppState } from "../../../state/common/StateContext";
import { DisabledIcon } from "../../Main/Icons";
import { FilterSidebarFieldScope } from "../hooks/useFilterSidebarFields";

type Props = {
  scope: FilterSidebarFieldScope;
  field: LogsFieldValues;
  fieldName: string;
  extraFilters: ExtraFilter[];
  isAnyValueFilter?: boolean;
  checked?: boolean;
  label?: string;
  onAddFilter: (filter: ExtraFilter) => void;
  onRemoveByValue: (field: string, value: string, isStream: boolean) => void;
}

const FilterSidebarValue: FC<Props> = ({
  scope,
  field,
  fieldName,
  isAnyValueFilter,
  checked,
  label,
  extraFilters,
  onAddFilter,
  onRemoveByValue,
}) => {
  const { isDarkTheme } = useAppState();
  const isStreamScope = scope === "stream";
  const isEmptyFieldValue = !isStreamScope && field.value === "";
  const valueLabel = isEmptyFieldValue ? "\"\"" : field.value;

  const filtersByValue = useMemo(() => {
    return extraFilters.filter(f =>
      f.value === field.value && !(isEmptyFieldValue && f.operator === ExtraFilterOperator.NotEquals)
    );
  }, [field.value, extraFilters, isEmptyFieldValue]);

  const hasFilter = isAnyValueFilter ? !!checked : !!filtersByValue.length;
  const isExcluded = !isAnyValueFilter && filtersByValue.some(
    filter => filter.operator === ExtraFilterOperator.NotEquals
  );

  const hitsShort = formatNumberShort(field.hits);

  const handleToggleFilter = () => {
    if (hasFilter) {
      onRemoveByValue(fieldName, field.value, isStreamScope);
    } else {
      onAddFilter({
        field: fieldName,
        value: field.value,
        operator: ExtraFilterOperator.Equals,
        isStream: isStreamScope,
      });
    }
  };

  return (
    <button
      type="button"
      aria-pressed={hasFilter}
      aria-label={isExcluded ? `${valueLabel} (${hitsShort}), excluded` : undefined}
      className={classNames({
        "vm-filter-sidebar-value": true,
        "vm-filter-sidebar-value_active": hasFilter,
        "vm-filter-sidebar-value_empty": !field.hits && !isAnyValueFilter,
        "vm-filter-sidebar-value_any": isAnyValueFilter,
      })}
      onClick={handleToggleFilter}
    >
      <span
        className="vm-filter-sidebar-value__checkbox"
        aria-hidden="true"
      >
        <Checkbox
          size="small"
          checked={hasFilter}
          icon={isExcluded ? <DisabledIcon/> : undefined}
          color={hasFilter ? (isDarkTheme ? "secondary" : "primary") : "gray"}
        />
      </span>

      <span className="vm-filter-sidebar-value__title">
        {isAnyValueFilter ? label : valueLabel}
        {!isAnyValueFilter && <span className="vm-filter-sidebar-value__hits">{" "}({hitsShort})</span>}
      </span>
    </button>
  );
};

export default FilterSidebarValue;
