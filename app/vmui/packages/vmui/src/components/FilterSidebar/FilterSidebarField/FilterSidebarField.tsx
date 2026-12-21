import { FC, useEffect, useMemo, useState } from "preact/compat";
import { Logs, LogsFieldValues } from "../../../api/types";
import { formatNumberShort } from "../../../utils/number";
import { ArrowDownIcon, SearchIcon } from "../../Main/Icons";
import "./style.scss";
import classNames from "classnames";
import LineLoader from "../../Main/LineLoader/LineLoader";
import { ExtraFilter, ExtraFilterOperator } from "../../ExtraFilters/types";
import FilterSidebarAlert from "../FilterSidebarAlert/FilterSidebarAlert";
import FilterSidebarValue from "../FilterSidebarValue/FilterSidebarValue";
import Tooltip from "../../Main/Tooltip/Tooltip";
import TextField, { TextFieldKeyboardEvent } from "../../Main/TextField/TextField";
import FilterSidebarSort from "../FilterSidebarSort/FilterSidebarSort";
import { FilterSidebarFieldScope } from "../hooks/useFilterSidebarFields";
import { useFilterSidebarFieldValues } from "../hooks/useFilterSidebarFieldValues";

const ANY_VALUE_OPTION: LogsFieldValues = {
  value: "",
  hits: 0,
};

const ANY_VALUE_LABEL = "Any value";

type Props = {
  scope: FilterSidebarFieldScope;
  field: LogsFieldValues;
  query?: string;
  logs: Logs[];
  isLocalSource: boolean;
  extraFilters: ExtraFilter[];
  onAddFilter: (filter: ExtraFilter) => void;
  onRemoveByValue: (field: string, value: string, isStream: boolean) => void;
  onReplaceFiltersByField: (filter: ExtraFilter) => void;
}

const FilterSidebarField: FC<Props> = ({
  scope,
  field,
  query,
  logs,
  isLocalSource,
  extraFilters,
  onAddFilter,
  onRemoveByValue,
  onReplaceFiltersByField,
}) => {
  const isStreamScope = scope === "stream";

  const [isValuesOpen, setValuesOpen] = useState(false);
  const [search, setSearch] = useState("");

  const { filtersByName, loading, error, alert, needsSearch, values } = useFilterSidebarFieldValues({
    scope,
    fieldName: field.value,
    query,
    logs,
    isLocalSource,
    extraFilters,
    isValuesOpen,
    search,
  });

  const hasFilter = !!filtersByName.length;
  const hitsShort = formatNumberShort(field.hits);

  const hasAnyValueFilter = useMemo(() => {
    return filtersByName.some(f => {
      const isNegate = f.operator === ExtraFilterOperator.NotEquals;
      const isAllValues = f.value === "";
      return isNegate && isAllValues;
    });
  }, [filtersByName]);

  const handleToggleValues = () => {
    setValuesOpen(value => !value);
  };

  const handleSelectAnyValue = () => {
    if (hasAnyValueFilter) {
      onRemoveByValue(field.value, "", isStreamScope);
      return;
    }

    onReplaceFiltersByField({
      field: field.value,
      value: "",
      operator: ExtraFilterOperator.NotEquals,
      isStream: isStreamScope,
    });
  };

  const handleSelectValue = (filter: ExtraFilter) => {
    if (hasAnyValueFilter) {
      onReplaceFiltersByField(filter);
      return;
    }

    onAddFilter(filter);
  };

  const handleSearchKeyDown = (event: TextFieldKeyboardEvent) => {
    if (event.key === "Escape") setSearch("");
  };

  const badgeTooltip = useMemo(() => {
    if (hasAnyValueFilter) return "Any non-empty value";
    return `${filtersByName.length} selected value${filtersByName.length > 1 ? "s" : ""}`;
  }, [hasAnyValueFilter, filtersByName.length]);

  useEffect(() => {
    // Only for the first render.
    if (!hasFilter) return;
    setValuesOpen(true);
  }, []);

  return (
    <div
      className={classNames({
        "vm-filter-sidebar-field": true,
        "vm-filter-sidebar-field_open": isValuesOpen,
        "vm-filter-sidebar-field_active": hasFilter,
        "vm-filter-sidebar-field_empty": !field.hits
      })}
    >
      {loading && <LineLoader/>}

      <button
        type="button"
        className="vm-filter-sidebar-field-header"
        aria-expanded={isValuesOpen}
        onClick={handleToggleValues}
      >
        <span className="vm-filter-sidebar-field-label">
          <span className="vm-filter-sidebar-field-label__title">{field.value}</span>
          <Tooltip
            placement="top-left"
            title="Number of matching logs containing this field"
          >
            <span className="vm-filter-sidebar-field-label__hits">{" "}({hitsShort})</span>
          </Tooltip>
        </span>

        {hasFilter && (
          <Tooltip
            placement="top-center"
            title={badgeTooltip}
          >
            <span className="vm-filter-sidebar-field__badge">
              {hasAnyValueFilter && "Any"}
              {!hasAnyValueFilter && filtersByName.length}
            </span>
          </Tooltip>
        )}

        <span
          aria-hidden="true"
          className={classNames({
            "vm-filter-sidebar-field__arrow": true,
            "vm-filter-sidebar-field__arrow_open": isValuesOpen,
          })}
        >
          <ArrowDownIcon/>
        </span>
      </button>

      {isValuesOpen && (
        <>
          <FilterSidebarAlert
            isVisible={!!error}
            variant="error"
            title={isStreamScope ? "Failed to load stream values" : "Failed to load field values"}
            message={error}
          />

          <div className="vm-filter-sidebar-field-values__header">
            <FilterSidebarValue
              isAnyValueFilter
              scope={scope}
              checked={hasAnyValueFilter}
              fieldName={field.value}
              key="any-value-option"
              label={ANY_VALUE_LABEL}
              field={ANY_VALUE_OPTION}
              extraFilters={filtersByName}
              onAddFilter={handleSelectAnyValue}
              onRemoveByValue={handleSelectAnyValue}
            />

            <FilterSidebarSort/>
          </div>

          {needsSearch && (
            <div className="vm-filter-sidebar-search vm-filter-sidebar-search_value">
              <TextField
                type="search"
                placeholder="Search field values"
                startIcon={<SearchIcon/>}
                value={search}
                onChange={setSearch}
                onKeyDown={handleSearchKeyDown}
              />
            </div>
          )}

          {alert && (
            <FilterSidebarAlert
              {...alert}
              isVisible
            />
          )}

          <div className="vm-filter-sidebar-field-values">
            {values.map((fieldValue) => (
              <FilterSidebarValue
                scope={scope}
                key={fieldValue.value}
                fieldName={field.value}
                field={fieldValue}
                extraFilters={filtersByName}
                onAddFilter={handleSelectValue}
                onRemoveByValue={onRemoveByValue}
              />
            ))}
          </div>
        </>
      )}
    </div>
  )
  ;
};

export default FilterSidebarField;
