import { FC, ReactNode, useMemo } from "preact/compat";
import LineLoader from "../Main/LineLoader/LineLoader";
import FilterSidebarField from "./FilterSidebarField/FilterSidebarField";
import "../Table/TableSettings/style.scss";
import "./style.scss";
import FilterSidebarAlert from "./FilterSidebarAlert/FilterSidebarAlert";
import { FilterSidebarFieldScope, useFilterSidebarFields } from "./hooks/useFilterSidebarFields";
import { FilterSidebarProps } from "./FilterSidebar";
import { BoltIcon, CollapseIcon, ExpandIcon, FieldIcon, FieldStreamIcon } from "../Main/Icons";
import { FilterSidebarFieldsRequestState } from "./hooks/useFilterSidebarFieldsRequest";
import { LogsFieldValues } from "../../api/types";
import Button from "../Main/Button/Button";

type Props = FilterSidebarProps & {
  scope: FilterSidebarFieldScope;
  search: string;
  request: FilterSidebarFieldsRequestState;
  excludedFieldNames?: LogsFieldValues[];
  isExpanded: boolean;
  toggleExpanded: (scope: FilterSidebarFieldScope) => void;
}

type SectionInfo = {
  title: string;
  icon: ReactNode;
  tip?: { label: string, icon: ReactNode };
}

const sectionMap: Record<FilterSidebarFieldScope, SectionInfo> = {
  stream: {
    title: "Stream fields",
    icon: <FieldStreamIcon/>,
    tip: { label: "Faster", icon: <BoltIcon/> },
  },
  field: {
    title: "Fields",
    icon: <FieldIcon/>,
  }
};

const FilterSidebarSection: FC<Props> = ({
  scope,
  query,
  search,
  extraFilters,
  excludedFieldNames,
  logs,
  request,
  isExpanded,
  toggleExpanded,
  onAddFilter,
  onReplaceFiltersByField,
  onRemoveByValue,
}) => {
  const excludedFields = useMemo(() => {
    return excludedFieldNames ? excludedFieldNames.map(f => f.value) : undefined;
  }, [excludedFieldNames]);

  const {
    alerts,
    loading,
    fields,
    needsSearch,
    isLocalFields,
  } = useFilterSidebarFields({ scope, extraFilters, search, logs, request, excludedFields });

  const sectionInfo = sectionMap[scope];

  return (
    <section
      className="vm-filter-sidebar-section"
      data-needs-search={needsSearch}
    >
      <div className="vm-filter-sidebar-header vm-filter-sidebar-header_section vm-table-settings-section-header">
        <div className="vm-filter-sidebar-header__icon">{sectionInfo.icon}</div>
        <div className="vm-filter-sidebar-header__title vm-table-settings-section-header__title">{sectionInfo.title}</div>
        {sectionInfo.tip && (
          <div className="vm-filter-sidebar-header__tip">
            {sectionInfo.tip.icon}
            {sectionInfo.tip.label}
          </div>
        )}

        <Button
          size="small"
          variant="text"
          color="gray"
          aria-label={`${isExpanded ? "Collapse" : "Expand"} ${sectionInfo.title}`}
          onClick={() => toggleExpanded(scope)}
          endIcon={isExpanded ? <CollapseIcon/> : <ExpandIcon/>}
        />
      </div>

      {loading && <LineLoader/>}

      {alerts.map((alert) => (
        <FilterSidebarAlert
          key={alert.title}
          {...alert}
          isVisible
        />
      ))}

      <div className="vm-filter-sidebar-list">
        {fields.map((field) => (
          <FilterSidebarField
            scope={scope}
            key={field.value}
            query={query}
            field={field}
            logs={logs}
            isLocalSource={isLocalFields}
            extraFilters={extraFilters}
            onAddFilter={onAddFilter}
            onRemoveByValue={onRemoveByValue}
            onReplaceFiltersByField={onReplaceFiltersByField}
          />
        ))}
      </div>
    </section>
  );
};

export default FilterSidebarSection;
