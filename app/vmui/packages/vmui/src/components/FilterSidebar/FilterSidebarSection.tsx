import { FC, ReactNode } from "preact/compat";
import LineLoader from "../Main/LineLoader/LineLoader";
import FilterSidebarField from "./FilterSidebarField/FilterSidebarField";
import "../Table/TableSettings/style.scss";
import "./style.scss";
import FilterSidebarAlert from "./FilterSidebarAlert/FilterSidebarAlert";


import { FilterSidebarFieldScope, useFilterSidebarFields } from "./hooks/useFilterSidebarFields";
import { FilterSidebarProps } from "./FilterSidebar";
import { BoltIcon, FieldIcon, FieldStreamIcon } from "../Main/Icons";

type Props = FilterSidebarProps & {
  scope: FilterSidebarFieldScope;
  search: string;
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
  extraParams,
  logs,
  onAddFilter,
  onReplaceFiltersByField,
  onRemoveByValue,
}) => {
  const {
    alerts,
    loading,
    fields,
    needsSearch,
    isLocalFields,
  } = useFilterSidebarFields({ scope, query, extraFilters, extraParams, search, logs });

  const sectionInfo = sectionMap[scope];

  return (
    <section
      className="vm-filter-sidebar-section"
      data-needs-search={needsSearch}
    >
      <div className="vm-filter-sidebar-header vm-filter-sidebar-header_section vm-table-settings-section-header">
        <div className="vm-filter-sidebar-header__icon">{sectionInfo.icon}</div>
        <div className="vm-table-settings-section-header__title">{sectionInfo.title}</div>
        {sectionInfo.tip && (
          <div className="vm-filter-sidebar-header__tip">
            {sectionInfo.tip.icon}
            {sectionInfo.tip.label}
          </div>
        )}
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
