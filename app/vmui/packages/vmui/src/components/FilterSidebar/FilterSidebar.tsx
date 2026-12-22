import { FC, useMemo, useRef, useState } from "preact/compat";
import { useFilterSidebarSticky } from "./hooks/useFilterSidebarSticky";
import "../Table/TableSettings/style.scss";
import "./style.scss";
import DragResizeHandle from "../Main/DragResizeHandle/DragResizeHandle";
import { useFilterSidebarWidth } from "./hooks/useFilterSidebarWidth";
import { CSSProperties } from "preact";
import classNames from "classnames";
import { ExtraFilter } from "../ExtraFilters/types";
import useDeviceDetect from "../../hooks/useDeviceDetect";
import TextField, { TextFieldKeyboardEvent } from "../Main/TextField/TextField";
import { SearchIcon } from "../Main/Icons";
import FilterSidebarHeader from "./FilterSidebarHeader";
import FilterSidebarSection from "./FilterSidebarSection";
import { Logs } from "../../api/types";
import { useFilterSidebarFieldsRequest } from "./hooks/useFilterSidebarFieldsRequest";
import { FilterSidebarFieldScope } from "./hooks/useFilterSidebarFields";

export type FilterSidebarProps = {
  query: string;
  extraFilters: ExtraFilter[];
  extraParams: URLSearchParams;
  logs: Logs[]
  onAddFilter: (filter: ExtraFilter) => void;
  onReplaceFiltersByField: (filter: ExtraFilter) => void;
  onRemoveByValue: (field: string, value: string, isStream: boolean) => void;
  onClose: () => void;
}

const FilterSidebar: FC<FilterSidebarProps> = (props) => {
  const { isMobile } = useDeviceDetect();

  const [expandedScope, setExpandedScope] = useState<FilterSidebarFieldScope | null>(null);
  const [search, setSearch] = useState("");

  const baseRequestOptions = {
    search,
    query: props.query,
    extraFilters: props.extraFilters,
    extraParams: props.extraParams,
    logs: props.logs,
  };

  const streamRequest = useFilterSidebarFieldsRequest({ ...baseRequestOptions, scope: "stream" });
  const fieldRequest = useFilterSidebarFieldsRequest({ ...baseRequestOptions, scope: "field" });

  const sidebarRef = useRef<HTMLElement>(null);
  const { height, top } = useFilterSidebarSticky(sidebarRef);
  const { size: parentSize, width, setWidth, clearWidth } = useFilterSidebarWidth(sidebarRef);

  const handleSearchKeyDown = (event: TextFieldKeyboardEvent) => {
    if (event.key === "Escape") setSearch("");
  };

  const toggleSection = (scope: FilterSidebarFieldScope) => {
    setExpandedScope(current => current === scope ? null : scope);
  };

  const sidebarStyles: CSSProperties | undefined = useMemo(() => {
    if (isMobile) return;

    const styles: CSSProperties = { top };
    if (width) styles.width = width;
    if (height) styles.height = height;
    return styles;
  }, [height, top, width, isMobile]);

  return (
    <section
      className={classNames({
        "vm-filter-sidebar": true,
        "vm-filter-sidebar_mobile": isMobile,
      })}
      style={sidebarStyles}
      ref={sidebarRef}
    >

      <FilterSidebarHeader
        onResetWidth={clearWidth}
        onClose={props.onClose}
      />

      <div
        className="vm-filter-sidebar-search"
        data-needs-search={search.length > 0}
      >
        <TextField
          type="search"
          placeholder="Search field names"
          startIcon={<SearchIcon/>}
          value={search}
          onChange={setSearch}
          onKeyDown={handleSearchKeyDown}
        />
      </div>

      <div
        className={classNames({
        "vm-filter-sidebar-sections": true,
        [`vm-filter-sidebar-sections_expanded-${expandedScope}`]: !!expandedScope,
      })}
      >
        <FilterSidebarSection
          {...props}
          scope="stream"
          search={search}
          request={streamRequest}
          isExpanded={expandedScope === "stream"}
          toggleExpanded={toggleSection}
        />

        <FilterSidebarSection
          {...props}
          scope="field"
          search={search}
          request={fieldRequest}
          excludedFieldNames={streamRequest.serverFields}
          isExpanded={expandedScope === "field"}
          toggleExpanded={toggleSection}
        />
      </div>

      <DragResizeHandle
        targetRef={sidebarRef}
        minSize={250}
        dir={1}
        size={parentSize}
        onResizeEnd={setWidth}
      />
    </section>
  );
};

export default FilterSidebar;
