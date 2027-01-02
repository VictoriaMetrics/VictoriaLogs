import { FC } from "preact/compat";
import classNames from "classnames";
import { getNotifiersUrl } from "../../api/explore-alerts";
import { Notifier } from "../../types/alerts";
import { useAppState } from "../../state/common/StateContext";
import Alert from "../../components/Main/Alert/Alert";
import LineLoader from "../../components/Main/LineLoader/LineLoader";
import AlertsFilters, { FilterSelect } from "../../components/ExploreAlerts/AlertsFilters/AlertsFilters";
import { LabelBadges } from "../../components/ExploreAlerts/Badges/Badges";
import { useFetchVmalert } from "./hooks/useFetchVmalert";
import { useUrlFilters } from "./hooks/useUrlFilters";
import "./style.scss";

interface NotifiersResponse {
  data: { notifiers: Notifier[] };
}

const ExploreNotifiers: FC = () => {
  const { serverUrl } = useAppState();
  const { data, error, isLoading, refresh } = useFetchVmalert<NotifiersResponse>(getNotifiersUrl(serverUrl));
  const { search, setSearch, getFilter, createToggleFilter } = useUrlFilters();

  const notifiers = data?.data.notifiers || [];
  const kinds = getFilter("kind");
  const needle = search.trim().toLowerCase();

  const filteredNotifiers = notifiers
    .filter(({ kind }) => !kinds.length || kinds.includes(kind))
    .map(({ kind, targets }) => ({
      kind,
      targets: targets.filter(({ address, labels }) => (
        [address, ...Object.entries(labels || {}).map(([name, value]) => `${name}: ${value}`)]
          .some(value => value.toLowerCase().includes(needle))
      )),
    }))
    .filter(({ targets }) => targets.length > 0)
    .sort((a, b) => a.kind.localeCompare(b.kind));

  return (
    <div className="vm-alerts">
      {isLoading && <LineLoader/>}
      <AlertsFilters
        search={search}
        searchPlaceholder="Filter by address or labels"
        onChangeSearch={setSearch}
        onRefresh={refresh}
      >
        <FilterSelect
          label="Notifier type"
          values={kinds}
          list={notifiers.map(({ kind }) => kind).sort()}
          onChange={createToggleFilter("kind")}
        />
      </AlertsFilters>

      {error && <Alert variant="error">{error}</Alert>}
      {data && !filteredNotifiers.length && <Alert variant="info">No notifiers found</Alert>}

      {filteredNotifiers.map(({ kind, targets }) => (
        <div
          className="vm-block vm-block_empty-padding vm-alerts-group"
          key={kind}
        >
          <h3 className="vm-alerts-group__title">{kind}</h3>
          {targets.map(({ address, labels, lastError }) => (
            <div
              className={classNames("vm-alerts-rule", "vm-alerts-target", `vm-alerts-rule_${lastError ? "unhealthy" : "ok"}`)}
              key={address}
            >
              {address}
              {labels && <LabelBadges labels={labels}/>}
              {lastError && <Alert variant="error">{lastError}</Alert>}
            </div>
          ))}
        </div>
      ))}
    </div>
  );
};

export default ExploreNotifiers;
