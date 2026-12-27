import { LogsFieldValues } from "../../../api/types";
import { SortOptions } from "../types";

const nameCollator = new Intl.Collator(undefined, { numeric: true });

export const sortSidebarItems = (
  items: LogsFieldValues[],
  sort: SortOptions,
): LogsFieldValues[] => {
  const direction = sort.direction === "asc" ? 1 : -1;

  return items.toSorted((a, b) => {
    if (sort.by === "name") {
      return nameComparator(a.value, b.value) * direction;
    }

    const hitsDiff = (a.hits - b.hits) * direction;
    return hitsDiff || nameComparator(a.value, b.value);
  });
};

const nameComparator = (a: string, b: string): number => {
  return nameCollator.compare(a, b);
};
