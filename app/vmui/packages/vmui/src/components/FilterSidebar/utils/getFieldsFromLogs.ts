import type { Logs, LogsFieldValues } from "../../../api/types";

export const getFieldsFromLogs = (
  logs: Logs[],
  excludedFields?: ReadonlySet<string>,
): LogsFieldValues[] => {
  const hitsByField = new Map<string, number>();

  for (const log of logs) {
    for (const field of Object.keys(log)) {
      if (excludedFields?.has(field)) continue;

      hitsByField.set(field, (hitsByField.get(field) ?? 0) + 1);
    }
  }

  return Array.from(hitsByField, ([value, hits]) => ({ value, hits }));
};

export const getFieldValuesFromLogs = (
  logs: Logs[],
  fieldName: string,
): LogsFieldValues[] => {
  const hitsByValue = new Map<string, number>();

  for (const log of logs) {
    if (!Object.prototype.hasOwnProperty.call(log, fieldName)) continue;

    const value = log[fieldName];
    hitsByValue.set(value, (hitsByValue.get(value) ?? 0) + 1);
  }

  return Array.from(hitsByValue, ([value, hits]) => ({ value, hits }));
};
