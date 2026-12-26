import { FC, memo, ReactNode, useCallback, useEffect, useMemo, useState } from "preact/compat";
import { Logs } from "../../../api/types";
import "./style.scss";
import useBoolean from "../../../hooks/useBoolean";
import { ArrowDownIcon, CopyIcon } from "../../Main/Icons";
import classNames from "classnames";
import { useLogsState } from "../../../state/logsPanel/LogsStateContext";
import { useTimeState } from "../../../state/time/TimeStateContext";
import { useSearchParams } from "react-router-dom";
import { LOGS_DATE_FORMAT, LOGS_DISPLAY_FIELDS, LOGS_URL_PARAMS } from "../../../constants/logs";
import { MSG_FIELD } from "../../../constants/logFields";
import { parseAnsiToHtml } from "../../../utils/ansiParser";
import GroupLogsFields from "./GroupLogsFields";
import { useLocalStorageBoolean } from "../../../hooks/useLocalStorageBoolean";
import Button from "../../Main/Button/Button";
import Tooltip from "../../Main/Tooltip/Tooltip";
import useCopyToClipboard from "../../../hooks/useCopyToClipboard";
import StreamContextButton from "../../../pages/StreamContext/StreamContextButton";
import { useAppState } from "../../../state/common/StateContext";
import { vmDate } from "../../../utils/time";
import useDeviceDetect from "../../../hooks/useDeviceDetect";
import { detectLogLevel } from "../../../utils/logLevel";
import { LOG_LEVEL_ABBREVIATIONS, LOG_LEVEL_COLORS, LOG_LEVEL_UNKNOWN } from "../../../constants/logLevel";
import SafeHtml from "../../Main/SafeHtml/SafeHtml";

interface Props {
  log: Logs;
  displayFields?: string[];
  hideGroupButton?: boolean;
  isContextView?: boolean;
  className?: string;
  onItemClick?: (log: Logs) => void;
}

const renderFieldName = (field: string) => (
  <span className="vm-group-logs-row-content__field-name">{field}: </span>
);

const GroupLogsItem: FC<Props> = ({
  log,
  displayFields = [],
  isContextView,
  hideGroupButton,
  className,
  onItemClick
}) => {
  const { isDarkTheme } = useAppState();
  const { isMobile } = useDeviceDetect();

  const {
    value: isOpenFields,
    toggle: toggleOpenFields,
  } = useBoolean(false);
  const [copied, setCopied] = useState<boolean>(false);
  const copyToClipboard = useCopyToClipboard();

  const [searchParams] = useSearchParams();
  const { markdownParsing, ansiParsing } = useLogsState();
  const { timezone } = useTimeState();

  const noWrapLines = searchParams.get(LOGS_URL_PARAMS.NO_WRAP_LINES) === "true";
  const [disabledLevelDetection] = useLocalStorageBoolean("LOGS_DISABLED_LEVEL_DETECTION");

  const logLevel = useMemo(() => {
    if (disabledLevelDetection) return null;
    const { level, fields } = detectLogLevel(log);
    const detected = level === LOG_LEVEL_UNKNOWN ? "Detected log level" : `Detected ${level} log level`;
    return {
      fields,
      label: LOG_LEVEL_ABBREVIATIONS[level] ?? level,
      color: LOG_LEVEL_COLORS[level],
      tooltip: `${detected}. Can be disabled in Group view settings.`,
    };
  }, [log, disabledLevelDetection, isDarkTheme]);

  const formattedTime = useMemo(() => {
    if (!log._time) return "";
    // Preserve nanosecond precision when rendering timestamps
    return vmDate(log._time).nano().format(LOGS_DATE_FORMAT);
  }, [log._time, timezone]);

  const formattedMarkdown = useMemo(() => {
    if (!markdownParsing || !log._msg || !displayFields.includes(MSG_FIELD)) return "";
    return log._msg.replace(/```/g, "\n```\n");
  }, [log._msg, markdownParsing, displayFields]);

  const hasFields = Object.keys(log).length > 0;
  const levelFields = logLevel?.fields;

  const displayMessage = useMemo(() => {
    if (!hasFields) return ["—"];

    const fieldsWithValues = displayFields.filter(field => log[field]);

    if (fieldsWithValues.length) {
      const values: (string | ReactNode)[] = [];

      fieldsWithValues.forEach((field) => {
        if (levelFields?.includes(field)) return;

        let value: string | ReactNode[] = log[field];

        const isMessageField = field === MSG_FIELD;

        if (isMessageField && ansiParsing) {
          value = parseAnsiToHtml(log[field]);
        }

        if (isMessageField && markdownParsing) {
          value = "";
        }

        if (!value) return;

        // _msg carries no prefix: it is the field almost every entry displays,
        // and labelling it adds noise without adding information
        values.push(isMessageField ? value : <>{renderFieldName(field)}{value}</>);
      });

      return values;
    }

    const isDefaultDisplay = displayFields.length === 1 && displayFields[0] === LOGS_DISPLAY_FIELDS;
    const hasDefaultField = Object.prototype.hasOwnProperty.call(log, LOGS_DISPLAY_FIELDS);
    if (displayFields.length && (!isDefaultDisplay || hasDefaultField)) {
      return ["—"];
    }

    return Object.entries(log)
      .filter(([key]) => !levelFields?.includes(key))
      .map(([key, value]) => <>{renderFieldName(key)}{value}</>);
  }, [log, hasFields, displayFields, ansiParsing, markdownParsing, levelFields]);

  const [disabledHovers] = useLocalStorageBoolean("LOGS_DISABLED_HOVERS");

  const handleClick = () => {
    toggleOpenFields();
    onItemClick?.(log);
  };

  const handleCopy = useCallback(async (e: Event) => {
    e.stopPropagation();
    if (copied) return;
    try {
      await copyToClipboard(JSON.stringify(log, null, 2));
      setCopied(true);
    } catch (e) {
      console.error(e);
    }
  }, [log, copied, copyToClipboard]);

  useEffect(() => {
    if (copied === null) return;
    const timeout = setTimeout(() => setCopied(false), 2000);
    return () => clearTimeout(timeout);
  }, [copied]);

  return (
    <div className={classNames("vm-group-logs-row", className)}>
      <div
        className={classNames({
          "vm-group-logs-row-content": true,
          "vm-group-logs-row-content_mobile": isMobile,
          "vm-group-logs-row-content_dark": isDarkTheme,
          "vm-group-logs-row-content_active": isOpenFields,
          "vm-group-logs-row-content_interactive": !disabledHovers,
        })}
        onClick={handleClick}
      >
        {hasFields && (
          <div
            className={classNames({
              "vm-group-logs-row-content__arrow": true,
              "vm-group-logs-row-content__arrow_open": isOpenFields,
            })}
          >
            <ArrowDownIcon/>
          </div>
        )}
        <div
          className={classNames({
            "vm-group-logs-row-content__time": true,
            "vm-group-logs-row-content__time_missing": !formattedTime
          })}
        >
          {formattedTime || "timestamp missing"}
        </div>
        {logLevel && (
        <Tooltip
          title={logLevel.tooltip}
          placement="top-center"
        >
          <div
            className="vm-group-logs-row__level-badge"
            style={{ color: logLevel.color }}
          >
            {logLevel.label}
          </div>
        </Tooltip>
        )}
        <div
          className={classNames({
            "vm-group-logs-row-content__msg": true,
            "vm-group-logs-row-content__msg_empty-msg": !log._msg,
            "vm-group-logs-row-content__msg_missing": !displayMessage,
            "vm-group-logs-row-content__msg_single-line": noWrapLines,
          })}
        >
          {formattedMarkdown && (
            <SafeHtml
              tagName="span"
              value={formattedMarkdown}
              format="markdown"
            />
          )}
          {displayMessage.map((msg, i) => (
            <span
              className="vm-group-logs-row-content__sub-msg"
              key={`${msg}_${i}`}
            >
              {msg}
            </span>
          ))}
        </div>
        <div
          className={classNames({
            "vm-group-logs-row-content__actions": true,
            "vm-group-logs-row-content__actions_active": isOpenFields,
          })}
        >
          {!isContextView && (
            <StreamContextButton
              log={log}
              displayFields={displayFields}
            />
          )}
          <Tooltip title={copied ? "Copied" : "Copy log"}>
            <Button
              variant="text"
              color="gray"
              startIcon={<CopyIcon/>}
              onClick={handleCopy}
              aria-label="Copy log"
            />
          </Tooltip>
        </div>
      </div>
      {hasFields && isOpenFields && (
        <GroupLogsFields
          hideGroupButton={hideGroupButton}
          log={log}
        />
      )}
    </div>
  );
};

export default memo(GroupLogsItem);
