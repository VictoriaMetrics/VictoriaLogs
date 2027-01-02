import { LOG_LEVEL_COLORS, LOG_LEVEL_FIELDS, LOG_LEVEL_UNKNOWN, OTLP_SEVERITY_LEVELS } from "../constants/logLevel";
import type { Logs } from "../api/types";

type LogLevel = keyof typeof LOG_LEVEL_COLORS;
type LogLevelColor = (typeof LOG_LEVEL_COLORS)[LogLevel];

const LEVEL_NORMALIZE: Record<string, LogLevel> = {
  trace: "trace",

  debug: "debug",
  verbose: "debug",

  info: "info",
  information: "info",
  informational: "info",
  notice: "notice",

  warn: "warn",
  warning: "warn",

  error: "error",
  err: "error",
  severe: "error",

  fatal: "fatal",
  critical: "critical",
  crit: "critical",
  alert: "alert",
  emergency: "emergency",
  emerg: "emergency",
  panic: "fatal",
};

const normalizeLogLevel = (value: unknown): LogLevel | null => {
  if (typeof value !== "string") {
    return null;
  }

  const key = value.trim().toLowerCase();
  return Object.prototype.hasOwnProperty.call(LEVEL_NORMALIZE, key) ? LEVEL_NORMALIZE[key] : null;
};

const getOtlpLogLevel = (value: unknown): LogLevel | null => {
  if (typeof value !== "string") {
    return null;
  }

  const n = Number(value);
  if (!Number.isInteger(n) || n < 1 || n > 24) {
    return null;
  }

  return OTLP_SEVERITY_LEVELS[Math.floor((n - 1) / 4)];
};

export const detectLogLevel = (log: Logs): { level: LogLevel; fields: string[] } => {
  const otlpLevel = getOtlpLogLevel(log.severity_number);
  if (otlpLevel) {
    const fields = ["severity_number"];
    if (normalizeLogLevel(log.severity_text) === otlpLevel) {
      fields.push("severity_text");
    }
    return { level: otlpLevel, fields };
  }

  for (const field of LOG_LEVEL_FIELDS) {
    const level = normalizeLogLevel(log[field]);

    if (level) {
      return { level, fields: [field] };
    }
  }

  return { level: LOG_LEVEL_UNKNOWN, fields: [] };
};

export const getLogLevel = (log: Logs): LogLevel => detectLogLevel(log).level;

export const getLogLevelColor = (log: Logs): LogLevelColor => {
  return LOG_LEVEL_COLORS[getLogLevel(log)];
};
