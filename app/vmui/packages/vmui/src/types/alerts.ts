// The types below describe responses of vmalert API.
// See https://github.com/VictoriaMetrics/VictoriaMetrics/blob/master/app/vmalert/rule/web.go

export interface AlertsGroup {
  id: string;
  name: string;
  file: string;
  rules: AlertsRule[];
  /** Evaluation interval in seconds */
  interval: number;
  lastEvaluation: string;
  concurrency: number;
  params?: string[];
  headers?: string[];
  notifier_headers?: string[];
  labels?: Record<string, string>;
  /** Seconds */
  eval_offset?: number;
  /** Seconds */
  eval_delay?: number;
}

export interface AlertsRule {
  id: string;
  type: "alerting" | "recording";
  name: string;
  query: string;
  /** Empty for recording rules */
  state: string;
  health: string;
  lastError: string;
  lastEvaluation: string;
  /** The `for` option in seconds */
  duration: number;
  /** Seconds */
  keep_firing_for: number;
  labels?: Record<string, string>;
  annotations?: Record<string, string>;
  alerts?: ActiveAlert[];
}

export interface AlertsRuleUpdate {
  /** The time when the rule was executed */
  time: string;
  /** The timestamp the rule was executed with */
  at: string;
  /** Nanoseconds */
  duration: number;
  samples: number;
}

export interface AlertsRuleWithUpdates extends AlertsRule {
  max_updates_entries: number;
  updates?: AlertsRuleUpdate[];
}

export interface ActiveAlert {
  id: string;
  name: string;
  state: string;
  value: string;
  expression: string;
  activeAt: string;
  labels?: Record<string, string>;
  annotations?: Record<string, string>;
}

export interface Notifier {
  kind: string;
  targets: NotifierTarget[];
}

export interface NotifierTarget {
  address: string;
  labels?: Record<string, string>;
  lastError: string;
}
