import { act, fireEvent, render, screen } from "@testing-library/preact";
import { afterEach, describe, expect, it, vi } from "vitest";
import type { Logs } from "../../../api/types";
import { AppStateProvider } from "../../../state/common/StateContext";
import { LogsStateProvider } from "../../../state/logsPanel/LogsStateContext";
import { TimeStateProvider } from "../../../state/time/TimeStateContext";
import { removeFromStorage, saveToStorage } from "../../../utils/storage";
import GroupLogsItem from "./GroupLogsItem";

vi.mock("react-router-dom", () => ({
  useSearchParams: () => [new URLSearchParams()],
}));

const renderLog = (log: Record<string, string>, displayFields = Object.keys(log)) => {
  render(
    <AppStateProvider>
      <TimeStateProvider>
        <LogsStateProvider>
          <GroupLogsItem
            log={log as Logs}
            displayFields={displayFields}
          />
        </LogsStateProvider>
      </TimeStateProvider>
    </AppStateProvider>
  );
};

describe("GroupLogsItem log level", () => {
  afterEach(() => removeFromStorage(["LOGS_DISABLED_LEVEL_DETECTION"]));

  it("hides only the field used by the badge and keeps it in expanded details", () => {
    renderLog({ _msg: "Retry", level: "custom", severity: "warning", status: "error" });

    expect(screen.getByText("warn")).toBeInTheDocument();
    expect(screen.queryByText("severity:")).toBeNull();
    expect(screen.queryByText("warning")).toBeNull();
    expect(screen.getByText("level:")).toBeInTheDocument();
    expect(screen.getByText("status:")).toBeInTheDocument();

    fireEvent.click(screen.getByText("Retry"));
    expect(screen.getByText("severity")).toBeInTheDocument();
    expect(screen.getByText("warning")).toBeInTheDocument();
  });

  it("shows just the badge when only the detected field is selected", () => {
    renderLog({ _msg: "Timeout", level: "ERROR" }, ["level"]);

    expect(screen.getByText("error")).toBeInTheDocument();
    expect(screen.queryByText("level:")).toBeNull();
    expect(screen.queryByText("Timeout")).toBeNull();
    expect(screen.queryByText("—")).toBeNull();
  });

  it("omits the OTLP source field when showing all fields for a missing message", () => {
    renderLog({ severity_number: "17", level: "debug" }, ["_msg"]);

    expect(screen.getByText("error")).toBeInTheDocument();
    expect(screen.queryByText("severity_number:")).toBeNull();
    expect(screen.getByText("level:")).toBeInTheDocument();
  });

  it("hides matching OTLP fields in the compact row and keeps both in the details", () => {
    renderLog({ severity_number: "13", severity_text: "Warn", status: "warn" }, ["_msg"]);

    expect(screen.queryByText("severity_number:")).toBeNull();
    expect(screen.queryByText("severity_text:")).toBeNull();
    expect(screen.getByText("status:")).toBeInTheDocument();

    fireEvent.click(screen.getByText("status:"));
    expect(screen.getByText("13")).toBeInTheDocument();
    expect(screen.getByText("Warn")).toBeInTheDocument();
  });

  it("hides a matching OTLP alias in selected fields until detection is disabled", () => {
    renderLog({ severity_number: "14", severity_text: " WARNING " });

    expect(screen.getByText("warn")).toBeInTheDocument();
    expect(screen.queryByText("severity_text:")).toBeNull();
    act(() => saveToStorage("LOGS_DISABLED_LEVEL_DETECTION", true));
    expect(screen.getByText("severity_number:")).toBeInTheDocument();
    expect(screen.getByText("severity_text:")).toBeInTheDocument();
  });

  it.each(["Error", "Warn2", "Audit"])("keeps distinct OTLP severity text %s", (severity_text) => {
    renderLog({ severity_number: "14", severity_text });

    expect(screen.getByText("warn")).toBeInTheDocument();
    expect(screen.queryByText("severity_number:")).toBeNull();
    expect(screen.getByText(severity_text)).toBeInTheDocument();
  });

  it("keeps fields when no level is recognized", () => {
    renderLog({ level: "audit" });
    expect(screen.getByText("level:")).toBeInTheDocument();
  });

  it("restores the field when detection is disabled", () => {
    renderLog({ _msg: "Timeout", level: "ERROR" });

    expect(screen.queryByText("level:")).toBeNull();
    act(() => saveToStorage("LOGS_DISABLED_LEVEL_DETECTION", true));
    expect(screen.getByText("level:")).toBeInTheDocument();
    expect(screen.queryByText("error")).toBeNull();
  });
});
