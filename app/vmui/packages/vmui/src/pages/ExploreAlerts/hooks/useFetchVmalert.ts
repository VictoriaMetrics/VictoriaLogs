import { useCallback, useEffect, useState } from "preact/compat";

const getErrorMessage = (response: Response, body: string) => {
  let message = body;
  try {
    // vmalert returns {"error": "..."}, while VictoriaLogs returns {"msg": "..."}
    const { error, msg } = JSON.parse(body);
    message = error || msg || body;
  } catch {
    // The body isn't JSON when the error is returned by a proxy.
  }
  return `${response.status} ${message || response.statusText}`.trim();
};

export const useFetchVmalert = <T>(url: string) => {
  const [data, setData] = useState<T>();
  const [error, setError] = useState("");
  const [isLoading, setIsLoading] = useState(true);
  const [refreshCount, setRefreshCount] = useState(0);

  const refresh = useCallback(() => setRefreshCount(prev => prev + 1), []);

  useEffect(() => {
    const controller = new AbortController();
    const { signal } = controller;

    const fetchData = async () => {
      setIsLoading(true);
      try {
        const response = await fetch(url, { signal });
        const body = await response.text();
        if (!response.ok) throw new Error(getErrorMessage(response, body));
        setData(JSON.parse(body));
        setError("");
      } catch (e) {
        if (signal.aborted) return;
        setError(e instanceof Error ? e.message : String(e));
      }
      setIsLoading(false);
    };

    fetchData();
    return () => controller.abort();
  }, [url, refreshCount]);

  return { data, error, isLoading, refresh };
};
