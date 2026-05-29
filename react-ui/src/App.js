import React, { useEffect, useState } from "react";

function App() {
  const [status, setStatus] = useState(null);

  useEffect(() => {
    fetch("http://localhost:8000/api/status")
      .then((res) => res.json())
      .then((data) => setStatus(data))
      .catch(() => {});
  }, []);

  return (
    <div style={{ padding: "30px", fontFamily: "Arial" }}>
      <h1>CDC Monitoring Dashboard</h1>

      <div data-testid="freshness-indicator">
  {status
    ? (status.pipeline_lag_seconds < 300 ? "Fresh" : "Stale")
    : "Loading"}
</div>

      <p>Pipeline Lag: {status?.pipeline_lag_seconds ?? "-"}</p>
      <p>Last Processed: {status?.last_processed_at ?? "-"}</p>
    </div>
  );
}

export default App;