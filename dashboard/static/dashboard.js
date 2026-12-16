(() => {
  "use strict";

  const DEFAULT_POLL_INTERVAL_MS = 2000;
  const parsedInterval = Number.parseInt(
    document.body.dataset.pollIntervalMs || "",
    10,
  );
  const POLL_INTERVAL_MS =
    Number.isFinite(parsedInterval) && parsedInterval >= 500
      ? parsedInterval
      : DEFAULT_POLL_INTERVAL_MS;

  const elements = {
    modelVersion: document.getElementById("model-version"),
    lastRefreshed: document.getElementById("last-refreshed"),
    databaseStatus: document.getElementById("database-status"),
    errorBanner: document.getElementById("error-banner"),
    predictionCount: document.getElementById("prediction-count"),
    avgProbability: document.getElementById("avg-probability"),
    completedWindowCount: document.getElementById("completed-window-count"),
    latestPredictionTime: document.getElementById(
      "summary-latest-prediction-time",
    ),
    latestWindowEnd: document.getElementById("summary-latest-window-end"),
    riskChart: document.getElementById("risk-chart"),
    trendChart: document.getElementById("trend-chart"),
    latestWindowEmpty: document.getElementById("latest-window-empty"),
    latestWindowContent: document.getElementById("latest-window-content"),
    latestWindowStart: document.getElementById("latest-window-start"),
    latestWindowEndValue: document.getElementById("latest-window-end"),
    latestWindowModel: document.getElementById("latest-window-model"),
    latestWindowEvents: document.getElementById("latest-window-events"),
    latestWindowDefaults: document.getElementById("latest-window-defaults"),
    latestWindowAvg: document.getElementById("latest-window-avg"),
    latestWindowLow: document.getElementById("latest-window-low"),
    latestWindowMedium: document.getElementById("latest-window-medium"),
    latestWindowHigh: document.getElementById("latest-window-high"),
    predictionsEmpty: document.getElementById("predictions-empty"),
    predictionsBody: document.getElementById("predictions-body"),
  };

  let lastSnapshot = null;
  let inFlight = false;
  let riskChart = null;
  let trendChart = null;

  function setText(element, value) {
    if (element) {
      element.textContent =
        value === null || value === undefined || value === "" ? "--" : String(value);
    }
  }

  function asNumber(value) {
    const numberValue = Number(value);
    return Number.isFinite(numberValue) ? numberValue : null;
  }

  function formatCount(value) {
    const numberValue = asNumber(value);
    return numberValue === null
      ? "--"
      : Math.trunc(numberValue).toLocaleString("zh-CN");
  }

  function formatProbability(value) {
    const numberValue = asNumber(value);
    if (numberValue === null) {
      return "--";
    }
    return `${(numberValue * 100).toFixed(2)}%`;
  }

  function setDatabaseStatus(kind, label) {
    if (!elements.databaseStatus) {
      return;
    }
    elements.databaseStatus.textContent = label;
    elements.databaseStatus.classList.remove(
      "status-online",
      "status-pending",
      "status-error",
    );
    elements.databaseStatus.classList.add(kind);
  }

  function showError(message) {
    const retainedMessage = lastSnapshot
      ? "已保留上次成功快照。"
      : "尚未获取到成功快照。";
    if (elements.errorBanner) {
      elements.errorBanner.textContent = `${message} ${retainedMessage}`;
      elements.errorBanner.hidden = false;
    }
    setDatabaseStatus("status-error", "不可用");
  }

  function clearError() {
    if (elements.errorBanner) {
      elements.errorBanner.textContent = "";
      elements.errorBanner.hidden = true;
    }
  }

  function ensureCharts() {
    if (!window.echarts) {
      return;
    }
    if (!riskChart && elements.riskChart) {
      riskChart = window.echarts.init(elements.riskChart);
    }
    if (!trendChart && elements.trendChart) {
      trendChart = window.echarts.init(elements.trendChart);
    }
  }

  function renderRiskChart(distribution) {
    if (!riskChart) {
      return;
    }
    const labels = ["LOW", "MEDIUM", "HIGH"];
    const values = labels.map((label) => asNumber(distribution?.[label]) ?? 0);
    riskChart.setOption({
      animationDuration: 350,
      color: ["#2f9e6b", "#d98a1c", "#d64545"],
      tooltip: {
        trigger: "axis",
        axisPointer: { type: "shadow" },
      },
      grid: { left: 42, right: 18, top: 24, bottom: 34 },
      xAxis: {
        type: "category",
        data: labels,
        axisTick: { show: false },
        axisLine: { lineStyle: { color: "#cbd7e5" } },
      },
      yAxis: {
        type: "value",
        minInterval: 1,
        axisLabel: { color: "#607087" },
        splitLine: { lineStyle: { color: "#edf2f7" } },
      },
      series: [
        {
          name: "预测数",
          type: "bar",
          barMaxWidth: 48,
          data: values,
          itemStyle: { borderRadius: [6, 6, 0, 0] },
          label: {
            show: true,
            position: "top",
            color: "#132238",
          },
        },
      ],
    });
  }

  function renderTrendChart(windows) {
    if (!trendChart) {
      return;
    }
    const rows = Array.isArray(windows) ? windows : [];
    const labels = rows.map((row) => row.window_end);
    const probabilities = rows.map((row) => asNumber(row.avg_probability_default));
    const eventCounts = rows.map((row) => asNumber(row.event_count) ?? 0);

    trendChart.setOption(
      {
        animationDuration: 350,
        color: ["#1f72d1", "#2f9e6b"],
        tooltip: {
          trigger: "axis",
        },
        legend: {
          top: 0,
          right: 8,
          data: ["平均违约概率", "事件数"],
          textStyle: { color: "#607087" },
        },
        grid: { left: 48, right: 52, top: 46, bottom: 52 },
        xAxis: {
          type: "category",
          data: labels,
          boundaryGap: labels.length > 0,
          axisLabel: {
            color: "#607087",
            interval: 0,
            rotate: labels.length > 4 ? 20 : 0,
            hideOverlap: true,
          },
          axisLine: { lineStyle: { color: "#cbd7e5" } },
        },
        yAxis: [
          {
            type: "value",
            name: "概率",
            min: 0,
            max: 1,
            axisLabel: {
              color: "#607087",
              formatter: (value) => `${Math.round(value * 100)}%`,
            },
            splitLine: { lineStyle: { color: "#edf2f7" } },
          },
          {
            type: "value",
            name: "事件数",
            minInterval: 1,
            axisLabel: { color: "#607087" },
            splitLine: { show: false },
          },
        ],
        series: [
          {
            name: "平均违约概率",
            type: "line",
            yAxisIndex: 0,
            smooth: true,
            connectNulls: false,
            symbolSize: 7,
            data: probabilities,
          },
          {
            name: "事件数",
            type: "bar",
            yAxisIndex: 1,
            barMaxWidth: 28,
            data: eventCounts,
            itemStyle: { borderRadius: [4, 4, 0, 0], opacity: 0.72 },
          },
        ],
        graphic:
          rows.length === 0
            ? [
                {
                  type: "text",
                  left: "center",
                  top: "middle",
                  style: {
                    text: "暂无已完成窗口数据",
                    fill: "#7b8a9d",
                    fontSize: 14,
                  },
                },
              ]
            : [],
      },
      true,
    );
  }

  function renderSummary(summary) {
    setText(elements.predictionCount, formatCount(summary?.prediction_count));
    setText(
      elements.avgProbability,
      formatProbability(summary?.avg_probability_default),
    );
    setText(
      elements.completedWindowCount,
      formatCount(summary?.completed_window_count),
    );
    setText(
      elements.latestPredictionTime,
      summary?.latest_prediction_time,
    );
    setText(elements.latestWindowEnd, summary?.latest_window_end);
  }

  function renderLatestWindow(latestWindow) {
    const hasWindow = latestWindow !== null && latestWindow !== undefined;
    if (elements.latestWindowEmpty) {
      elements.latestWindowEmpty.hidden = hasWindow;
    }
    if (elements.latestWindowContent) {
      elements.latestWindowContent.hidden = !hasWindow;
    }
    if (!hasWindow) {
      return;
    }
    setText(elements.latestWindowStart, latestWindow.window_start);
    setText(elements.latestWindowEndValue, latestWindow.window_end);
    setText(elements.latestWindowModel, latestWindow.model_version);
    setText(elements.latestWindowEvents, formatCount(latestWindow.event_count));
    setText(
      elements.latestWindowDefaults,
      formatCount(latestWindow.default_count),
    );
    setText(
      elements.latestWindowAvg,
      formatProbability(latestWindow.avg_probability_default),
    );
    setText(elements.latestWindowLow, formatCount(latestWindow.low_risk_count));
    setText(
      elements.latestWindowMedium,
      formatCount(latestWindow.medium_risk_count),
    );
    setText(
      elements.latestWindowHigh,
      formatCount(latestWindow.high_risk_count),
    );
  }

  function predictionColumns(row) {
    return [
      row.schema_version,
      row.application_id,
      row.event_time,
      row.ingest_time,
      row.prediction_time,
      formatProbability(row.probability_default),
      formatCount(row.prediction),
      row.risk_band,
      row.model_version,
    ];
  }

  function renderPredictions(predictions) {
    const rows = Array.isArray(predictions) ? predictions : [];
    if (elements.predictionsEmpty) {
      elements.predictionsEmpty.hidden = rows.length > 0;
    }
    if (!elements.predictionsBody) {
      return;
    }
    elements.predictionsBody.replaceChildren();

    for (const row of rows) {
      const tableRow = document.createElement("tr");
      for (const value of predictionColumns(row)) {
        const cell = document.createElement("td");
        cell.textContent =
          value === null || value === undefined || value === ""
            ? "--"
            : String(value);
        tableRow.appendChild(cell);
      }
      elements.predictionsBody.appendChild(tableRow);
    }
  }

  function renderSnapshot(snapshot) {
    lastSnapshot = snapshot;
    setText(elements.modelVersion, snapshot.model_version);
    setText(elements.lastRefreshed, snapshot.generated_at);
    clearError();
    setDatabaseStatus("status-online", "正常");
    renderSummary(snapshot.summary);
    renderRiskChart(snapshot.risk_distribution);
    renderTrendChart(snapshot.windows);
    renderLatestWindow(snapshot.latest_window);
    renderPredictions(snapshot.recent_predictions);
  }

  async function refresh() {
    if (inFlight) {
      return;
    }
    inFlight = true;
    try {
      const response = await fetch("/api/dashboard", {
        cache: "no-store",
        headers: { Accept: "application/json" },
      });
      if (!response.ok) {
        showError(
          response.status === 503
            ? "数据库暂时不可用。"
            : "Dashboard 刷新失败。",
        );
        return;
      }
      const snapshot = await response.json();
      renderSnapshot(snapshot);
    } catch (error) {
      showError("无法连接 Dashboard 服务。");
    } finally {
      inFlight = false;
      window.setTimeout(refresh, POLL_INTERVAL_MS);
    }
  }

  function handleResize() {
    if (riskChart) {
      riskChart.resize();
    }
    if (trendChart) {
      trendChart.resize();
    }
  }

  ensureCharts();
  window.addEventListener("resize", handleResize);
  refresh();
})();
