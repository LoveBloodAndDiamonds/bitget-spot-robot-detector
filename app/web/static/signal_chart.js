/* ==========================================================================
   Интерактивный свечной график сигнала Bitget Spot (Lightweight Charts v4)
   ========================================================================== */

(function () {
  "use strict";

  const root = document.getElementById("signal-chart-root");
  if (!root) {
    return;
  }

  const signalId = root.dataset.signalId;
  const tradeId = root.dataset.tradeId || "";
  const displayTz = root.dataset.displayTz || "Europe/Moscow";

  const canvasEl = document.getElementById("signal-chart-canvas");
  const overlayEl = document.getElementById("signal-chart-overlay");
  const overlayTitleEl = document.getElementById("signal-chart-overlay-title");
  const overlayTextEl = document.getElementById("signal-chart-overlay-text");
  const retryBtn = document.getElementById("signal-chart-retry");
  const refreshBtn = document.getElementById("signal-chart-refresh");
  const measureBtn = document.getElementById("signal-chart-measure");
  const metaStatusEl = document.getElementById("signal-chart-status");

  const measureLayerEl = document.getElementById("signal-chart-measure-layer");
  const measureBoxEl = document.getElementById("signal-chart-measure-box");
  const measureBadgeEl = document.getElementById("signal-chart-measure-badge");
  const measureBadgePriceEl = document.getElementById("measure-badge-price");
  const measureBadgeBarsEl = document.getElementById("measure-badge-bars");
  const measureLineH = document.getElementById("measure-line-h");
  const measureLineV = document.getElementById("measure-line-v");
  const measureArrowH = document.getElementById("measure-arrow-h");
  const measureArrowV = document.getElementById("measure-arrow-v");

  const intervalButtons = Array.from(root.querySelectorAll("[data-chart-interval]"));

  let currentInterval = "1m";
  let currentPrecision = 4;
  let chart = null;
  let candleSeries = null;
  let volumeSeries = null;
  let detectPriceLine = null;
  let tradePriceLines = [];
  let activeAbort = null;

  // Состояние линейки измерений (Shift + ЛКМ, как в TradingView)
  let measureArmed = false;
  let measureState = "idle";
  let measurePointA = null;
  let measurePointB = null;
  let isDraggingMeasure = false;
  let measureDownX = 0;
  let measureDownY = 0;
  let plainDownPos = null;
  let shiftHeld = false;

  const INTERVAL_MINUTES = {
    "1m": 1,
    "5m": 5,
    "15m": 15,
  };

  function createTimeFormatter(includeDate) {
    try {
      return new Intl.DateTimeFormat("ru-RU", {
        timeZone: displayTz,
        day: includeDate ? "2-digit" : undefined,
        month: includeDate ? "2-digit" : undefined,
        hour: "2-digit",
        minute: "2-digit",
        hour12: false,
      });
    } catch (_) {
      return new Intl.DateTimeFormat("ru-RU", {
        day: includeDate ? "2-digit" : undefined,
        month: includeDate ? "2-digit" : undefined,
        hour: "2-digit",
        minute: "2-digit",
        hour12: false,
      });
    }
  }

  const shortTimeFmt = createTimeFormatter(false);
  const fullTimeFmt = createTimeFormatter(true);

  function formatUnixSec(unixSec, includeDate) {
    const dt = new Date(Number(unixSec) * 1000);
    return (includeDate ? fullTimeFmt : shortTimeFmt).format(dt);
  }

  function showOverlay(title, text, showRetry) {
    if (!overlayEl) return;
    if (overlayTitleEl) overlayTitleEl.textContent = title;
    if (overlayTextEl) overlayTextEl.textContent = text || "";
    if (retryBtn) retryBtn.hidden = !showRetry;
    overlayEl.hidden = false;
  }

  function hideOverlay() {
    if (overlayEl) overlayEl.hidden = true;
  }

  function setStatus(text) {
    if (metaStatusEl) {
      metaStatusEl.textContent = text;
    }
  }

  function syncButtonStates() {
    intervalButtons.forEach(function (btn) {
      const tf = btn.dataset.chartInterval;
      btn.classList.toggle("is-active", tf === currentInterval);
    });
  }

  function ensureChart() {
    if (chart) {
      return true;
    }
    if (!window.LightweightCharts || !canvasEl) {
      showOverlay(
        "Библиотека графиков недоступна",
        "Не удалось загрузить Lightweight Charts. Обновите страницу.",
        true
      );
      return false;
    }

    const LWC = window.LightweightCharts;
    chart = LWC.createChart(canvasEl, {
      width: canvasEl.clientWidth || 720,
      height: canvasEl.clientHeight || 440,
      layout: {
        background: { type: LWC.ColorType.Solid, color: "#10151C" },
        textColor: "#94A3B8",
        fontFamily: '"JetBrains Mono", "Inter", monospace',
        fontSize: 11,
      },
      grid: {
        vertLines: { color: "rgba(30, 41, 55, 0.6)" },
        horzLines: { color: "rgba(30, 41, 55, 0.6)" },
      },
      crosshair: {
        mode: LWC.CrosshairMode.Normal,
        vertLine: {
          color: "rgba(0, 240, 255, 0.45)",
          labelBackgroundColor: "#1E2937",
        },
        horzLine: {
          color: "rgba(0, 240, 255, 0.45)",
          labelBackgroundColor: "#1E2937",
        },
      },
      rightPriceScale: {
        borderColor: "#1E2937",
        scaleMargins: {
          top: 0.1,
          bottom: 0.24,
        },
      },
      timeScale: {
        borderColor: "#1E2937",
        timeVisible: true,
        secondsVisible: false,
        tickMarkFormatter: function (time) {
          return formatUnixSec(time, false);
        },
      },
      localization: {
        timeFormatter: function (time) {
          return formatUnixSec(time, true);
        },
      },
    });

    candleSeries = chart.addCandlestickSeries({
      upColor: "#00C896",
      downColor: "#F6465D",
      wickUpColor: "#00C896",
      wickDownColor: "#F6465D",
      borderVisible: false,
    });

    volumeSeries = chart.addHistogramSeries({
      priceFormat: { type: "volume" },
      priceScaleId: "",
      lastValueVisible: false,
      priceLineVisible: false,
    });

    volumeSeries.priceScale().applyOptions({
      scaleMargins: {
        top: 0.78,
        bottom: 0,
      },
    });

    if (window.ResizeObserver) {
      const resizeObserver = new ResizeObserver(function (entries) {
        if (!chart || !entries.length) return;
        const rect = entries[0].contentRect;
        if (rect.width > 0 && rect.height > 0) {
          chart.applyOptions({
            width: Math.floor(rect.width),
            height: Math.floor(rect.height),
          });
          renderMeasure();
        }
      });
      resizeObserver.observe(canvasEl);
    }

    chart.timeScale().subscribeVisibleLogicalRangeChange(function () {
      if (measureState !== "idle") {
        renderMeasure();
      }
    });

    return true;
  }

  function pluralBars(n) {
    const abs = Math.abs(Math.round(n));
    const mod100 = abs % 100;
    const mod10 = abs % 10;
    if (mod100 >= 11 && mod100 <= 14) return abs + " баров";
    if (mod10 === 1) return abs + " бар";
    if (mod10 >= 2 && mod10 <= 4) return abs + " бара";
    return abs + " баров";
  }

  function formatMeasureDuration(barsCount) {
    const minutes = Math.abs(Math.round(barsCount)) * (INTERVAL_MINUTES[currentInterval] || 1);
    if (minutes === 0) return "0м";
    const days = Math.floor(minutes / 1440);
    const hours = Math.floor((minutes % 1440) / 60);
    const mins = minutes % 60;
    const parts = [];
    if (days > 0) parts.push(days + "д");
    if (hours > 0) parts.push(hours + "ч");
    if (mins > 0 && days === 0) parts.push(mins + "м");
    return parts.join(" ");
  }

  function getPlotBounds() {
    if (!canvasEl || !chart) {
      return { width: 0, height: 0 };
    }
    let priceScaleWidth = 60;
    let timeScaleHeight = 28;
    try {
      const pw = chart.priceScale("right").width();
      if (typeof pw === "number" && pw > 0) priceScaleWidth = pw;
    } catch (_) {}
    try {
      const th = chart.timeScale().height();
      if (typeof th === "number" && th > 0) timeScaleHeight = th;
    } catch (_) {}
    return {
      width: Math.max(0, canvasEl.clientWidth - priceScaleWidth),
      height: Math.max(0, canvasEl.clientHeight - timeScaleHeight),
    };
  }

  function clientToLocalPoint(clientX, clientY, clampToPlot) {
    if (!canvasEl || !chart || !candleSeries) return null;
    const rect = canvasEl.getBoundingClientRect();
    const bounds = getPlotBounds();
    if (bounds.width <= 0 || bounds.height <= 0) return null;

    let x = clientX - rect.left;
    let y = clientY - rect.top;

    if (clampToPlot) {
      x = Math.max(0, Math.min(bounds.width, x));
      y = Math.max(0, Math.min(bounds.height, y));
    } else if (x < 0 || y < 0 || x > bounds.width || y > bounds.height) {
      return null;
    }

    const logical = chart.timeScale().coordinateToLogical(x);
    const price = candleSeries.coordinateToPrice(y);
    if (logical === null || price === null || !Number.isFinite(logical) || !Number.isFinite(price)) {
      return null;
    }
    return { logical: logical, price: price };
  }

  function syncMeasureCursor() {
    if (canvasEl) {
      const active = measureArmed || measureState === "selecting" || shiftHeld;
      canvasEl.classList.toggle("is-measure-mode", active);
    }
    if (measureBtn) {
      measureBtn.classList.toggle("is-active", measureArmed || measureState === "selecting");
      measureBtn.setAttribute(
        "aria-pressed",
        measureArmed || measureState === "selecting" ? "true" : "false"
      );
    }
  }

  function clearMeasure() {
    measureState = "idle";
    measurePointA = null;
    measurePointB = null;
    isDraggingMeasure = false;
    if (measureLayerEl) {
      measureLayerEl.hidden = true;
      measureLayerEl.classList.remove("is-down");
    }
    syncMeasureCursor();
  }

  function renderMeasure() {
    if (
      !measureLayerEl ||
      !measureBoxEl ||
      !measureBadgeEl ||
      !chart ||
      !candleSeries ||
      measureState === "idle" ||
      !measurePointA ||
      !measurePointB
    ) {
      if (measureLayerEl) measureLayerEl.hidden = true;
      return;
    }

    const x1 = chart.timeScale().logicalToCoordinate(measurePointA.logical);
    const x2 = chart.timeScale().logicalToCoordinate(measurePointB.logical);
    const y1 = candleSeries.priceToCoordinate(measurePointA.price);
    const y2 = candleSeries.priceToCoordinate(measurePointB.price);

    if (
      x1 === null ||
      x2 === null ||
      y1 === null ||
      y2 === null ||
      !Number.isFinite(x1) ||
      !Number.isFinite(x2) ||
      !Number.isFinite(y1) ||
      !Number.isFinite(y2)
    ) {
      measureLayerEl.hidden = true;
      return;
    }

    const bounds = getPlotBounds();
    const left = Math.min(x1, x2);
    const top = Math.min(y1, y2);
    const width = Math.max(1, Math.abs(x2 - x1));
    const height = Math.max(1, Math.abs(y2 - y1));

    const priceDelta = measurePointB.price - measurePointA.price;
    const isDown = priceDelta < 0;
    const pctDelta =
      measurePointA.price !== 0 ? (priceDelta / Math.abs(measurePointA.price)) * 100 : 0;
    const barsDelta = Math.round(Math.abs(measurePointB.logical - measurePointA.logical));

    measureLayerEl.classList.toggle("is-down", isDown);
    measureLayerEl.style.width = bounds.width + "px";
    measureLayerEl.style.height = bounds.height + "px";
    measureLayerEl.hidden = false;

    measureBoxEl.style.left = left + "px";
    measureBoxEl.style.top = top + "px";
    measureBoxEl.style.width = width + "px";
    measureBoxEl.style.height = height + "px";

    const midY = height / 2;
    const midX = width / 2;
    if (measureLineH && measureArrowH) {
      measureLineH.setAttribute("x1", "0");
      measureLineH.setAttribute("y1", String(midY));
      measureLineH.setAttribute("x2", String(width));
      measureLineH.setAttribute("y2", String(midY));
      if (width >= 14) {
        const goRight = x2 >= x1;
        const tipX = goRight ? width : 0;
        const baseX = goRight ? width - 7 : 7;
        measureArrowH.setAttribute(
          "points",
          tipX + "," + midY + " " + baseX + "," + (midY - 4) + " " + baseX + "," + (midY + 4)
        );
      } else {
        measureArrowH.setAttribute("points", "");
      }
    }

    if (measureLineV && measureArrowV) {
      measureLineV.setAttribute("x1", String(midX));
      measureLineV.setAttribute("y1", "0");
      measureLineV.setAttribute("x2", String(midX));
      measureLineV.setAttribute("y2", String(height));
      if (height >= 14) {
        const goUp = y2 <= y1;
        const tipY = goUp ? 0 : height;
        const baseY = goUp ? 7 : height - 7;
        measureArrowV.setAttribute(
          "points",
          midX + "," + tipY + " " + (midX - 4) + "," + baseY + " " + (midX + 4) + "," + baseY
        );
      } else {
        measureArrowV.setAttribute("points", "");
      }
    }

    const sign = priceDelta > 0 ? "+" : priceDelta < 0 ? "-" : "";
    const absPriceStr = Math.abs(priceDelta).toFixed(currentPrecision);
    const pctStr = (pctDelta > 0 ? "+" : pctDelta < 0 ? "-" : "") + Math.abs(pctDelta).toFixed(2) + "%";

    if (measureBadgePriceEl) {
      measureBadgePriceEl.textContent = sign + absPriceStr + " (" + pctStr + ")";
    }
    if (measureBadgeBarsEl) {
      measureBadgeBarsEl.textContent =
        pluralBars(barsDelta) + " · " + formatMeasureDuration(barsDelta);
    }

    const badgeW = measureBadgeEl.offsetWidth || 140;
    const badgeH = measureBadgeEl.offsetHeight || 40;
    const centerX = left + width / 2;
    const clampedX = Math.max(badgeW / 2 + 6, Math.min(bounds.width - badgeW / 2 - 6, centerX));

    let badgeTop = isDown ? top + height + 8 : top - badgeH - 8;
    if (badgeTop < 6) {
      badgeTop = Math.min(bounds.height - badgeH - 6, top + height + 8);
    } else if (badgeTop + badgeH > bounds.height - 6) {
      badgeTop = Math.max(6, top - badgeH - 8);
    }

    measureBadgeEl.style.left = clampedX + "px";
    measureBadgeEl.style.top = badgeTop + "px";
  }

  async function loadCandles() {
    if (!ensureChart()) {
      return;
    }

    if (activeAbort) {
      activeAbort.abort();
    }
    activeAbort = new AbortController();

    const exLabel = "Bitget Spot";
    showOverlay("Загрузка свечей...", exLabel + " · " + currentInterval, false);
    setStatus("Загрузка " + exLabel + " (" + currentInterval + ")...");

    const url =
      "/api/signals/" +
      encodeURIComponent(signalId) +
      "/candles?interval=" +
      encodeURIComponent(currentInterval) +
      (tradeId ? "&trade_id=" + encodeURIComponent(tradeId) : "");

    try {
      const resp = await fetch(url, {
        credentials: "same-origin",
        signal: activeAbort.signal,
        headers: { Accept: "application/json" },
      });

      if (resp.status === 401) {
        window.location.href = "/login";
        return;
      }

      const payload = await resp.json().catch(function () {
        return {};
      });

      if (!resp.ok) {
        const msg = payload.detail || "Биржа временно недоступна (HTTP " + resp.status + ")";
        showOverlay("Не удалось загрузить свечи", msg, true);
        setStatus("Ошибка загрузки");
        return;
      }

      const candles = Array.isArray(payload.candles) ? payload.candles : [];
      const volume = Array.isArray(payload.volume) ? payload.volume : [];
      const markers = Array.isArray(payload.markers) ? payload.markers : [];

      if (!candles.length) {
        candleSeries.setData([]);
        volumeSeries.setData([]);
        candleSeries.setMarkers([]);
        showOverlay(
          "Нет данных по свечам",
          "Bitget Spot не вернул свечи за этот период.",
          true
        );
        setStatus("0 свечей");
        return;
      }

      const precision = Number.isInteger(payload.price_precision) ? payload.price_precision : 4;
      const minMove = typeof payload.price_min_move === "number" ? payload.price_min_move : 0.0001;
      currentPrecision = precision;
      candleSeries.applyOptions({
        priceFormat: {
          type: "price",
          precision: precision,
          minMove: minMove,
        },
      });

      candleSeries.setData(candles);
      volumeSeries.setData(volume);
      candleSeries.setMarkers(markers);

      if (detectPriceLine) {
        candleSeries.removePriceLine(detectPriceLine);
        detectPriceLine = null;
      }
      tradePriceLines.forEach(function (line) {
        try {
          candleSeries.removePriceLine(line);
        } catch (_) {}
      });
      tradePriceLines = [];

      if (typeof payload.detect_price === "number" && payload.detect_price > 0) {
        detectPriceLine = candleSeries.createPriceLine({
          price: payload.detect_price,
          color: "#00F0FF",
          lineWidth: 1,
          lineStyle: window.LightweightCharts.LineStyle.Dashed,
          axisLabelVisible: true,
          title: "Детект",
        });
      }

      // Отрисовываем уровни сделки (Вход SPOT, SL, TP), если по сигналу была открыта позиция
      const trade = payload.trade;
      if (trade && typeof trade.entry_price === "number" && trade.entry_price > 0) {
        tradePriceLines.push(
          candleSeries.createPriceLine({
            price: trade.entry_price,
            color: "#F5B841",
            lineWidth: 2,
            lineStyle: window.LightweightCharts.LineStyle.Solid,
            axisLabelVisible: true,
            title: "Вход SPOT",
          })
        );
        if (typeof trade.stop_loss_price === "number" && trade.stop_loss_price > 0) {
          tradePriceLines.push(
            candleSeries.createPriceLine({
              price: trade.stop_loss_price,
              color: "#F6465D",
              lineWidth: 1,
              lineStyle: window.LightweightCharts.LineStyle.Dashed,
              axisLabelVisible: true,
              title: "SL",
            })
          );
        }
        if (typeof trade.take_profit_price === "number" && trade.take_profit_price > 0) {
          tradePriceLines.push(
            candleSeries.createPriceLine({
              price: trade.take_profit_price,
              color: "#00C896",
              lineWidth: 1,
              lineStyle: window.LightweightCharts.LineStyle.Dashed,
              axisLabelVisible: true,
              title: "TP",
            })
          );
        }
      }

      chart.timeScale().fitContent();
      hideOverlay();
      setStatus(
        exLabel +
          " · " +
          currentInterval +
          " · " +
          candles.length +
          " свечей · " +
          markers.length +
          " марк."
      );
    } catch (err) {
      if (err && err.name === "AbortError") {
        return;
      }
      showOverlay("Сетевая ошибка", "Не удалось получить ответ сервера. Попробуйте ещё раз.", true);
      setStatus("Ошибка сети");
    }
  }

  intervalButtons.forEach(function (btn) {
    btn.addEventListener("click", function () {
      const targetTf = btn.dataset.chartInterval;
      if (!targetTf || targetTf === currentInterval) return;
      currentInterval = targetTf;
      clearMeasure();
      syncButtonStates();
      loadCandles();
    });
  });

  if (measureBtn) {
    measureBtn.addEventListener("click", function () {
      if (measureArmed || measureState === "selecting") {
        measureArmed = false;
        clearMeasure();
      } else {
        clearMeasure();
        measureArmed = true;
        syncMeasureCursor();
      }
    });
  }

  if (canvasEl) {
    canvasEl.addEventListener(
      "mousedown",
      function (event) {
        if (event.button !== 0 || !chart || !candleSeries) return;

        if (measureState === "selecting") {
          event.preventDefault();
          event.stopPropagation();
          const ptB = clientToLocalPoint(event.clientX, event.clientY, true);
          if (ptB) {
            measurePointB = ptB;
          }
          measureState = "pinned";
          measureArmed = false;
          isDraggingMeasure = false;
          renderMeasure();
          syncMeasureCursor();
          return;
        }

        if (event.shiftKey || measureArmed) {
          const ptA = clientToLocalPoint(event.clientX, event.clientY, false);
          if (!ptA) return;
          event.preventDefault();
          event.stopPropagation();
          measurePointA = ptA;
          measurePointB = { logical: ptA.logical, price: ptA.price };
          measureState = "selecting";
          isDraggingMeasure = true;
          measureDownX = event.clientX;
          measureDownY = event.clientY;
          renderMeasure();
          syncMeasureCursor();
          return;
        }

        if (measureState === "pinned") {
          plainDownPos = { x: event.clientX, y: event.clientY };
        }
      },
      true
    );
  }

  window.addEventListener("mousemove", function (event) {
    if (measureState !== "selecting") return;
    const pt = clientToLocalPoint(event.clientX, event.clientY, true);
    if (!pt) return;
    measurePointB = pt;
    renderMeasure();
  });

  window.addEventListener("mouseup", function (event) {
    if (isDraggingMeasure && measureState === "selecting") {
      isDraggingMeasure = false;
      const dist = Math.hypot(event.clientX - measureDownX, event.clientY - measureDownY);
      if (dist > 6) {
        const ptB = clientToLocalPoint(event.clientX, event.clientY, true);
        if (ptB) {
          measurePointB = ptB;
        }
        measureState = "pinned";
        measureArmed = false;
        renderMeasure();
        syncMeasureCursor();
      }
      return;
    }

    if (plainDownPos && measureState === "pinned") {
      const dist = Math.hypot(event.clientX - plainDownPos.x, event.clientY - plainDownPos.y);
      plainDownPos = null;
      if (dist <= 4) {
        clearMeasure();
      }
    }
  });

  window.addEventListener("keydown", function (event) {
    if (event.key === "Shift") {
      shiftHeld = true;
      syncMeasureCursor();
    } else if (event.key === "Escape") {
      measureArmed = false;
      clearMeasure();
    }
  });

  window.addEventListener("keyup", function (event) {
    if (event.key === "Shift") {
      shiftHeld = false;
      syncMeasureCursor();
    }
  });

  window.addEventListener("blur", function () {
    shiftHeld = false;
    syncMeasureCursor();
  });

  if (retryBtn) {
    retryBtn.addEventListener("click", function () {
      loadCandles();
    });
  }

  if (refreshBtn) {
    refreshBtn.addEventListener("click", function () {
      loadCandles();
    });
  }

  syncButtonStates();
  loadCandles();
})();
