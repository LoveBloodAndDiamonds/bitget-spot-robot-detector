/* ==========================================================================
   Bitget Spot Robot Detector — браузерные звуковые и push-уведомления
   ========================================================================== */
(function () {
  "use strict";

  const STORAGE_KEY = "bitget_spot_detector_alerts_v1";
  const POLL_INTERVAL_MS = 3000;
  const API_LATEST_URL = "/api/signals/latest-id";

  const DEFAULT_PREFS = {
    soundEnabled: true,
    pushEnabled: false,
  };

  let audioCtx = null;
  let lastSeenId = null;
  let pollTimer = null;
  let authStopped = false;

  /** Загружает сохранённые настройки уведомлений из localStorage. */
  function loadPrefs() {
    try {
      const raw = window.localStorage.getItem(STORAGE_KEY);
      if (!raw) {
        return { ...DEFAULT_PREFS };
      }
      const parsed = JSON.parse(raw);
      return {
        soundEnabled:
          typeof parsed.soundEnabled === "boolean"
            ? parsed.soundEnabled
            : DEFAULT_PREFS.soundEnabled,
        pushEnabled:
          typeof parsed.pushEnabled === "boolean"
            ? parsed.pushEnabled
            : DEFAULT_PREFS.pushEnabled,
      };
    } catch (_err) {
      return { ...DEFAULT_PREFS };
    }
  }

  /** Сохраняет настройки уведомлений в localStorage. */
  function savePrefs(prefs) {
    try {
      window.localStorage.setItem(STORAGE_KEY, JSON.stringify(prefs));
    } catch (_err) {
      // Игнорируем ограничения приватного режима браузера
    }
  }

  /** Возвращает или инициализирует AudioContext (Web Audio API без внешних файлов). */
  function ensureAudioContext() {
    const AudioCtx = window.AudioContext || window.webkitAudioContext;
    if (!AudioCtx) {
      return null;
    }
    if (!audioCtx) {
      audioCtx = new AudioCtx();
    }
    if (audioCtx.state === "suspended") {
      audioCtx.resume().catch(function () {});
    }
    return audioCtx;
  }

  /** Воспроизводит короткий двухтоновый звонок через Web Audio API. */
  function playChime() {
    const ctx = ensureAudioContext();
    if (!ctx) {
      return;
    }

    const now = ctx.currentTime;
    const notes = [
      { freq: 880, start: 0.0, duration: 0.14, peak: 0.16 },
      { freq: 1318.5, start: 0.09, duration: 0.24, peak: 0.14 },
    ];

    notes.forEach(function (note) {
      const osc = ctx.createOscillator();
      const gain = ctx.createGain();
      osc.type = "sine";
      osc.frequency.setValueAtTime(note.freq, now + note.start);

      gain.gain.setValueAtTime(0.0001, now + note.start);
      gain.gain.exponentialRampToValueAtTime(note.peak, now + note.start + 0.015);
      gain.gain.exponentialRampToValueAtTime(0.0001, now + note.start + note.duration);

      osc.connect(gain);
      gain.connect(ctx.destination);

      osc.start(now + note.start);
      osc.stop(now + note.start + note.duration + 0.02);
    });
  }

  /** Показывает короткое всплывающее уведомление в правом нижнем углу интерфейса. */
  function showToast(title, body, href) {
    const stack = document.getElementById("toast-stack");
    if (!stack) {
      return;
    }

    const item = document.createElement(href ? "a" : "div");
    item.className = "toast-item";
    if (href) {
      item.href = href;
    }

    const titleEl = document.createElement("div");
    titleEl.className = "toast-title";
    titleEl.textContent = title;

    const bodyEl = document.createElement("div");
    bodyEl.className = "toast-body";
    bodyEl.textContent = body;

    item.appendChild(titleEl);
    item.appendChild(bodyEl);
    stack.appendChild(item);

    window.setTimeout(function () {
      item.remove();
    }, 6500);
  }

  /** Отправляет системное браузерное уведомление через Web Notification API. */
  function showBrowserNotification(title, body, href) {
    if (!("Notification" in window) || Notification.permission !== "granted") {
      return;
    }
    try {
      const notif = new Notification(title, {
        body: body,
        tag: href || "bitget-spot-robot-alert",
      });
      notif.onclick = function () {
        window.focus();
        if (href) {
          window.location.href = href;
        }
        notif.close();
      };
    } catch (_err) {
      // Браузер может блокировать Notification в неактивном контексте
    }
  }

  /** Форматирует краткое описание сигнала для пуша и toast-уведомления. */
  function formatSignalSummary(sig) {
    const parts = [];
    if (sig.mode_label) {
      parts.push(sig.mode_label);
    }
    if (sig.period_text && sig.period_text !== "—") {
      parts.push("T " + sig.period_text);
    }
    if (sig.total_usd_text) {
      parts.push(sig.total_usd_text);
    }
    parts.push("Bitget Spot");
    return parts.join(" · ");
  }

  /** Определяет подпись текущего статуса разрешения Notification API. */
  function getPermissionLabel() {
    if (!("Notification" in window)) {
      return "Не поддерживается";
    }
    if (Notification.permission === "granted") {
      return "Разрешены";
    }
    if (Notification.permission === "denied") {
      return "Заблокированы";
    }
    return "Не запрошены";
  }

  /** Синхронизирует состояние кнопок шапки и чекбоксов меню с текущими настройками. */
  function syncUI(prefs) {
    const soundToggle = document.getElementById("pref-sound-enabled");
    const pushToggle = document.getElementById("pref-push-enabled");
    const permBadge = document.getElementById("alerts-perm-badge");
    const quickSoundBtn = document.getElementById("quick-sound-btn");
    const bellBtn = document.getElementById("alerts-bell-btn");

    if (soundToggle) {
      soundToggle.checked = prefs.soundEnabled;
    }
    if (pushToggle) {
      pushToggle.checked = prefs.pushEnabled;
    }
    if (permBadge) {
      permBadge.textContent = getPermissionLabel();
    }

    if (quickSoundBtn) {
      quickSoundBtn.classList.toggle("is-active", prefs.soundEnabled);
      quickSoundBtn.classList.toggle("is-muted", !prefs.soundEnabled);
      quickSoundBtn.setAttribute(
        "title",
        prefs.soundEnabled ? "Звук включён (нажмите для отключения)" : "Звук выключен"
      );
      const onIcon = quickSoundBtn.querySelector("[data-icon='sound-on']");
      const offIcon = quickSoundBtn.querySelector("[data-icon='sound-off']");
      if (onIcon && offIcon) {
        onIcon.hidden = !prefs.soundEnabled;
        offIcon.hidden = prefs.soundEnabled;
      }
    }

    if (bellBtn) {
      const anyActive = prefs.soundEnabled || prefs.pushEnabled;
      bellBtn.classList.toggle("is-active", anyActive);
      bellBtn.classList.toggle("is-muted", !anyActive);
    }
  }

  /** Запрашивает разрешение браузера на Web Notification при включении пушей. */
  async function requestPushPermission() {
    if (!("Notification" in window)) {
      showToast("Пуши недоступны", "Этот браузер не поддерживает Web Notification API.");
      return false;
    }
    if (Notification.permission === "granted") {
      return true;
    }
    if (Notification.permission === "denied") {
      showToast(
        "Пуши заблокированы",
        "Разрешите уведомления для этого сайта в настройках браузера."
      );
      return false;
    }
    const result = await Notification.requestPermission();
    return result === "granted";
  }

  /** Обрабатывает данные нового сигнала от /api/signals/latest-id. */
  function handleLatestPayload(payload, prefs) {
    if (!payload || typeof payload.latest_id !== "number") {
      return;
    }

    if (lastSeenId === null) {
      lastSeenId = payload.latest_id;
      return;
    }

    if (payload.latest_id <= lastSeenId) {
      return;
    }

    lastSeenId = payload.latest_id;
    const sig = payload.latest_signal;
    if (!sig) {
      return;
    }

    const title = "BUY ROBOT · " + sig.symbol;
    const summary = formatSignalSummary(sig);
    const href = "/signals/" + sig.id;

    if (prefs.soundEnabled) {
      playChime();
    }
    if (prefs.pushEnabled) {
      showBrowserNotification(title, summary, href);
    }
    if (prefs.soundEnabled || prefs.pushEnabled) {
      showToast(title, summary, href);
    }
  }

  /** Выполняет лёгкий опрос последнего ID сигнала на сервере. */
  async function pollLatestSignal(prefsRef) {
    if (authStopped) {
      return;
    }

    try {
      const response = await window.fetch(API_LATEST_URL, {
        credentials: "same-origin",
        headers: { Accept: "application/json" },
      });

      if (response.status === 401) {
        authStopped = true;
        if (pollTimer) {
          window.clearInterval(pollTimer);
        }
        return;
      }

      if (!response.ok) {
        return;
      }

      const payload = await response.json();
      handleLatestPayload(payload, prefsRef.current);
    } catch (_err) {
      // Временный сетевой сбой — повторим на следующем тике
    }
  }

  /** Инициализирует обработчики шапки и фоновый опрос новых сигналов. */
  function initAlerts() {
    const bellBtn = document.getElementById("alerts-bell-btn");
    if (!bellBtn) {
      return;
    }

    const prefsRef = { current: loadPrefs() };
    const popover = document.getElementById("alerts-popover");
    const quickSoundBtn = document.getElementById("quick-sound-btn");
    const soundToggle = document.getElementById("pref-sound-enabled");
    const pushToggle = document.getElementById("pref-push-enabled");
    const testBtn = document.getElementById("alerts-test-btn");

    const feedContainer = document.getElementById("signals-container");
    if (feedContainer && feedContainer.dataset.latestId) {
      const parsedId = Number.parseInt(feedContainer.dataset.latestId, 10);
      if (!Number.isNaN(parsedId)) {
        lastSeenId = parsedId;
      }
    }

    syncUI(prefsRef.current);

    bellBtn.addEventListener("click", function (event) {
      event.stopPropagation();
      if (!popover) {
        return;
      }
      const nextHidden = !popover.hidden;
      popover.hidden = nextHidden;
      bellBtn.setAttribute("aria-expanded", String(!nextHidden));
      syncUI(prefsRef.current);
    });

    document.addEventListener("click", function (event) {
      if (!popover || popover.hidden) {
        return;
      }
      if (!popover.contains(event.target) && !bellBtn.contains(event.target)) {
        popover.hidden = true;
        bellBtn.setAttribute("aria-expanded", "false");
      }
    });

    document.addEventListener("keydown", function (event) {
      if (event.key === "Escape" && popover && !popover.hidden) {
        popover.hidden = true;
        bellBtn.setAttribute("aria-expanded", "false");
      }
    });

    if (quickSoundBtn) {
      quickSoundBtn.addEventListener("click", function () {
        prefsRef.current.soundEnabled = !prefsRef.current.soundEnabled;
        savePrefs(prefsRef.current);
        syncUI(prefsRef.current);
        if (prefsRef.current.soundEnabled) {
          ensureAudioContext();
        }
      });
    }

    if (soundToggle) {
      soundToggle.addEventListener("change", function () {
        prefsRef.current.soundEnabled = Boolean(soundToggle.checked);
        savePrefs(prefsRef.current);
        syncUI(prefsRef.current);
        if (prefsRef.current.soundEnabled) {
          ensureAudioContext();
        }
      });
    }

    if (pushToggle) {
      pushToggle.addEventListener("change", async function () {
        if (pushToggle.checked) {
          const granted = await requestPushPermission();
          prefsRef.current.pushEnabled = granted;
        } else {
          prefsRef.current.pushEnabled = false;
        }
        savePrefs(prefsRef.current);
        syncUI(prefsRef.current);
      });
    }

    if (testBtn) {
      testBtn.addEventListener("click", function () {
        playChime();
        showToast(
          "Тест уведомлений",
          "Звуковой сигнал Bitget Spot Robot Detector работает корректно."
        );
        if (prefsRef.current.pushEnabled) {
          showBrowserNotification(
            "BUY ROBOT · MTXUSDT (Тест)",
            "Periodic · T ~5.10s · $1,227 · Bitget Spot"
          );
        }
      });
    }

    document.addEventListener(
      "pointerdown",
      function () {
        if (prefsRef.current.soundEnabled) {
          ensureAudioContext();
        }
      },
      { once: true }
    );

    pollLatestSignal(prefsRef);
    pollTimer = window.setInterval(function () {
      pollLatestSignal(prefsRef);
    }, POLL_INTERVAL_MS);
  }

  document.addEventListener("DOMContentLoaded", initAlerts);
})();
