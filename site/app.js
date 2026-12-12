/*
 * SPDX-License-Identifier: Apache-2.0
 * SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project
 *
 * Interactive controller and 60fps native vector walkthrough player for the ForeRSI homepage.
 */

(function () {
  "use strict";

  const COPY = window.FORERSI_SITE_COPY;
  const WALK = window.FORERSI_WALKTHROUGH;
  const SCENARIOS = window.FORERSI_SCENARIOS;

  const INSTALL_MAP = {
    uv: "uv tool install --python 3.13 forersi",
    pip: "pip install forersi",
    src: "uv tool install --python 3.13 -e .",
  };

  let lang = (function () {
    try {
      const saved = localStorage.getItem("forersi_lang");
      if (saved === "en" || saved === "zh") return saved;
    } catch (_) {}
    return (navigator.language || "").toLowerCase().startsWith("zh") ? "zh" : "en";
  })();

  let installKey = "uv";
  let stageMode = "video"; // "video" (native vector live walkthrough) | "interactive"
  let scenarioIdx = 0;
  let upperTab = "dag"; // "dag" | "team"
  let lowerTab = "overview"; // "overview" | "node" | "knowledge" | "cost"
  let selectedNodeId = SCENARIOS[0].defaultNode;
  let quickKey = "cpu";
  let activeTier = "1";
  let userInteracted = false;

  /* Native Vector Live Walkthrough State (28s deterministic loop, 0 bitmap blur) */
  const WT_DURATION = 28.0;
  let wtTime = 0.0;
  let wtPlaying = true;
  let wtLastTs = 0;

  function clamp01(v) {
    return v < 0 ? 0 : (v > 1 ? 1 : v);
  }

  function easeOut(v) {
    const x = clamp01(v);
    return 1 - Math.pow(1 - x, 3);
  }

  function esc(s) {
    return String(s)
      .replace(/&/g, "&amp;")
      .replace(/</g, "&lt;")
      .replace(/>/g, "&gt;")
      .replace(/"/g, "&quot;");
  }

  function copyToClipboard(text, btn) {
    if (!navigator.clipboard) return;
    navigator.clipboard.writeText(text).then(function () {
      btn.textContent = COPY[lang].copied;
      setTimeout(function () {
        btn.textContent = COPY[lang].copy;
      }, 1400);
    });
  }

  function highlightShell(raw) {
    return String(raw)
      .split("\n")
      .map(function (line) {
        if (/^\s*#/.test(line)) {
          return '<span class="sh-com">' + esc(line) + "</span>";
        }
        return esc(line)
          .replace(/^(\s*)(forersi|mkdir|kaggle|unzip)\b/, '$1<span class="sh-cmd">$2</span>')
          .replace(/(\s)(--?[a-zA-Z0-9_-]+)/g, '$1<span class="sh-flg">$2</span>')
          .replace(/(\s)((?:tasks|data)\/[^\s\\]+)/g, '$1<span class="sh-pth">$2</span>');
      })
      .join("\n");
  }

  function setTier(tier) {
    activeTier = String(tier);
    document.querySelectorAll(".arch-tier, .layer-card").forEach(function (el) {
      el.classList.toggle("active", el.getAttribute("data-tier") === activeTier);
    });
  }

  function svgDefs() {
    return (
      "<defs>" +
        '<filter id="cardShadow" x="-6%" y="-6%" width="112%" height="118%">' +
          '<feDropShadow dx="0" dy="2" stdDeviation="2.5" flood-color="#0f172a" flood-opacity="0.05"/>' +
        "</filter>" +
      "</defs>"
    );
  }

  function drawEdge(x1, y1, x2, y2, color, dashed) {
    const mx = Math.round((x1 + x2) / 2);
    let d;
    if (Math.abs(y2 - y1) < 2) {
      d = "M " + x1 + " " + y1 + " L " + (x2 - 6) + " " + y2;
    } else {
      const r = 7;
      const s = y2 > y1 ? 1 : -1;
      d =
        "M " + x1 + " " + y1 +
        " L " + (mx - r) + " " + y1 +
        " Q " + mx + " " + y1 + " " + mx + " " + (y1 + s * r) +
        " L " + mx + " " + (y2 - s * r) +
        " Q " + mx + " " + y2 + " " + (mx + r) + " " + y2 +
        " L " + (x2 - 6) + " " + y2;
    }
    return (
      '<path d="' + d + '" fill="none" stroke="' + color + '" stroke-width="1.6"' +
      (dashed ? ' stroke-dasharray="4 4"' : "") + "/>" +
      '<polygon points="' + x2 + "," + y2 + " " + (x2 - 6.5) + "," + (y2 - 3.5) + " " + (x2 - 6.5) + "," + (y2 + 3.5) + '" fill="' + color + '"/>'
    );
  }

  function drawAnimatedEdge(x1, y1, x2, y2, color, progress, dashed) {
    const p = easeOut(progress);
    if (p <= 0.01) return "";
    const mx = Math.round((x1 + x2) / 2);
    let d;
    if (Math.abs(y2 - y1) < 2) {
      d = "M " + x1 + " " + y1 + " L " + (x2 - 6) + " " + y2;
    } else {
      const r = 7;
      const s = y2 > y1 ? 1 : -1;
      d =
        "M " + x1 + " " + y1 +
        " L " + (mx - r) + " " + y1 +
        " Q " + mx + " " + y1 + " " + mx + " " + (y1 + s * r) +
        " L " + mx + " " + (y2 - s * r) +
        " Q " + mx + " " + y2 + " " + (mx + r) + " " + y2 +
        " L " + (x2 - 6) + " " + y2;
    }
    const dashAttr = dashed
      ? 'stroke-dasharray="4 4" opacity="' + p.toFixed(3) + '"'
      : 'pathLength="100" stroke-dasharray="100" stroke-dashoffset="' + ((1 - p) * 100).toFixed(2) + '"';
    const arrow = p > 0.85
      ? '<polygon points="' + x2 + "," + y2 + " " + (x2 - 6.5) + "," + (y2 - 3.5) + " " + (x2 - 6.5) + "," + (y2 + 3.5) + '" fill="' + color + '" opacity="' + clamp01((p - 0.85) / 0.15).toFixed(3) + '"/>'
      : "";
    return '<path d="' + d + '" fill="none" stroke="' + color + '" stroke-width="1.65" ' + dashAttr + "/>" + arrow;
  }

  /* 100% Vector Native Walkthrough Renderer */
  function renderWalkthroughFrame(t) {
    const W = WALK[lang];
    const L = COPY[lang];

    document.getElementById("wt-lbl-wp").textContent = W.wp;
    document.getElementById("wt-lbl-tm").textContent = W.term;
    document.getElementById("wt-utab-exp").textContent = W.tabExp;
    document.getElementById("wt-utab-team").textContent = W.tabTeam;

    const isTerm = t < 5.7;
    document.getElementById("wt-nav-tm").className = "sb-nav" + (isTerm ? " active" : "");
    document.getElementById("wt-nav-wp").className = "sb-nav" + (!isTerm ? " active" : "");
    document.getElementById("wt-sb-state").textContent = t < 5.7 ? W.run1 : (t < 15.8 ? W.run2 : W.run3);

    const groups = [
      ["global", [["coordinator", true, "gpt-5.4"]]],
      ["explorers", [["explorer-1", true, t < 11.5 ? "#1" : "#4"], ["explorer-2", true, "#3"], ["explorer-3", t < 11.0, "#2"], ["explorer-4", t > 15.2, "#5"]]],
      ["checkers", [["checker-1", true, "review"]]],
      ["experimenters", [["experimenter-1", true, "slot-0"], ["experimenter-2", true, "slot-1"]]],
      ["watchdogs", [["watchdog-1", t > 10.0, t > 15.5 ? "2 rev" : "1 rev"]]],
    ];
    document.getElementById("wt-sb-tree").innerHTML = groups.map(function (g) {
      const rows = g[1].map(function (m) {
        const dot = m[1] ? '<span class="d-on">●</span>' : '<span class="d-off">◌</span>';
        return '<div class="sb-mem"><span>' + dot + esc(m[0]) + '</span><span class="m-tag">' + esc(m[2]) + "</span></div>";
      }).join("");
      return '<div class="sb-grp">▾ ' + esc(g[0]) + "</div>" + rows;
    }).join("");

    const termLayer = document.getElementById("wt-layer-term");
    const wpLayer = document.getElementById("wt-layer-wp");
    const cross = easeOut((t - 5.4) / 0.55);
    termLayer.style.opacity = String(1 - cross);
    termLayer.style.pointerEvents = cross > 0.5 ? "none" : "auto";
    wpLayer.style.opacity = String(cross);
    wpLayer.style.pointerEvents = cross > 0.5 ? "auto" : "none";

    // Act 1: Live terminal typing
    if (cross < 1) {
      const chars = Math.floor(clamp01((t - 0.25) / 2.2) * W.cmd.length);
      document.getElementById("wt-typed-cmd").textContent = W.cmd.slice(0, chars);
      document.getElementById("wt-cursor").style.opacity = Math.floor(t * 2.6) % 2 === 0 ? "1" : "0.18";
      let logsHtml = "";
      [2.65, 3.4, 4.15].forEach(function (ts, idx) {
        const p = easeOut((t - ts) / 0.35);
        if (p > 0.01) {
          const cls = idx === 2 ? "wt-term-log hi" : "wt-term-log";
          logsHtml += '<div class="' + cls + '" style="opacity:' + p.toFixed(3) + ";transform:translateY(" + ((1 - p) * 6).toFixed(1) + 'px)">' + esc(W.logs[idx]) + "</div>";
        }
      });
      document.getElementById("wt-term-logs").innerHTML = logsHtml;
    }

    // Acts 2-4: Live Work Progress Vector View
    if (cross > 0.01) {
      const mh = t < 12.2 ? W.mhA : (t < 16.5 ? W.mhB : W.mhC);
      document.getElementById("wt-mh-l").innerHTML =
        '<span style="color:#15803d">' + esc(mh[0]) + "</span>" +
        '<span style="color:#2563eb">' + esc(mh[1]) + "</span>" +
        '<span style="color:#64748b">' + esc(mh[2]) + "</span>";
      document.getElementById("wt-mh-r").textContent = mh[3];

      const isTeam = t >= 22.8;
      document.getElementById("wt-utab-exp").className = "t-tab" + (!isTeam ? " active" : "");
      document.getElementById("wt-utab-team").className = "t-tab" + (isTeam ? " active" : "");

      const activeLowerIdx = isTeam ? 2 : 0;
      document.getElementById("wt-ltabs").innerHTML = W.dTabs.map(function (lb, idx) {
        return '<span class="t-tab' + (idx === activeLowerIdx ? " active" : "") + '">' + esc(lb) + "</span>";
      }).join("");

      const svg = document.getElementById("wt-svg");
      let out = svgDefs();

      if (!isTeam) {
        const w1p = easeOut((t - 10.0) / 0.45);
        const w2p = easeOut((t - 15.6) / 0.45);
        if (w1p > 0.01) {
          out +=
            '<g opacity="' + w1p.toFixed(3) + '" transform="translate(0,' + ((1 - w1p) * -5).toFixed(1) + ')" filter="url(#cardShadow)">' +
              '<rect x="18" y="8" width="214" height="25" rx="5" fill="#f5f3ff" stroke="#c4b5fd"/>' +
              '<text x="29" y="24.5" font-size="10.8" font-weight="600" fill="#6d28d9">' + esc(W.wd1) + "</text>" +
            "</g>";
        }
        if (w2p > 0.01) {
          out += drawAnimatedEdge(232, 20.5, 272, 20.5, "#8b5cf6", (t - 15.6) / 0.4, true);
          out +=
            '<g opacity="' + w2p.toFixed(3) + '" transform="translate(0,' + ((1 - w2p) * -5).toFixed(1) + ')" filter="url(#cardShadow)">' +
              '<rect x="272" y="8" width="220" height="25" rx="5" fill="#f5f3ff" stroke="#c4b5fd"/>' +
              '<text x="283" y="24.5" font-size="10.8" font-weight="600" fill="#6d28d9">' + esc(W.wd2) + "</text>" +
            "</g>";
        }

        const N = [
          { idx: 0, x: 18,  y: 132, w: 214, h: 76, kind: "mature",  t0: 6.0  },
          { idx: 1, x: 272, y: 44,  w: 226, h: 76, kind: "mature",  t0: 8.2  },
          { idx: 2, x: 272, y: 134, w: 226, h: 76, kind: "retired", t0: 8.8  },
          { idx: 3, x: 272, y: 224, w: 226, h: 76, kind: "active",  t0: 9.4  },
          { idx: 4, x: 536, y: 44,  w: 226, h: 76, kind: "mature",  t0: 12.2 },
          { idx: 5, x: 794, y: 132, w: 210, h: 78, kind: "win",     t0: 16.2 },
        ];

        out += drawAnimatedEdge(232, 170, 272, 82,  "#16a34a", (t - 7.8) / 0.45, false);
        out += drawAnimatedEdge(232, 170, 272, 172, "#94a3b8", (t - 8.4) / 0.45, true);
        out += drawAnimatedEdge(232, 170, 272, 262, "#2563eb", (t - 9.0) / 0.45, false);
        out += drawAnimatedEdge(498, 82,  536, 82,  "#16a34a", (t - 11.8) / 0.45, false);
        out += drawAnimatedEdge(498, 82,  794, 156, "#16a34a", (t - 15.8) / 0.5, false);
        out += drawAnimatedEdge(762, 82,  794, 184, "#16a34a", (t - 15.9) / 0.5, false);

        N.forEach(function (n) {
          const p = easeOut((t - n.t0) / 0.5);
          if (p <= 0.01) return;
          const lines = W.nodes[n.idx];
          const isWin = n.kind === "win";
          const stroke = isWin ? "#16a34a" : (n.kind === "mature" ? "#52b788" : (n.kind === "active" ? "#3b82f6" : "#cbd5e1"));
          const bg = isWin ? "#f0fdf4" : (n.kind === "retired" ? "#f8fafc" : "#ffffff");
          const bBg = (isWin || n.kind === "mature") ? "#ecfdf5" : (n.kind === "active" ? "#eff6ff" : "#f1f5f9");
          const bFg = (isWin || n.kind === "mature") ? "#15803d" : (n.kind === "active" ? "#1d4ed8" : "#64748b");
          const pulse = n.kind === "active" ? (0.45 + 0.5 * Math.sin(t * 5.2)).toFixed(2) : "0";
          const yOff = ((1 - p) * 8).toFixed(1);

          out += '<g opacity="' + p.toFixed(3) + '" transform="translate(' + n.x + "," + (n.y + Number(yOff)) + ')" filter="url(#cardShadow)">';
          if (isWin) {
            out += '<rect x="-3" y="-3" width="' + (n.w + 6) + '" height="' + (n.h + 6) + '" rx="9" fill="none" stroke="#16a34a" stroke-width="1.6" opacity="0.38"/>';
          }
          if (n.kind === "active") {
            out += '<rect x="-2.5" y="-2.5" width="' + (n.w + 5) + '" height="' + (n.h + 5) + '" rx="8.5" fill="none" stroke="#3b82f6" stroke-width="1.4" opacity="' + pulse + '"/>';
          }
          out +=
            '<rect width="' + n.w + '" height="' + n.h + '" rx="6.5" fill="' + bg + '" stroke="' + stroke + '" stroke-width="' + (isWin ? "1.9" : "1.25") + '"/>' +
            '<text x="11" y="21" font-size="12" font-weight="650" fill="#0f172a">' + esc(lines[0]) + "</text>" +
            '<text x="11" y="39" font-family="ui-monospace, SFMono-Regular, Menlo, monospace" font-size="10.6" fill="#64748b">' + esc(lines[1]) + "</text>" +
            '<rect x="7" y="' + (n.h - 24) + '" width="' + (n.w - 14) + '" height="17" rx="4" fill="' + bBg + '"/>' +
            '<text x="12" y="' + (n.h - 12) + '" font-family="ui-monospace, SFMono-Regular, Menlo, monospace" font-size="10.8" font-weight="650" fill="' + bFg + '">' + esc(lines[2]) + "</text>" +
          "</g>";
        });
        svg.innerHTML = out;

        let rowsHtml = "";
        W.rows.forEach(function (r) {
          const rp = easeOut((t - r[6]) / 0.45);
          if (rp <= 0.01) return;
          const isBest = r[0].indexOf("#5") === 0;
          rowsHtml +=
            '<tr class="' + (isBest ? "row-best" : "") + '" style="opacity:' + rp.toFixed(3) + '">' +
              "<td>" + esc(r[0]) + "</td>" +
              '<td class="c-pos">' + esc(r[1]) + "</td>" +
              '<td class="' + (r[2].indexOf("+") !== -1 ? "c-pos" : "") + '">' + esc(r[2]) + "</td>" +
              '<td class="' + (r[3].indexOf("+") !== -1 ? "c-pos" : "") + '">' + esc(r[3]) + "</td>" +
              '<td class="' + (r[4].indexOf("+") !== -1 ? "c-pos" : "") + '">' + esc(r[4]) + "</td>" +
              '<td class="c-pos">' + esc(r[5]) + "</td>" +
            "</tr>";
        });
        const ths = W.cols.map(function (c) { return "<th>" + esc(c) + "</th>"; }).join("");
        document.getElementById("wt-detail-box").innerHTML =
          '<p class="detail-goal">' + esc(W.goal) + "</p>" +
          '<div class="table-wrap"><table class="tui-table"><thead><tr>' + ths + "</tr></thead><tbody>" + rowsHtml + "</tbody></table></div>";
      } else {
        // Act 4: Vector Agent Team + Knowledge Base
        const tp = easeOut((t - 22.8) / 0.5);
        out +=
          '<g opacity="' + tp.toFixed(3) + '">' +
            '<text x="20" y="24" font-size="11.8" font-weight="650" fill="#64748b">' + esc(W.tCols[0]) + "</text>" +
            '<text x="348" y="24" font-size="11.8" font-weight="650" fill="#64748b">' + esc(W.tCols[1]) + "</text>" +
            '<text x="712" y="24" font-size="11.8" font-weight="650" fill="#64748b">' + esc(W.tCols[2]) + "</text>" +
          "</g>";

        const coords = [
          [20, 42, 294], [20, 126, 294], [20, 210, 294],
          [348, 42, 326], [348, 126, 326], [348, 210, 326],
          [712, 62, 286], [712, 162, 286],
        ];
        W.team.forEach(function (item, idx) {
          const cp = easeOut((t - (22.9 + idx * 0.08)) / 0.45);
          if (cp <= 0.01) return;
          const xyw = coords[idx];
          out +=
            '<g opacity="' + cp.toFixed(3) + '" transform="translate(' + xyw[0] + "," + (xyw[1] + (1 - cp) * 7) + ')" filter="url(#cardShadow)">' +
              '<rect width="' + xyw[2] + '" height="66" rx="6.5" fill="#ffffff" stroke="' + item[3] + '" stroke-width="1.3"/>' +
              '<text x="12" y="22" font-family="ui-monospace, SFMono-Regular, Menlo, monospace" font-size="11.8" font-weight="650" fill="#0f172a">' + esc(item[0]) + "</text>" +
              '<text x="' + (xyw[2] - 12) + '" y="22" text-anchor="end" font-family="ui-monospace, SFMono-Regular, Menlo, monospace" font-size="10.4" fill="#2563eb">' + esc(item[1]) + "</text>" +
              '<text x="12" y="45" font-size="11.4" fill="#475569">' + esc(item[2]) + "</text>" +
            "</g>";
        });
        out += drawAnimatedEdge(314, 75, 348, 75, "#94a3b8", (t - 23.2) / 0.4, false);
        out += drawAnimatedEdge(674, 75, 712, 95, "#2563eb", (t - 23.3) / 0.4, false);
        out += drawAnimatedEdge(674, 159, 712, 195, "#16a34a", (t - 23.4) / 0.4, false);
        svg.innerHTML = out;

        let kHtml = '<div class="kb-list">';
        W.kb.forEach(function (entry, idx) {
          const kp = easeOut((t - (23.0 + idx * 0.3)) / 0.45);
          if (kp > 0.01) {
            kHtml +=
              '<div class="kb-card" style="opacity:' + kp.toFixed(3) + ";transform:translateY(" + ((1 - kp) * 6).toFixed(1) + 'px)">' +
                '<div class="kb-path">knowledge_base/' + esc(entry[0]) + "</div>" +
                '<div class="kb-text">' + esc(entry[1]) + "</div>" +
              "</div>";
          }
        });
        kHtml += "</div>";
        document.getElementById("wt-detail-box").innerHTML = kHtml;
      }
    }

    // Update scrub progress bar & active chapter highlight
    const pct = clamp01(t / WT_DURATION) * 100;
    const fillEl = document.getElementById("wt-progress-fill");
    const trackEl = document.getElementById("wt-progress-track");
    if (fillEl) fillEl.style.width = pct.toFixed(2) + "%";
    if (trackEl) trackEl.setAttribute("aria-valuenow", t.toFixed(1));

    const activeChap = t < 5.8 ? 0 : (t < 15.8 ? 1 : (t < 22.7 ? 2 : 3));
    document.querySelectorAll("#video-chapters .v-chap").forEach(function (b, idx) {
      b.classList.toggle("active", idx === activeChap);
    });
    const toggleBtn = document.getElementById("video-toggle");
    if (toggleBtn) toggleBtn.textContent = wtPlaying ? L.vPause : L.vPlay;
  }

  // Expose deterministic seek hook for testing and chapter jumps
  window.setWalkthroughTime = function (sec, pause) {
    wtTime = ((Number(sec) || 0) % WT_DURATION + WT_DURATION) % WT_DURATION;
    if (pause === true) wtPlaying = false;
    else if (pause === false) wtPlaying = true;
    wtLastTs = 0;
    renderWalkthroughFrame(wtTime);
  };

  function tickWalkthrough(ts) {
    if (stageMode === "video" && wtPlaying) {
      if (wtLastTs > 0) {
        const dt = Math.min(0.1, (ts - wtLastTs) / 1000);
        wtTime = (wtTime + dt) % WT_DURATION;
      }
      wtLastTs = ts;
      renderWalkthroughFrame(wtTime);
    } else {
      wtLastTs = 0;
    }
    window.requestAnimationFrame(tickWalkthrough);
  }

  function syncStaticCopy() {
    const L = COPY[lang];
    document.documentElement.lang = lang === "zh" ? "zh-CN" : "en";
    document.getElementById("lang-toggle").textContent = lang === "zh" ? "English" : "简体中文";

    document.querySelectorAll("[data-i18n]").forEach(function (el) {
      const k = el.getAttribute("data-i18n");
      if (L[k] !== undefined) el.textContent = L[k];
    });

    const heroTitleEl = document.getElementById("hero-title");
    if (heroTitleEl && L.heroTitleHtml) {
      heroTitleEl.innerHTML = L.heroTitleHtml;
    }

    const linkPairs = [
      ["hero-pill-link", L.urls.cpuTask],
      ["link-tr-inf", L.urls.infTask],
      ["link-tr-cpu", L.urls.cpuTask],
      ["cta-cpu-link", L.urls.cpuTask],
      ["cta-docs-link", L.urls.docsIndex],
      ["nav-docs", L.urls.docsIndex],
      ["foot-docs", L.urls.docsIndex],
      ["hero-guide-link", L.urls.guide],
      ["link-guide", L.urls.guide],
      ["foot-guide", L.urls.guide],
      ["link-cli", L.urls.cli],
      ["foot-cli", L.urls.cli],
      ["link-wf", L.urls.wf],
      ["foot-wf", L.urls.wf],
      ["link-tasks", L.urls.tasks],
      ["foot-tasks", L.urls.tasks],
      ["foot-contrib", L.urls.contrib],
    ];
    linkPairs.forEach(function (pair) {
      const el = document.getElementById(pair[0]);
      if (el) el.href = pair[1];
    });

    renderScenarioTabs();
    syncStageMode();
    renderWalkthroughFrame(wtTime);
    renderWorkbench();
    renderQuickstart();
  }

  function syncStageMode() {
    const L = COPY[lang];
    const vidStage = document.getElementById("video-stage");
    const tuiStage = document.getElementById("tui-interactive");
    const hintEl = document.getElementById("wb-hint-text");
    const toggleBtn = document.getElementById("video-toggle");

    if (stageMode === "video") {
      vidStage.hidden = false;
      tuiStage.hidden = true;
      hintEl.textContent = L.vidHint;
      if (toggleBtn) toggleBtn.textContent = wtPlaying ? L.vPause : L.vPlay;
    } else {
      vidStage.hidden = true;
      tuiStage.hidden = false;
      hintEl.textContent = L.wbHint;
    }
  }

  function renderScenarioTabs() {
    const L = COPY[lang];
    const wrap = document.getElementById("scenario-tabs");
    const vidBtn =
      '<button type="button" class="sc-tab' + (stageMode === "video" ? " active" : "") + '" data-mode="video">' +
        esc(L.vidTab) +
      "</button>";
    const scBtns = SCENARIOS.map(function (sc, idx) {
      const isAct = stageMode === "interactive" && idx === scenarioIdx;
      return (
        '<button type="button" class="sc-tab' + (isAct ? " active" : "") + '" data-sidx="' + idx + '">' +
          esc(sc.tab[lang]) +
        "</button>"
      );
    }).join("");
    wrap.innerHTML = vidBtn + scBtns;

    wrap.querySelectorAll(".sc-tab").forEach(function (btn) {
      btn.addEventListener("click", function () {
        userInteracted = true;
        if (btn.getAttribute("data-mode") === "video") {
          stageMode = "video";
          wtPlaying = true;
          renderScenarioTabs();
          syncStageMode();
          renderWalkthroughFrame(wtTime);
          return;
        }
        stageMode = "interactive";
        scenarioIdx = Number(btn.getAttribute("data-sidx"));
        selectedNodeId = SCENARIOS[scenarioIdx].defaultNode;
        upperTab = "dag";
        lowerTab = "overview";
        renderScenarioTabs();
        syncStageMode();
        renderWorkbench();
      });
    });
  }

  function renderDag(sc) {
    const L = COPY[lang];
    const yShift = sc.id !== "rsi" ? 18 : 0;
    const map = {};
    sc.nodes.forEach(function (n) { map[n.id] = n; });

    let topWatchdogs = "";
    if (sc.id !== "rsi") {
      topWatchdogs =
        '<g filter="url(#cardShadow)">' +
          '<rect x="18" y="8" width="210" height="25" rx="5" fill="#f5f3ff" stroke="#c4b5fd"/>' +
          '<text x="29" y="24.5" font-size="10.8" font-weight="600" fill="#6d28d9">' + esc(L.wd1) + "</text>" +
        "</g>" +
        drawEdge(228, 20.5, 266, 20.5, "#8b5cf6", true) +
        '<g filter="url(#cardShadow)">' +
          '<rect x="266" y="8" width="212" height="25" rx="5" fill="#f5f3ff" stroke="#c4b5fd"/>' +
          '<text x="277" y="24.5" font-size="10.8" font-weight="600" fill="#6d28d9">' + esc(L.wd2) + "</text>" +
        "</g>";
    }

    let edges = "";
    sc.nodes.forEach(function (n) {
      (n.parents || []).forEach(function (pid, idx) {
        const p = map[pid];
        if (!p) return;
        const x1 = p.x + p.w;
        const y1 = p.y + yShift + Math.round(p.h / 2);
        const x2 = n.x;
        const y2 = n.parents.length > 1
          ? n.y + yShift + Math.round(n.h * (idx === 0 ? 0.36 : 0.68))
          : n.y + yShift + Math.round(n.h / 2);
        const color =
          n.kind === "mature" ? "#16a34a" :
          n.kind === "active" ? "#2563eb" :
          n.kind === "rejected" ? "#dc2626" : "#94a3b8";
        edges += drawEdge(x1, y1, x2, y2, color, n.kind === "retired" || n.kind === "rejected");
      });
    });

    let nodes = "";
    sc.nodes.forEach(function (n) {
      const sel = n.id === selectedNodeId;
      const ny = n.y + yShift;
      const stroke =
        n.kind === "mature" ? "#52b788" :
        n.kind === "active" ? "#3b82f6" :
        n.kind === "rejected" ? "#f87171" : "#cbd5e1";
      const bg =
        sel ? "#f0f7ff" :
        n.kind === "retired" ? "#f8fafc" :
        n.kind === "rejected" ? "#fffafa" : "#ffffff";
      const badgeBg =
        n.kind === "mature" ? "#ecfdf5" :
        n.kind === "active" ? "#eff6ff" :
        n.kind === "rejected" ? "#fef2f2" : "#f1f5f9";
      const metricFg =
        n.kind === "mature" ? "#15803d" :
        n.kind === "active" ? "#1d4ed8" :
        n.kind === "rejected" ? "#dc2626" : "#64748b";
      const lines = n.card[lang];

      nodes +=
        '<g class="g-node" data-nid="' + esc(n.id) + '" transform="translate(' + n.x + "," + ny + ')" filter="url(#cardShadow)">' +
          (sel ? '<rect x="-2.5" y="-2.5" width="' + (n.w + 5) + '" height="' + (n.h + 5) + '" rx="8" fill="none" stroke="#2563eb" stroke-width="1.5" stroke-opacity="0.4"/>' : "") +
          '<rect class="n-box" width="' + n.w + '" height="' + n.h + '" rx="6" fill="' + bg + '" stroke="' + stroke + '" stroke-width="' + (sel ? "1.8" : "1.25") + '"/>' +
          '<text x="11" y="20" font-size="12" font-weight="650" fill="#0f172a">' + esc(lines[0]) + "</text>" +
          '<text x="11" y="38" font-family="ui-monospace, SFMono-Regular, Menlo, monospace" font-size="10.6" fill="#64748b">' + esc(lines[1]) + "</text>" +
          '<rect x="7" y="' + (n.h - 24) + '" width="' + (n.w - 14) + '" height="17" rx="4" fill="' + badgeBg + '"/>' +
          '<text x="12" y="' + (n.h - 12) + '" font-family="ui-monospace, SFMono-Regular, Menlo, monospace" font-size="10.8" font-weight="650" fill="' + metricFg + '">' + esc(lines[2]) + "</text>" +
        "</g>";
    });

    return svgDefs() + topWatchdogs + edges + nodes;
  }

  function mapLightTeamStroke(hex) {
    if (hex === "#1f6f43") return "#52b788";
    if (hex === "#1d5fa3") return "#60a5fa";
    if (hex === "#5b4699") return "#a78bfa";
    return "#cbd5e1";
  }

  function renderTeam(sc) {
    const T = sc.team;
    const cols = T.cols[lang];
    let svg =
      svgDefs() +
      '<text x="20" y="24" font-size="11.8" font-weight="650" fill="#64748b">' + esc(cols[0]) + "</text>" +
      '<text x="348" y="24" font-size="11.8" font-weight="650" fill="#64748b">' + esc(cols[1]) + "</text>" +
      '<text x="706" y="24" font-size="11.8" font-weight="650" fill="#64748b">' + esc(cols[2]) + "</text>";

    function colCards(list, x, w, y0, step) {
      list.forEach(function (item, idx) {
        const y = y0 + idx * step;
        const border = mapLightTeamStroke(item[3]);
        svg +=
          '<g transform="translate(' + x + "," + y + ')" filter="url(#cardShadow)">' +
            '<rect width="' + w + '" height="64" rx="6" fill="#ffffff" stroke="' + border + '" stroke-width="1.25"/>' +
            '<text x="12" y="21" font-family="ui-monospace, SFMono-Regular, Menlo, monospace" font-size="11.8" font-weight="650" fill="#0f172a">' + esc(item[0]) + "</text>" +
            '<text x="' + (w - 12) + '" y="21" text-anchor="end" font-family="ui-monospace, SFMono-Regular, Menlo, monospace" font-size="10.4" fill="#2563eb">' + esc(item[1]) + "</text>" +
            '<text x="12" y="43" font-size="11.4" fill="#475569">' + esc(item[2][lang]) + "</text>" +
          "</g>";
      });
    }

    colCards(T.c0, 20, 290, 42, 82);
    colCards(T.c1, 348, 316, 42, 82);
    colCards(T.c2, 706, 274, 58, 94);

    svg += drawEdge(310, 74, 348, 74, "#94a3b8", false);
    svg += drawEdge(664, 74, 706, 90, "#2563eb", false);
    if (T.c1.length > 1 && T.c2.length > 1) {
      svg += drawEdge(664, 156, 706, 184, "#16a34a", false);
    }
    return svg;
  }

  function renderDetailPane(sc) {
    const detail = document.getElementById("tui-detail");
    const nodeObj = sc.nodes.find(function (n) { return n.id === selectedNodeId; }) || sc.nodes[0];

    document.getElementById("tab-node-label").textContent =
      lang === "zh" ? "节点 #" + nodeObj.id + " 详情" : "Node #" + nodeObj.id + " details";

    document.querySelectorAll("#lower-tabbar .t-tab").forEach(function (b) {
      b.classList.toggle("active", b.getAttribute("data-lower") === lowerTab);
    });

    if (lowerTab === "overview") {
      const ths = sc.overviewCols[lang].map(function (c) { return "<th>" + esc(c) + "</th>"; }).join("");
      const trs = sc.overviewRows[lang].map(function (r) {
        const best = r[r.length - 1] === true;
        const cells = r.slice(0, -1).map(function (v) {
          const s = String(v);
          let cls = "";
          if (s.indexOf("+") !== -1 || s === "PASS" || s === "通过" || s === "VALID" || s === "有效" || (s.indexOf("(-") !== -1 && sc.id === "kaggle")) cls = "c-pos";
          else if (s.indexOf("Reject") !== -1 || s.indexOf("驳回") !== -1 || s.indexOf("leak") !== -1 || s.indexOf("泄漏") !== -1 || s === "Blocked" || s === "已拦截") cls = "c-rej";
          else if (s.indexOf("Not adopted") !== -1 || s.indexOf("未采纳") !== -1 || s.indexOf("Skip") !== -1 || s.indexOf("未跑") !== -1) cls = "c-muted";
          return '<td class="' + cls + '">' + esc(s) + "</td>";
        }).join("");
        return '<tr class="' + (best ? "row-best" : "") + '">' + cells + "</tr>";
      }).join("");
      detail.innerHTML =
        '<p class="detail-goal">' + esc(sc.goal[lang]) + "</p>" +
        '<div class="table-wrap"><table class="tui-table"><thead><tr>' + ths + "</tr></thead><tbody>" + trs + "</tbody></table></div>";
      return;
    }

    if (lowerTab === "node") {
      const lis = nodeObj.notes[lang].map(function (x) { return "<li>" + esc(x) + "</li>"; }).join("");
      const diffLines = nodeObj.diff.map(function (d) {
        const cls = d[0] === "a" ? "df-a" : (d[0] === "d" ? "df-d" : "df-h");
        return '<span class="' + cls + '">' + esc(d[1]) + "</span>";
      }).join("");
      detail.innerHTML =
        '<div class="node-split">' +
          '<div class="node-notes">' +
            "<h4>" + esc(nodeObj.title[lang]) + "</h4>" +
            "<ul>" + lis + "</ul>" +
          "</div>" +
          '<div class="node-diff">' +
            '<div class="node-diff-head"><span>' + esc(nodeObj.file) + "</span><span>diff / record</span></div>" +
            "<pre><code>" + diffLines + "</code></pre>" +
          "</div>" +
        "</div>";
      return;
    }

    if (lowerTab === "knowledge") {
      detail.innerHTML =
        '<div class="kb-list">' +
          sc.knowledge[lang].map(function (k) {
            return (
              '<div class="kb-card">' +
                '<div class="kb-path">knowledge_base/' + esc(k[0]) + "</div>" +
                '<div class="kb-text">' + esc(k[1]) + "</div>" +
              "</div>"
            );
          }).join("") +
        "</div>";
      return;
    }

    const kpiHtml = sc.cost.kpis[lang].map(function (kv) {
      return "<div><span>" + esc(kv[0]) + "</span><strong>" + esc(kv[1]) + "</strong></div>";
    }).join("");
    const cols = lang === "zh"
      ? ["角色", "调用次数", "总 Token", "估算成本"]
      : ["Role", "Calls", "Total tokens", "Estimated cost"];
    const ths = cols.map(function (c) { return "<th>" + esc(c) + "</th>"; }).join("");
    const trs = sc.cost.rows.map(function (r) {
      return "<tr>" + r.map(function (v) { return "<td>" + esc(v) + "</td>"; }).join("") + "</tr>";
    }).join("");
    detail.innerHTML =
      '<div class="cost-kpis">' + kpiHtml + "</div>" +
      '<div class="table-wrap"><table class="tui-table"><thead><tr>' + ths + "</tr></thead><tbody>" + trs + "</tbody></table></div>";
  }

  function renderWorkbench() {
    const sc = SCENARIOS[scenarioIdx];
    document.getElementById("sb-session").textContent = sc.session;
    document.getElementById("sb-state").textContent = sc.state[lang];

    document.getElementById("sb-tree").innerHTML = sc.sidebar.map(function (g) {
      const rows = g[1].map(function (m) {
        const dot = m[1] ? '<span class="d-on">●</span>' : '<span class="d-off">◌</span>';
        return '<div class="sb-mem"><span>' + dot + esc(m[0]) + '</span><span class="m-tag">' + esc(m[2]) + "</span></div>";
      }).join("");
      return '<div class="sb-grp">▾ ' + esc(g[0]) + "</div>" + rows;
    }).join("");

    const cColors = ["#15803d", "#1d4ed8", "#64748b"];
    document.getElementById("mh-counts").innerHTML = sc.counts[lang].map(function (c, i) {
      return '<span style="color:' + cColors[i % cColors.length] + '">' + esc(c) + "</span>";
    }).join("");
    document.getElementById("mh-summary").textContent = sc.summary;

    document.querySelectorAll("#upper-tabbar .t-tab").forEach(function (b) {
      b.classList.toggle("active", b.getAttribute("data-upper") === upperTab);
    });

    const svg = document.getElementById("tui-svg");
    svg.innerHTML = upperTab === "dag" ? renderDag(sc) : renderTeam(sc);
    svg.querySelectorAll(".g-node").forEach(function (el) {
      el.addEventListener("click", function () {
        userInteracted = true;
        selectedNodeId = el.getAttribute("data-nid");
        lowerTab = "node";
        renderWorkbench();
      });
    });

    renderDetailPane(sc);
  }

  function renderQuickstart() {
    const snip = COPY[lang].snippets[quickKey];
    document.querySelectorAll("#qs-tabs .q-tab").forEach(function (b) {
      b.classList.toggle("active", b.getAttribute("data-q") === quickKey);
    });
    document.getElementById("qs-summary").textContent = snip.summary;
    document.getElementById("qs-code").innerHTML = highlightShell(snip.code);
  }

  /* Event Bindings */
  document.getElementById("lang-toggle").addEventListener("click", function () {
    lang = lang === "zh" ? "en" : "zh";
    try { localStorage.setItem("forersi_lang", lang); } catch (_) {}
    syncStaticCopy();
  });

  document.querySelectorAll(".im-btn").forEach(function (btn) {
    btn.addEventListener("click", function () {
      installKey = btn.getAttribute("data-im");
      document.querySelectorAll(".im-btn").forEach(function (b) {
        b.classList.toggle("active", b === btn);
      });
      document.getElementById("hero-cmd").textContent = INSTALL_MAP[installKey];
    });
  });

  document.getElementById("hero-copy").addEventListener("click", function (e) {
    copyToClipboard(INSTALL_MAP[installKey], e.currentTarget);
  });

  document.querySelectorAll("#upper-tabbar .t-tab").forEach(function (btn) {
    btn.addEventListener("click", function () {
      userInteracted = true;
      upperTab = btn.getAttribute("data-upper");
      renderWorkbench();
    });
  });

  document.querySelectorAll("#lower-tabbar .t-tab").forEach(function (btn) {
    btn.addEventListener("click", function () {
      userInteracted = true;
      lowerTab = btn.getAttribute("data-lower");
      renderDetailPane(SCENARIOS[scenarioIdx]);
    });
  });

  document.querySelectorAll(".arch-tier, .layer-card").forEach(function (el) {
    el.addEventListener("mouseenter", function () {
      setTier(el.getAttribute("data-tier"));
    });
    el.addEventListener("click", function () {
      setTier(el.getAttribute("data-tier"));
    });
  });

  document.querySelectorAll("#qs-tabs .q-tab").forEach(function (btn) {
    btn.addEventListener("click", function () {
      quickKey = btn.getAttribute("data-q");
      renderQuickstart();
    });
  });

  document.getElementById("qs-copy").addEventListener("click", function (e) {
    copyToClipboard(COPY[lang].snippets[quickKey].code, e.currentTarget);
  });

  document.getElementById("workbench").addEventListener("pointerdown", function () {
    userInteracted = true;
  });

  // Native Vector Walkthrough Chapter & Scrub Controls
  (function () {
    const toggleBtn = document.getElementById("video-toggle");
    const trackEl = document.getElementById("wt-progress-track");
    const chaps = Array.prototype.slice.call(document.querySelectorAll("#video-chapters .v-chap"));

    chaps.forEach(function (btn) {
      btn.addEventListener("click", function () {
        wtTime = Number(btn.getAttribute("data-vtime")) || 0;
        wtPlaying = true;
        wtLastTs = 0;
        renderWalkthroughFrame(wtTime);
      });
    });

    if (toggleBtn) {
      toggleBtn.addEventListener("click", function () {
        wtPlaying = !wtPlaying;
        wtLastTs = 0;
        renderWalkthroughFrame(wtTime);
      });
    }

    if (trackEl) {
      trackEl.addEventListener("click", function (ev) {
        const rect = trackEl.getBoundingClientRect();
        if (rect.width > 0) {
          wtTime = clamp01((ev.clientX - rect.left) / rect.width) * WT_DURATION;
          wtLastTs = 0;
          renderWalkthroughFrame(wtTime);
        }
      });
    }
  })();

  const AUTO_STATES = [
    { upper: "dag", lower: "overview" },
    { upper: "dag", lower: "node" },
    { upper: "team", lower: "knowledge" },
  ];
  let autoStep = 0;
  setInterval(function () {
    if (userInteracted || stageMode !== "interactive") return;
    autoStep = (autoStep + 1) % AUTO_STATES.length;
    upperTab = AUTO_STATES[autoStep].upper;
    lowerTab = AUTO_STATES[autoStep].lower;
    renderWorkbench();
  }, 6500);

  syncStaticCopy();
  window.requestAnimationFrame(tickWalkthrough);
})();
