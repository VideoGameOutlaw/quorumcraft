/* Quorumcraft visual debugger: a self-contained space-time diagram for Raft
   traces. No dependencies, no network access. */
(function () {
  'use strict';

  var TRACES = window.__QUORUM_TRACES__ || [];
  var TERM_COLORS = [
    '#d9c6a5', '#b9c6b2', '#c3c9d6', '#d6bfc0', '#c9c3a8',
    '#b9c8c9', '#d3c1d3', '#c9cfba', '#d8c9b4', '#bcc4ad'
  ];
  var MSG_COLORS = {
    App: '#2f5d73',
    AppResp: '#4f7b8a',
    Vote: '#7a6a45',
    VoteResp: '#9a8a60',
    PreVote: '#6b7a52',
    PreVoteResp: '#8b9870',
    Heartbeat: '#b3a68a',
    HeartbeatResp: '#c4b79b',
    Snap: '#4f7a5a',
    SnapAck: '#6f9678',
    TimeoutNow: '#a0503f',
    ReadIndex: '#596a8a',
    ReadIndexResp: '#7a89a5'
  };
  var ALL_KINDS = ['App', 'AppResp', 'Vote', 'VoteResp', 'PreVote', 'PreVoteResp',
    'Heartbeat', 'HeartbeatResp', 'Snap', 'SnapAck', 'TimeoutNow', 'ReadIndex', 'ReadIndexResp'];

  var $ = function (id) { return document.getElementById(id); };
  var canvas = $('diagram');
  var ctx = canvas ? canvas.getContext('2d') : null;
  var stage = $('stage');
  var details = $('details');
  var detailsBody = $('details-body');
  var detailsClose = $('details-close');
  var logRows = $('log-rows');
  var logNote = $('log-note');
  var tickLabel = $('tick-label');
  var scrub = $('scrub');
  var playBtn = $('play');
  var filterSel = $('filter');
  var scenarioSel = $('scenario');
  var subtitle = $('subtitle');
  var title = $('scenario-title');
  var violationBox = $('violation');

  var state = {
    idx: 0,
    tick: 0,
    playing: false,
    filter: 'key',
    selected: null,
    raf: 0,
    lastFrame: 0,
    layout: null,
    hit: [],
    lastW: -1,
    lastListKey: '',
    zoom: 2,
    viewStart: 0,
    hashHasView: false
  };
  var reduced = window.matchMedia && window.matchMedia('(prefers-reduced-motion: reduce)').matches;

  function trace() { return TRACES[state.idx] || null; }

  function maxTick(t) {
    var m = 0;
    if (!t) return 0;
    if (t.frames && t.frames.length) m = t.frames[t.frames.length - 1].t;
    for (var i = 0; i < (t.messages || []).length; i++) {
      var e = t.messages[i];
      if (e.deliver > m) m = e.deliver;
      if (e.t > m) m = e.t;
    }
    return m;
  }

  function frameAt(t, tick) {
    if (!t || !t.frames.length) return null;
    var lo = 0, hi = t.frames.length - 1, best = t.frames[0];
    while (lo <= hi) {
      var mid = (lo + hi) >> 1;
      if (t.frames[mid].t <= tick) { best = t.frames[mid]; lo = mid + 1; }
      else { hi = mid - 1; }
    }
    return best;
  }

  function termColor(term) {
    if (!term) return '#cfc5b0';
    return TERM_COLORS[(Number(term) - 1) % TERM_COLORS.length];
  }

  function nodeMap(t) {
    var map = {};
    (t.nodes || []).forEach(function (n, i) { map[n.id] = { info: n, index: i }; });
    return map;
  }

  function clamp(v, lo, hi) { return Math.max(lo, Math.min(hi, v)); }

  function setTick(v, fromUser) {
    var t = trace();
    var m = maxTick(t);
    state.tick = clamp(Math.round(v), 0, m);
    if (t && t.defaultTick && fromUser !== true) { /* defaults only on load */ }
    if (state.zoom > 1) centerView();
    syncURL();
    updateTickUI();
    render();
  }

  function updateTickUI() {
    var t = trace();
    var m = maxTick(t);
    if (scrub) { scrub.max = String(m); scrub.value = String(state.tick); }
    if (tickLabel) tickLabel.textContent = state.tick + ' / ' + m;
    if (playBtn) {
      playBtn.setAttribute('aria-pressed', state.playing ? 'true' : 'false');
      playBtn.textContent = state.playing ? 'Pause' : 'Play';
    }
    if (logNote && t) {
      var f = frameAt(t, state.tick);
      logNote.textContent = f ? ('tick ' + f.t + ' · seed ' + t.seed) : '';
    }
  }

  function windowOf(t) {
    var m = maxTick(t) || 1;
    var z = clamp(Number(state.zoom) || 1, 1, 8);
    if (z === 1) return { start: 0, end: m, len: m, zoom: z };
    var len = Math.max(8, m / z);
    var start = clamp(state.viewStart, 0, Math.max(0, m - len));
    return { start: start, end: start + len, len: len, zoom: z };
  }

  function centerView() {
    var t = trace();
    if (!t) return;
    var m = maxTick(t) || 1;
    var z = clamp(Number(state.zoom) || 1, 1, 8);
    if (z === 1) { state.viewStart = 0; return; }
    var len = Math.max(8, m / z);
    state.viewStart = clamp(state.tick - len / 2, 0, Math.max(0, m - len));
  }

  function render() {
    if (!ctx) return;
    var t = trace();
    if (!t) return;
    var dpr = Math.min(window.devicePixelRatio || 1, 2);
    var cssW = Math.max(280, stage ? stage.clientWidth : canvas.clientWidth || 800);
    state.lastW = cssW;
    var nodes = t.nodes || [];
    var top = 48, bottom = 24, left = cssW >= 700 ? 120 : 92, right = 26;
    var minH = cssW >= 700 ? 500 : 330;
    var laneH = clamp(Math.round(cssW / Math.max(5, nodes.length * 2.4)), 82, 138);
    var cssH = top + bottom + nodes.length * laneH;
    if (cssH < minH && nodes.length > 0) {
      laneH = Math.max(72, Math.floor((minH - top - bottom) / nodes.length));
      cssH = top + bottom + nodes.length * laneH;
    }
    canvas.style.height = cssH + 'px';
    canvas.width = Math.round(cssW * dpr);
    canvas.height = Math.round(cssH * dpr);
    ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
    ctx.clearRect(0, 0, cssW, cssH);
    ctx.fillStyle = '#f6f1e6';
    ctx.fillRect(0, 0, cssW, cssH);

    var m = maxTick(t) || 1;
    var win = windowOf(t);
    state.viewStart = win.start;
    var plotW = cssW - left - right;
    function X(tick) { return left + ((tick - win.start) / win.len) * plotW; }
    var nmap = nodeMap(t);
    function Y(id) {
      var n = nmap[id];
      if (!n) return top;
      return top + (n.index + 0.5) * laneH;
    }
    state.layout = {
      cssW: cssW, cssH: cssH, left: left, right: right, top: top, laneH: laneH,
      maxTick: m, viewStart: win.start, viewEnd: win.end, viewLen: win.len,
      zoom: win.zoom, X: X, Y: Y, nmap: nmap
    };

    drawGrid(ctx, t, state.layout, plotW);
    drawPartitions(ctx, t, state.layout);
    drawCrashes(ctx, t, state.layout, nodes);
    drawTermRibbons(ctx, t, state.layout, nodes);
    drawLeaderPeriods(ctx, t, state.layout, nodes);
    drawCommitMarkers(ctx, t, state.layout, nodes);

    var f = frameAt(t, state.tick);
    var frameById = {};
    if (f) f.nodes.forEach(function (nv) { frameById[nv.id] = nv; });

    // Lanes and labels.
    nodes.forEach(function (info) {
      var y = Y(info.id);
      var nv = frameById[info.id];
      ctx.strokeStyle = 'rgba(35,33,28,0.28)';
      ctx.lineWidth = 1;
      ctx.beginPath();
      ctx.moveTo(left - 6, y);
      ctx.lineTo(cssW - right + 6, y);
      ctx.stroke();

      ctx.fillStyle = '#23211c';
      ctx.font = '600 13px "SF Mono", Menlo, monospace';
      ctx.textBaseline = 'middle';
      ctx.textAlign = 'left';
      ctx.fillText('n' + info.id, 12, y - 7);
      ctx.font = '10px "SF Mono", Menlo, monospace';
      ctx.fillStyle = '#7b7364';
      if (info.learner) {
        ctx.fillText('learner', 12, y + 9);
      } else if (nv) {
        var role = nv.role === 'leader' ? 'leader' : (nv.role === 'candidate' ? 'candidate' : (nv.role === 'pre-candidate' ? 'pre-cand' : 'follower'));
        if (cssW < 700) role = { leader: 'leader', candidate: 'cand', 'pre-cand': 'pre', follower: 'follow' }[role];
        ctx.fillText(role + ' · t' + nv.term, 12, y + 9);
      }
      if (nv && nv.role === 'leader') {
        // A small ink diamond beside the role label marks the leader.
        ctx.fillStyle = '#23211c';
        ctx.beginPath();
        ctx.moveTo(80, y - 10);
        ctx.lineTo(84, y - 6);
        ctx.lineTo(80, y - 2);
        ctx.lineTo(76, y - 6);
        ctx.closePath();
        ctx.fill();
      }
    });

    drawMessages(ctx, t, state.layout);

    // Current time cursor.
    if (state.tick >= win.start && state.tick <= win.end) {
      var cx = X(state.tick);
      ctx.strokeStyle = '#2f5d73';
      ctx.lineWidth = 1;
      ctx.setLineDash([2, 3]);
      ctx.beginPath();
      ctx.moveTo(cx, top - 10);
      ctx.lineTo(cx, cssH - bottom + 4);
      ctx.stroke();
      ctx.setLineDash([]);
      ctx.fillStyle = '#2f5d73';
      ctx.beginPath();
      ctx.moveTo(cx - 4, top - 13);
      ctx.lineTo(cx + 4, top - 13);
      ctx.lineTo(cx, top - 6);
      ctx.closePath();
      ctx.fill();
    }

    // Axis caption.
    ctx.fillStyle = '#7b7364';
    ctx.font = '10px "SF Mono", Menlo, monospace';
    ctx.textAlign = 'left';
    ctx.textBaseline = 'alphabetic';
    ctx.fillText('t=' + Math.round(win.start), left, cssH - 6);
    ctx.textAlign = 'right';
    ctx.fillText('t=' + Math.round(win.end), cssW - right, cssH - 6);
    if (f) {
      ctx.textAlign = 'left';
      ctx.fillStyle = '#4c483e';
      ctx.fillText('time →', left, 18);
    }

    updateViewUI();
    updateLogs(t, f);
    updateDetails();
    updateEventList(t);
  }

  function updateViewUI() {
    var zsel = $('zoom');
    var pan = $('pan');
    var range = $('view-range');
    var L = state.layout;
    if (zsel) zsel.value = String(state.zoom);
    if (!L) return;
    if (pan) {
      var maxStart = Math.max(0, L.maxTick - L.viewLen);
      pan.max = String(Math.round(maxStart));
      pan.value = String(Math.round(L.viewStart));
      pan.disabled = maxStart <= 0;
    }
    if (range) range.textContent = Math.round(L.viewStart) + '–' + Math.round(L.viewEnd);
  }

  function drawTermRibbons(c, t, L, nodes) {
    var startFrame = frameAt(t, L.viewStart);
    nodes.forEach(function (info) {
      var y = L.Y(info.id) + L.laneH * 0.30;
      var prev = null;
      if (startFrame) {
        var snv = startFrame.nodes.filter(function (x) { return x.id === info.id; })[0];
        if (snv) prev = { t: Math.max(L.viewStart, startFrame.t), term: snv.term };
      }
      for (var i = 0; i < t.frames.length; i++) {
        var fr = t.frames[i];
        if (fr.t <= L.viewStart) continue;
        if (fr.t > L.viewEnd) break;
        var nv = fr.nodes.filter(function (x) { return x.id === info.id; })[0];
        if (!nv) continue;
        if (prev) {
          c.strokeStyle = termColor(prev.term);
          c.lineWidth = 4;
          c.lineCap = 'butt';
          c.beginPath();
          c.moveTo(L.X(prev.t), y);
          c.lineTo(L.X(fr.t), y);
          c.stroke();
        }
        prev = { t: fr.t, term: nv.term };
      }
      if (prev && prev.t < L.viewEnd) {
        c.strokeStyle = termColor(prev.term);
        c.lineWidth = 4;
        c.beginPath();
        c.moveTo(L.X(prev.t), y);
        c.lineTo(L.X(L.viewEnd), y);
        c.stroke();
      }
    });
  }

  function drawLeaderPeriods(c, t, L, nodes) {
    nodes.forEach(function (info) {
      var y = L.Y(info.id);
      var spans = [];
      var cur = null;
      for (var i = 0; i < t.frames.length; i++) {
        var fr = t.frames[i];
        if (fr.t < L.viewStart) continue;
        if (fr.t > L.viewEnd) break;
        var nv = fr.nodes.filter(function (x) { return x.id === info.id; })[0];
        if (!nv) continue;
        if (nv.role === 'leader') {
          if (!cur) cur = { start: fr.t, end: fr.t, term: nv.term };
          else { cur.end = fr.t; cur.term = nv.term; }
        } else if (cur) {
          cur.end = fr.t;
          spans.push(cur);
          cur = null;
        }
      }
      if (cur) { cur.end = L.viewEnd; spans.push(cur); }
      spans.forEach(function (sp) {
        var x1 = L.X(Math.max(sp.start, L.viewStart));
        var x2 = L.X(Math.min(sp.end, L.viewEnd));
        if (x2 - x1 < 1) return;
        var yy = y - L.laneH * 0.20;
        c.strokeStyle = termColor(sp.term);
        c.globalAlpha = 0.92;
        c.lineWidth = Math.max(8, L.laneH * 0.09);
        c.lineCap = 'round';
        c.beginPath();
        c.moveTo(x1, yy);
        c.lineTo(x2, yy);
        c.stroke();
        c.globalAlpha = 1;
        if (x2 - x1 > 54) {
          c.fillStyle = '#4c483e';
          c.font = '9px "SF Mono", Menlo, monospace';
          c.textAlign = 'left';
          c.textBaseline = 'alphabetic';
          c.fillText('term ' + sp.term, x1 + 3, yy - 7);
        }
      });
    });
  }

  function drawCommitMarkers(c, t, L, nodes) {
    nodes.forEach(function (info) {
      var y = L.Y(info.id) + L.laneH * 0.30;
      var prev = null;
      for (var i = 0; i < t.frames.length; i++) {
        var fr = t.frames[i];
        if (fr.t < L.viewStart - 1) {
          var pv = fr.nodes.filter(function (x) { return x.id === info.id; })[0];
          if (pv) prev = pv.commit;
          continue;
        }
        if (fr.t > L.viewEnd) break;
        var nv = fr.nodes.filter(function (x) { return x.id === info.id; })[0];
        if (!nv) continue;
        if (prev !== null && nv.commit > prev && nv.alive) {
          var x = L.X(fr.t);
          c.fillStyle = '#2f5d73';
          c.globalAlpha = 0.7;
          c.fillRect(x - 1, y + 3, 2, Math.max(4, L.laneH * 0.05));
          c.globalAlpha = 1;
          if (L.zoom >= 4) {
            c.fillStyle = '#7b7364';
            c.font = '8px "SF Mono", Menlo, monospace';
            c.textAlign = 'left';
            c.fillText(String(nv.commit), x + 3, y + 8);
          }
        }
        prev = nv.commit;
      }
    });
  }

  // The message filter, shared by the diagram and the event list.
  function shown(kind) {
    if (state.filter === 'key') return kind !== 'Heartbeat' && kind !== 'HeartbeatResp';
    return state.filter === 'all' || kind === state.filter;
  }

  function updateEventList(t) {
    var box = $('event-list');
    if (!box) return;
    var key = state.idx + '|' + state.tick + '|' + state.filter;
    if (state.lastListKey === key && box.childElementCount) {
      syncEventSelection();
      return;
    }
    state.lastListKey = key;
    var evs = [];
    (t.messages || []).forEach(function (m) { if (m.t <= state.tick && shown(m.kind)) evs.push({ t: m.t, type: 'msg', event: m }); });
    (t.faults || []).forEach(function (f) {
      if (f.t <= state.tick && ['partition', 'heal', 'crash', 'restart', 'disk_stall', 'disk_heal', 'skew'].indexOf(f.kind) >= 0) {
        evs.push({ t: f.t, type: 'fault', event: f });
      }
    });
    evs.sort(function (a, b) { return b.t - a.t; });
    evs = evs.slice(0, 8);
    box.innerHTML = '';
    evs.forEach(function (item) {
      var btn = document.createElement('button');
      btn.type = 'button';
      btn.className = 'event-btn';
      var label;
      if (item.type === 'msg') {
        label = 't' + item.event.t + ' · ' + item.event.kind + ' · n' + item.event.from + '→n' + item.event.to + (item.event.dropped ? ' (dropped)' : '');
      } else {
        label = 't' + item.event.t + ' · ' + item.event.kind + (item.event.node ? ' · n' + item.event.node : '');
      }
      btn.textContent = label;
      var sel = state.selected && state.selected.type === item.type && state.selected.event === item.event;
      btn.setAttribute('aria-pressed', sel ? 'true' : 'false');
      btn.addEventListener('click', function () {
        state.selected = { type: item.type, event: item.event };
        render();
      });
      btn.__item = item;
      box.appendChild(btn);
    });
  }

  function syncEventSelection() {
    var box = $('event-list');
    if (!box) return;
    Array.prototype.forEach.call(box.children, function (btn) {
      var item = btn.__item;
      var sel = state.selected && item && state.selected.type === item.type && state.selected.event === item.event;
      btn.setAttribute('aria-pressed', sel ? 'true' : 'false');
    });
  }

  function drawGrid(c, t, L, plotW) {
    var stepTicks = niceStep(L.viewLen, plotW / 70);
    c.strokeStyle = 'rgba(35,33,28,0.08)';
    c.lineWidth = 1;
    var first = Math.ceil(L.viewStart / stepTicks) * stepTicks;
    for (var tick = first; tick <= L.viewEnd; tick += stepTicks) {
      var x = L.X(tick);
      c.beginPath();
      c.moveTo(x, L.top - 8);
      c.lineTo(x, L.cssH - 18);
      c.stroke();
    }
    // Slightly stronger horizontal rules through empty space.
    c.strokeStyle = 'rgba(35,33,28,0.05)';
    for (var i = 1; i < (t.nodes || []).length; i++) {
      var y = L.top + i * L.laneH;
      c.beginPath();
      c.moveTo(L.left - 60, y);
      c.lineTo(L.cssW - L.right, y);
      c.stroke();
    }
  }

  function niceStep(max, target) {
    var raw = Math.max(1, max / Math.max(1, target));
    var pow = Math.pow(10, Math.floor(Math.log(raw) / Math.LN10));
    var mult = raw / pow;
    var nice = mult <= 1 ? 1 : mult <= 2 ? 2 : mult <= 5 ? 5 : 10;
    return Math.max(1, Math.floor(nice * pow));
  }

  function partitionIntervals(t) {
    var out = [];
    var open = null;
    var evs = (t.faults || []).slice().sort(function (a, b) { return a.t - b.t; });
    evs.forEach(function (f) {
      if (f.kind === 'partition' && open) { open.end = f.t; out.push(open); open = null; }
      if (f.kind === 'partition') open = { start: f.t, end: null, nodes: f.nodes || [] };
      else if (f.kind === 'heal' && open) { open.end = f.t; out.push(open); open = null; }
    });
    if (open) { open.end = maxTick(t); out.push(open); }
    return out;
  }

  function drawPartitions(c, t, L) {
    partitionIntervals(t).forEach(function (p) {
      var end = p.end == null ? L.maxTick : p.end;
      var a = Math.max(p.start, L.viewStart);
      var b = Math.min(end, L.viewEnd);
      if (b <= a) return;
      var x1 = L.X(a), x2 = L.X(b);
      c.fillStyle = 'rgba(176,138,62,0.075)';
      c.fillRect(x1, L.top - 12, x2 - x1, L.cssH - L.top - 8);
      c.strokeStyle = 'rgba(176,138,62,0.55)';
      c.setLineDash([3, 3]);
      c.lineWidth = 1;
      [a, b].forEach(function (tick) {
        var x = L.X(tick);
        c.beginPath(); c.moveTo(x, L.top - 12); c.lineTo(x, L.cssH - 20); c.stroke();
      });
      c.setLineDash([]);
      c.fillStyle = 'rgba(140,105,37,0.9)';
      c.font = '9px "SF Mono", Menlo, monospace';
      c.textAlign = 'left';
      c.fillText('partition', x1 + 4, L.top - 16);
    });
  }

  function crashIntervals(t, id) {
    var out = [];
    var open = null;
    (t.faults || []).forEach(function (f) {
      if (f.node !== id) return;
      if ((f.kind === 'crash' || f.kind === 'disk_stall') && !open) open = { start: f.t, end: null };
      if ((f.kind === 'restart' || f.kind === 'disk_heal') && open) { open.end = f.t; out.push(open); open = null; }
    });
    if (open) { open.end = state.tick; out.push(open); }
    return out.filter(function (i) { return i.start <= state.tick; });
  }

  function drawCrashes(c, t, L, nodes) {
    nodes.forEach(function (info) {
      var y = L.Y(info.id);
      crashIntervals(t, info.id).forEach(function (iv) {
        var end = iv.end == null ? L.maxTick : iv.end;
        var a = Math.max(iv.start, L.viewStart);
        var b = Math.min(end, L.viewEnd);
        if (b <= a) return;
        var x1 = L.X(a);
        var x2 = L.X(b);
        if (x2 <= x1) x2 = x1 + 2;
        c.fillStyle = 'rgba(160,80,63,0.10)';
        c.fillRect(x1, y - L.laneH * 0.32, x2 - x1, L.laneH * 0.64);
        c.strokeStyle = 'rgba(160,80,63,0.55)';
        c.setLineDash([2, 2]);
        c.beginPath(); c.moveTo(x1, y - L.laneH * 0.32); c.lineTo(x1, y + L.laneH * 0.32); c.stroke();
        c.setLineDash([]);
        c.fillStyle = 'rgba(160,80,63,0.9)';
        c.font = '9px "SF Mono", Menlo, monospace';
        c.textAlign = 'center';
        c.fillText('×', (x1 + x2) / 2, y + 3);
      });
    });
  }

  function drawMessages(c, t, L) {
    state.hit = [];
    var msgs = (t.messages || []).slice().sort(function (a, b) {
      if (a.t !== b.t) return a.t - b.t;
      return a.deliver - b.deliver;
    });
    msgs.forEach(function (ev) {
      if (ev.t > state.tick || ev.t > L.viewEnd) return;
      if (ev.t < L.viewStart) return;
      if (!shown(ev.kind)) return;
      var y1 = L.Y(ev.from);
      var y2 = L.Y(ev.to);
      if (y1 === undefined || y2 === undefined) return;
      var delivered = ev.deliver <= state.tick;
      var tEnd = Math.min(delivered ? ev.deliver : state.tick, L.viewEnd);
      var x1 = L.X(ev.t);
      var x2 = L.X(tEnd);
      var color = MSG_COLORS[ev.kind] || '#4c483e';
      var dim = (ev.kind === 'Heartbeat' || ev.kind === 'HeartbeatResp') ? 0.45 : 0.72;
      var sel = state.selected && state.selected.type === 'msg' && state.selected.event === ev;
      var endX = x2, endY = delivered ? y2 : y1;
      if (ev.dropped) {
        // Draw a short arrow toward the receiver and put the cross at the
        // point where the message died, not at an arbitrary midpoint.
        var stubX = Math.min(x1 + Math.max(18, (L.cssW - L.left - L.right) * 0.035), L.cssW - L.right);
        var dir = y2 === y1 ? 1 : (y2 > y1 ? 1 : -1);
        endX = Math.max(stubX, x1 + 8);
        endY = y1 + dir * Math.min(Math.abs(y2 - y1) * 0.45, L.laneH * 0.32);
      }
      c.globalAlpha = sel ? 1 : dim;
      c.strokeStyle = sel ? '#23211c' : color;
      c.lineWidth = sel ? 2 : 1;
      c.beginPath();
      if (delivered || ev.dropped) {
        var mx = (x1 + endX) / 2;
        var my = (y1 + endY) / 2;
        var lift = Math.min(18, Math.abs(endY - y1) * 0.25 + 4);
        c.moveTo(x1, y1);
        c.quadraticCurveTo(mx, my - lift, endX, endY);
      } else {
        c.moveTo(x1, y1);
        c.lineTo(endX, y1);
      }
      c.stroke();
      if (ev.dropped) {
        c.strokeStyle = '#a0503f';
        c.lineWidth = 1.6;
        c.beginPath();
        c.moveTo(endX - 3.5, endY - 3.5); c.lineTo(endX + 3.5, endY + 3.5);
        c.moveTo(endX + 3.5, endY - 3.5); c.lineTo(endX - 3.5, endY + 3.5);
        c.stroke();
      } else if (delivered) {
        drawArrow(c, x1, y1, endX, endY, sel ? '#23211c' : color, sel ? 2 : 1);
      } else {
        c.fillStyle = color;
        c.beginPath(); c.arc(endX, endY, 2.4, 0, Math.PI * 2); c.fill();
      }
      c.globalAlpha = 1;
      if (sel) {
        c.fillStyle = 'rgba(47,93,115,0.18)';
        c.beginPath(); c.arc(x1, y1, 5, 0, Math.PI * 2); c.fill();
      }
      var pad = 6;
      state.hit.push({
        x1: Math.min(x1, endX) - pad, y1: Math.min(y1, endY) - pad - 10,
        x2: Math.max(x1, endX) + pad, y2: Math.max(y1, endY) + pad + 10,
        ev: ev
      });
    });
    // Fault markers for click detail.
    (t.faults || []).forEach(function (f) {
      if (f.t > state.tick || f.t > L.viewEnd || f.t < L.viewStart) return;
      if (f.kind === 'partition' || f.kind === 'heal') {
        var x = L.X(f.t);
        state.hit.push({ x1: x - 6, y1: L.top - 20, x2: x + 6, y2: L.cssH - 20, ev: f, type: 'fault' });
      } else if (f.node) {
        var y = L.Y(f.node);
        var xx = L.X(f.t);
        state.hit.push({ x1: xx - 8, y1: y - 12, x2: xx + 8, y2: y + 12, ev: f, type: 'fault' });
      }
    });
  }

  function drawArrow(c, x1, y1, x2, y2, color, width) {
    var dx = x2 - x1, dy = y2 - y1;
    var len = Math.sqrt(dx * dx + dy * dy) || 1;
    var ux = dx / len, uy = dy / len;
    var size = width > 1 ? 7 : 5.5;
    c.fillStyle = color;
    c.beginPath();
    c.moveTo(x2, y2);
    c.lineTo(x2 - ux * size - uy * size * 0.55, y2 - uy * size + ux * size * 0.55);
    c.lineTo(x2 - ux * size + uy * size * 0.55, y2 - uy * size - ux * size * 0.55);
    c.closePath();
    c.fill();
  }

  function updateLogs(t, f) {
    if (!logRows) return;
    var empty = '<div class="detail-empty">No entries at this tick.</div>';
    if (!f) { logRows.innerHTML = empty; return; }
    var frag = document.createDocumentFragment();
    f.nodes.forEach(function (nv) {
      var info = (t.nodes || []).filter(function (n) { return n.id === nv.id; })[0] || {};
      var row = document.createElement('div');
      row.className = 'log-row';
      var node = document.createElement('div');
      node.className = 'log-node';
      var name = document.createElement('span');
      name.className = 'name';
      name.textContent = 'n' + nv.id + (info.learner ? ' · learner' : '');
      var meta = document.createElement('span');
      meta.className = 'meta';
      meta.textContent = nv.role + ' · term ' + nv.term + ' · commit ' + nv.commit + (nv.base ? ' · base ' + nv.base : '');
      node.appendChild(name); node.appendChild(meta);
      var entries = document.createElement('div');
      entries.className = 'entries';
      var log = nv.log || [];
      if (!log.length) {
        var cell = document.createElement('span');
        cell.className = 'cell empty';
        cell.textContent = 'empty';
        entries.appendChild(cell);
      }
      log.forEach(function (e, i) {
        var cell = document.createElement('span');
        cell.className = 'cell';
        cell.style.background = termColor(e.term);
        cell.textContent = e.type === 'noop' ? '∅' : (e.type === 'conf' ? 'cfg' : shortData(e.data));
        var idx = document.createElement('span');
        idx.className = 'idx';
        idx.textContent = String((nv.base || 0) + i + 1);
        cell.title = 'term ' + e.term + ' · ' + e.type + ' · ' + e.data;
        cell.appendChild(idx);
        entries.appendChild(cell);
      });
      row.appendChild(node);
      row.appendChild(entries);
      frag.appendChild(row);
    });
    logRows.innerHTML = '';
    logRows.appendChild(frag);
  }

  function shortData(s) {
    if (!s) return '·';
    if (s.length <= 12) return s;
    return s.slice(0, 12) + '…';
  }

  function violationHTML(t) {
    var list = t.violations, shown = list.slice(0, 6);
    var more = list.length - shown.length;
    return '<strong>caught by the checker</strong><ul>' +
      shown.map(function (v) { return '<li>' + escapeHTML(v.length > 220 ? v.slice(0, 220) + '…' : v) + '</li>'; }).join('') +
      '</ul>' + (more > 0 ? '<span class="more">and ' + more + ' more that follow from these</span>' : '');
  }

  function updateDetails() {
    if (!detailsBody) return;
    var sel = state.selected;
    var html = '';
    if (!sel) {
      html += '<div class="details-empty">Select a message or fault on the diagram to inspect it. Drag the scrubber or use the arrow keys to move through time.</div>';
    } else if (sel.type === 'msg') {
      var e = sel.event;
      html += row('event', 'message');
      html += row('time', e.t + (e.deliver ? ' → ' + e.deliver : ''));
      html += row('from → to', 'n' + e.from + ' → n' + e.to);
      html += row('type', '<span class="swatch" style="background:' + (MSG_COLORS[e.kind] || '#ccc') + '"></span>' + escapeHTML(e.kind));
      html += row('term', String(e.term));
      if (e.entries) html += row('entries', String(e.entries));
      if (e.dropped) html += row('delivery', 'dropped' + (e.note ? ' · ' + escapeHTML(e.note) : ''));
      else if (e.note) html += row('note', escapeHTML(e.note));
    } else {
      var f = sel.event;
      html += row('event', escapeHTML(f.kind));
      html += row('time', String(f.t));
      if (f.node) html += row('node', 'n' + f.node);
      if (f.nodes && f.nodes.length) html += row('nodes', f.nodes.map(function (n) { return 'n' + n; }).join(', '));
      if (f.note) html += row('note', escapeHTML(f.note));
    }
    detailsBody.innerHTML = html;
    if (details && window.innerWidth <= 900) {
      details.classList.toggle('open', !!sel);
    }
  }

  function row(k, v) {
    return '<div class="detail-row"><span class="k">' + k + '</span><span class="v">' + v + '</span></div>';
  }

  function escapeHTML(s) {
    return String(s).replace(/[&<>"']/g, function (ch) {
      return { '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[ch];
    });
  }

  function pick(ev) {
    var rect = canvas.getBoundingClientRect();
    var x = ev.clientX - rect.left;
    var y = ev.clientY - rect.top;
    var best = null, bestD = Infinity;
    for (var i = state.hit.length - 1; i >= 0; i--) {
      var h = state.hit[i];
      if (x < h.x1 || x > h.x2 || y < h.y1 || y > h.y2) continue;
      var cx = (h.x1 + h.x2) / 2, cy = (h.y1 + h.y2) / 2;
      var d = (x - cx) * (x - cx) + (y - cy) * (y - cy);
      if (d < bestD) { bestD = d; best = h; }
    }
    if (best) {
      state.selected = { type: best.type || 'msg', event: best.ev };
    } else {
      state.selected = null;
    }
    updateDetails();
    render();
  }

  function syncURL() {
    var t = trace();
    if (!t) return;
    var params = 's=' + state.idx + '&t=' + state.tick + '&p=' + (state.playing ? 1 : 0);
    if (state.zoom !== 2) params += '&z=' + state.zoom;
    if (state.zoom > 1) params += '&v=' + Math.round(state.viewStart);
    if (state.filter !== 'key') params += '&f=' + encodeURIComponent(state.filter);
    try { history.replaceState(null, '', '#' + params); } catch (e) { /* file:// may forbid */ }
  }

  function loadHash() {
    var h = location.hash.replace(/^#/, '');
    if (!h) return false;
    var q = {};
    h.split('&').forEach(function (pair) {
      var kv = pair.split('=');
      try {
        if (kv.length === 2) q[decodeURIComponent(kv[0])] = decodeURIComponent(kv[1]);
      } catch (e) { /* malformed escape: ignore the pair */ }
    });
    if (q.s != null) {
      var s = parseInt(q.s, 10);
      if (isFinite(s) && s >= 0 && s < TRACES.length) state.idx = s;
    }
    if (q.f != null && (q.f === 'key' || q.f === 'all' || ALL_KINDS.indexOf(q.f) >= 0)) state.filter = q.f;
    if (q.t != null) {
      var v = parseInt(q.t, 10);
      if (isFinite(v)) state.tick = v;
    }
    if (q.z != null) {
      var z = parseInt(q.z, 10);
      if ([1, 2, 4, 8].indexOf(z) >= 0) state.zoom = z;
    }
    if (q.v != null) {
      var vs = parseInt(q.v, 10);
      if (isFinite(vs) && vs >= 0) state.viewStart = vs;
    }
    var play = q.p === '1';
    state.hashHasView = q.v != null;
    return play;
  }

  function selectScenario(idx, keepTick) {
    state.idx = clamp(idx, 0, TRACES.length - 1);
    state.selected = null;
    details.classList.remove('open');
    var t = trace();
    if (!t) return;
    var m = maxTick(t);
    var def = t.defaultTick ? clamp(t.defaultTick, 0, m) : Math.floor(m * 0.56);
    state.tick = keepTick ? clamp(state.tick, 0, m) : def;
    state.viewStart = 0;
    centerView();
    if (scenarioSel) scenarioSel.value = String(state.idx);
    if (title) title.textContent = t.name || 'Trace';
    if (subtitle) subtitle.textContent = t.description || '';
    if (violationBox) {
      if (t.violations && t.violations.length) {
        violationBox.hidden = false;
        violationBox.innerHTML = violationHTML(t);
      } else {
        violationBox.hidden = true;
        violationBox.innerHTML = '';
      }
    }
    rebuildFilters(t);
    updateTickUI();
    render();
    syncURL();
  }

  function rebuildFilters(t) {
    if (!filterSel) return;
    var kinds = {};
    (t.messages || []).forEach(function (m) { kinds[m.kind] = true; });
    var list = ALL_KINDS.filter(function (k) { return kinds[k]; });
    var current = state.filter;
    filterSel.innerHTML = '<option value="key">Key messages</option><option value="all">All messages</option>';
    list.forEach(function (k) {
      var o = document.createElement('option');
      o.value = k; o.textContent = k;
      filterSel.appendChild(o);
    });
    if (current !== 'key' && current !== 'all' && list.indexOf(current) < 0) current = 'key';
    state.filter = current;
    filterSel.value = current;
  }

  function play() {
    if (!trace()) return;
    if (state.tick >= maxTick(trace())) state.tick = 0;
    state.playing = true;
    state.lastFrame = 0;
    updateTickUI();
    syncURL();
    cancelAnimationFrame(state.raf);
    state.raf = requestAnimationFrame(loop);
  }

  function pause() {
    state.playing = false;
    cancelAnimationFrame(state.raf);
    updateTickUI();
    syncURL();
  }

  function loop(ts) {
    if (!state.playing) return;
    if (!document.hidden) {
      if (!state.lastFrame) state.lastFrame = ts;
      var dt = ts - state.lastFrame;
      var interval = reduced ? 220 : 70;
      if (dt >= interval) {
        state.lastFrame = ts;
        state.tick += 1;
        if (state.zoom > 1) centerView();
        var m = maxTick(trace());
        if (state.tick >= m) {
          state.tick = m;
          pause();
        } else {
          updateTickUI();
          render();
          syncURL();
        }
      }
    } else {
      state.lastFrame = ts;
    }
    if (state.playing) state.raf = requestAnimationFrame(loop);
  }

  function step(delta) {
    pause();
    setTick(state.tick + delta, true);
  }

  function setupControls() {
    if (scenarioSel) {
      TRACES.forEach(function (t, i) {
        var o = document.createElement('option');
        o.value = String(i);
        o.textContent = t.name || ('Trace ' + (i + 1));
        scenarioSel.appendChild(o);
      });
      scenarioSel.addEventListener('change', function () { selectScenario(parseInt(scenarioSel.value, 10)); });
    }
    if (playBtn) {
      playBtn.addEventListener('click', function () {
        if (state.playing) pause(); else play();
      });
    }
    var bindStep = function (id, d) {
      var b = $(id);
      if (b) b.addEventListener('click', function () { step(d); });
    };
    bindStep('back10', -10);
    bindStep('back1', -1);
    bindStep('fwd1', 1);
    bindStep('fwd10', 10);
    var start = $('to-start'); if (start) start.addEventListener('click', function () { pause(); setTick(0, true); });
    var end = $('to-end'); if (end) end.addEventListener('click', function () { pause(); setTick(maxTick(trace()), true); });
    if (scrub) {
      scrub.addEventListener('input', function () { pause(); setTick(parseInt(scrub.value, 10), true); });
    }
    if (filterSel) {
      filterSel.addEventListener('change', function () {
        state.filter = filterSel.value;
        state.selected = null;
        syncURL();
        render();
      });
    }
    var zoomSel = $('zoom');
    if (zoomSel) {
      zoomSel.addEventListener('change', function () {
        pause();
        state.zoom = clamp(parseInt(zoomSel.value, 10) || 1, 1, 8);
        centerView();
        render();
        syncURL();
      });
    }
    var panEl = $('pan');
    if (panEl) {
      panEl.addEventListener('input', function () {
        pause();
        state.viewStart = Math.max(0, parseInt(panEl.value, 10) || 0);
        render();
        syncURL();
      });
    }
    if (detailsClose) {
      detailsClose.addEventListener('click', function () { details.classList.remove('open'); });
    }
    if (canvas) {
      canvas.addEventListener('click', pick);
      canvas.setAttribute('tabindex', '0');
    }
    document.addEventListener('keydown', function (e) {
      var tag = (e.target && e.target.tagName) || '';
      if (tag === 'INPUT' || tag === 'SELECT' || tag === 'TEXTAREA') return;
      var k = e.key;
      if (k === ' ' && tag === 'BUTTON') return; // let the button have it
      if (k === ' ' || k === 'k') { e.preventDefault(); if (state.playing) pause(); else play(); }
      else if (k === 'ArrowRight') { e.preventDefault(); step(e.shiftKey ? 10 : 1); }
      else if (k === 'ArrowLeft') { e.preventDefault(); step(e.shiftKey ? -10 : -1); }
      else if (k === 'Home') { e.preventDefault(); pause(); setTick(0, true); }
      else if (k === 'End') { e.preventDefault(); pause(); setTick(maxTick(trace()), true); }
    });
    document.addEventListener('visibilitychange', function () {
      if (document.hidden && state.playing) pause();
    });
    if (window.ResizeObserver && stage) {
      var ro = new ResizeObserver(function () {
        // The canvas sets its own height; only re-render when the width
        // actually changes, otherwise the observer feeds back on itself.
        if (stage.clientWidth === state.lastW) return;
        render();
      });
      ro.observe(stage);
    } else {
      window.addEventListener('resize', render);
    }
  }

  function init() {
    if (!canvas || !ctx) {
      if (stage) {
        stage.innerHTML = '<div class="canvas-fallback">This browser cannot draw the timeline because the Canvas 2D API is unavailable. The log is still shown below.</div>';
      }
    }
    if (!TRACES.length) {
      if (subtitle) subtitle.textContent = 'No traces were embedded in this page.';
      return;
    }
    setupControls();
    var wantPlay = loadHash();
    state.idx = clamp(state.idx, 0, TRACES.length - 1);
    var t = trace();
    if (!location.hash || location.hash.indexOf('t=') < 0) {
      var m = maxTick(t);
      state.tick = t.defaultTick ? clamp(t.defaultTick, 0, m) : Math.floor(m * 0.56);
    }
    state.tick = clamp(state.tick, 0, maxTick(t));
    if (!state.hashHasView) centerView();
    if (scenarioSel) scenarioSel.value = String(state.idx);
    if (title) title.textContent = t.name || 'Trace';
    if (subtitle) subtitle.textContent = t.description || '';
    if (violationBox) {
      if (t.violations && t.violations.length) {
        violationBox.hidden = false;
        violationBox.innerHTML = violationHTML(t);
      } else {
        violationBox.hidden = true;
      }
    }
    rebuildFilters(t);
    updateTickUI();
    render();
    if (wantPlay && !reduced) play();
    // The first paint can race a web font or layout pass.
    requestAnimationFrame(render);
    setTimeout(function () { if (!TRACES[state.idx] || TRACES[state.idx].frames.length) render(); }, 60);
  }

  if (document.readyState === 'loading') {
    document.addEventListener('DOMContentLoaded', init);
  } else {
    init();
  }
})();
