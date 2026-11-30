// Package debugger renders a simulation trace as a self-contained HTML page:
// a space-time Lamport diagram with scrubbing, message filters and a live log
// view. Everything is embedded, so the result works from disk or GitHub Pages.
package debugger

import (
	"bytes"
	_ "embed"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"os"

	"github.com/VideoGameOutlaw/quorumcraft/internal/sim"
)

//go:embed assets/style.css
var styleCSS string

//go:embed assets/app.js
var appJS string

//go:embed assets/favicon.svg
var faviconSVG string

// BuildPage returns the complete HTML document for one or more traces. The
// first trace is selected on load.
func BuildPage(traces []sim.Trace) ([]byte, error) {
	data, err := json.Marshal(traces)
	if err != nil {
		return nil, fmt.Errorf("debugger: encode traces: %w", err)
	}
	// Guard against a payload breaking out of the script element. encoding/json
	// already escapes < and >, but be explicit for the closing tag.
	data = bytes.ReplaceAll(data, []byte("</"), []byte("<\\/"))

	var b bytes.Buffer
	b.WriteString("<!DOCTYPE html>\n<html lang=\"en\">\n<head>\n")
	b.WriteString("<meta charset=\"utf-8\">\n")
	b.WriteString("<meta name=\"viewport\" content=\"width=device-width, initial-scale=1\">\n")
	b.WriteString("<title>Quorumcraft · Raft, observed</title>\n")
	b.WriteString("<meta name=\"description\" content=\"A deterministic visual debugger for the Raft consensus protocol: leader elections, log replication, partitions, crashes and snapshots.\">\n")
	b.WriteString("<meta name=\"theme-color\" content=\"#f3eee1\">\n")
	favicon := base64.StdEncoding.EncodeToString([]byte(faviconSVG))
	b.WriteString("<link rel=\"icon\" type=\"image/svg+xml\" href=\"data:image/svg+xml;base64," + favicon + "\">\n")
	b.WriteString("<link rel=\"alternate icon\" type=\"image/svg+xml\" href=\"favicon.svg\">\n")
	b.WriteString("<style>\n")
	b.WriteString(styleCSS)
	b.WriteString("\n</style>\n</head>\n<body>\n")
	b.WriteString(`<div class="app">
  <header class="masthead">
    <div class="title-block">
      <p class="eyebrow">Raft, observed · deterministic replay</p>
      <h1>Quorumcraft</h1>
      <p class="subtitle" id="subtitle">A space-time view of a consensus run.</p>
    </div>
    <div class="scenario-picker">
      <label for="scenario">Scenario</label>
      <select id="scenario" aria-label="Scenario"></select>
    </div>
  </header>

  <div class="controls" role="toolbar" aria-label="Timeline controls">
    <div class="group">
      <button id="to-start" aria-label="Jump to start">Start</button>
      <button id="back10" aria-label="Back 10 ticks">−10</button>
      <button id="back1" aria-label="Back one tick">−1</button>
      <button id="play" aria-pressed="false" aria-label="Play or pause">Play</button>
      <button id="fwd1" aria-label="Forward one tick">+1</button>
      <button id="fwd10" aria-label="Forward 10 ticks">+10</button>
      <button id="to-end" aria-label="Jump to end">End</button>
    </div>
    <div class="divider" aria-hidden="true"></div>
    <input class="scrub" id="scrub" type="range" min="0" max="1" value="0" step="1" aria-label="Tick">
    <span class="tick-readout" id="tick-label">0 / 0</span>
    <div class="spacer"></div>
    <label class="sr-only" for="filter">Message type</label>
    <select id="filter" aria-label="Filter by message type">
      <option value="key">Key messages</option>
      <option value="all">All messages</option>
    </select>
  </div>

  <main>
    <div class="stage-wrap">
      <div class="stage" id="stage">
        <canvas id="diagram" role="img" aria-label="Space-time diagram of the selected Raft simulation. Lanes are servers, horizontal axis is logical time, arrows are messages. The log table below lists entries at the scrubber position."></canvas>
        <div class="viewbar">
          <label for="zoom">zoom</label>
          <select id="zoom" aria-label="Timeline zoom">
            <option value="1">1×</option>
            <option value="2" selected>2×</option>
            <option value="4">4×</option>
            <option value="8">8×</option>
          </select>
          <input class="pan" id="pan" type="range" min="0" max="0" value="0" step="1" aria-label="Pan the timeline window">
          <span class="view-range" id="view-range">0–0</span>
        </div>
      </div>
      <aside class="details" id="details" aria-label="Event details">
        <div class="details-head">
          <h2>Details</h2>
          <button class="details-close" id="details-close" aria-label="Close details">Close</button>
        </div>
        <div id="violation" class="violation" hidden></div>
        <div class="details-body" id="details-body"></div>
      </aside>
    </div>

    <section class="events" aria-label="Nearby events">
      <div class="events-head">
        <span>Nearby events</span>
        <span class="note">select to inspect</span>
      </div>
      <div class="event-list" id="event-list"></div>
    </section>

    <section class="logs" aria-label="Log contents at the scrubber">
      <div class="logs-head">
        <h2>Logs at the scrubber</h2>
        <span class="note" id="log-note"></span>
      </div>
      <div id="log-rows"></div>
    </section>

    <div class="legend" aria-label="Legend">
      <span class="item"><span class="swatch" style="background:#2f5d73"></span>AppendEntries</span>
      <span class="item"><span class="swatch" style="background:#7a6a45"></span>Vote</span>
      <span class="item"><span class="swatch" style="background:#4f7a5a"></span>Snapshot</span>
      <span class="item"><span class="swatch" style="background:#b3a68a"></span>Heartbeat</span>
      <span class="item"><span class="line dash"></span>partition boundary</span>
      <span class="item"><span class="swatch" style="background:rgba(160,80,63,0.18)"></span>crash / stalled disk</span>
      <span class="item">term ribbon colour = current term</span>
    </div>
  </main>

  <footer class="footer">
    <span>Deterministic: the same seed replays the same run, byte for byte.</span>
    <span><a href="https://github.com/VideoGameOutlaw/quorumcraft">source</a> · <a href="https://github.com/VideoGameOutlaw/quorumcraft/blob/main/docs/DESIGN.md">design notes</a></span>
  </footer>
</div>

<noscript><p style="padding:24px">This page needs JavaScript to draw the timeline. The traces are embedded in the HTML and are still readable in the page source.</p></noscript>

<script>
window.__QUORUM_TRACES__ = `)
	b.Write(data)
	b.WriteString(";\n")
	b.WriteString(appJS)
	b.WriteString("\n</script>\n</body>\n</html>\n")
	return b.Bytes(), nil
}

// WritePage writes the page for traces to path.
func WritePage(path string, traces []sim.Trace) error {
	page, err := BuildPage(traces)
	if err != nil {
		return err
	}
	return os.WriteFile(path, page, 0o644)
}

// WriteTrace writes a single-trace page.
func WriteTrace(path string, t sim.Trace) error {
	return WritePage(path, []sim.Trace{t})
}
