// SPDX-License-Identifier: AGPL-3.0-only

package main

import (
	"errors"
	"fmt"
	"html"
	"strings"

	"github.com/mrpoundsign/TownCrier/pkg/pluginsdk"
	"github.com/mrpoundsign/TownCrier/pkg/pluginv1"
)

func sanitizeCSSValue(raw, fallback string) string {
	v := strings.TrimSpace(raw)
	if v == "" || strings.ContainsAny(v, "\r\n;{}<>\"'\\") {
		return fallback
	}
	return v
}

func themeVar(vars map[string]string, key, fallback string) string {
	if vars == nil {
		return fallback
	}
	return sanitizeCSSValue(vars[key], fallback)
}

func cleanRecapProse(raw string) string {
	clean := strings.ReplaceAll(SanitizeMarkdownOutput(raw), "\r\n", "\n")
	if strings.TrimSpace(clean) == "" {
		return ""
	}
	lines := strings.Split(clean, "\n")
	kept := make([]string, 0, len(lines))
	for _, ln := range lines {
		trimmed := strings.TrimSpace(ln)
		if len(kept) == 0 && strings.HasPrefix(trimmed, "#") {
			continue
		}
		kept = append(kept, ln)
	}
	joined := strings.Join(kept, "\n")
	joined = strings.ReplaceAll(joined, "**", "")
	for strings.Contains(joined, "\n\n\n") {
		joined = strings.ReplaceAll(joined, "\n\n\n", "\n\n")
	}
	rawParas := strings.Split(strings.TrimSpace(joined), "\n\n")
	outParas := make([]string, 0, len(rawParas))
	prefixes := []string{
		"Paragraph 1 (The Stream Story):",
		"Paragraph 2 (Chat & Highlights):",
		"Paragraph 1:",
		"Paragraph 2:",
		"Paragraph 1 -",
		"Paragraph 2 -",
		"Paragraph 1 —",
		"Paragraph 2 —",
	}
	for _, p := range rawParas {
		t := strings.TrimSpace(p)
		for _, pref := range prefixes {
			if len(t) >= len(pref) && strings.EqualFold(t[:len(pref)], pref) {
				t = strings.TrimSpace(t[len(pref):])
				break
			}
		}
		if t != "" {
			outParas = append(outParas, t)
		}
	}
	return strings.TrimSpace(strings.Join(outParas, "\n\n"))
}

// renderEndStreamHTML builds a self-contained transparent OBS Browser Source card
// showing only the end-of-stream recap paragraph styled with TownCrier's global overlay colors.
func renderEndStreamHTML(streamerName, recapParagraph string, themeVars map[string]string) string {
	cleanName := sanitizeUntrustedText(streamerName, 64)
	if cleanName == "" || strings.EqualFold(cleanName, "the streamer") {
		cleanName = "Stream Recap"
	} else {
		cleanName += " — Stream Recap"
	}

	paragraphs := strings.Split(cleanRecapProse(recapParagraph), "\n\n")
	var bodyHTML strings.Builder
	for _, p := range paragraphs {
		t := strings.TrimSpace(p)
		if t == "" {
			continue
		}
		fmt.Fprintf(&bodyHTML, "<p class=\"recap\">%s</p>\n", strings.ReplaceAll(html.EscapeString(t), "\n", "<br>"))
	}

	return fmt.Sprintf(`<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>%s</title>
<style>
:root {
  --tc-bg: %s;
  --tc-bg-solid: %s;
  --tc-border: %s;
  --tc-border-width: %s;
  --tc-shadow: %s;
  --tc-accent: %s;
  --tc-text: %s;
  --tc-muted: %s;
  --tc-radius: %s;
  --tc-font-scale: %s;
}
* { box-sizing: border-box; }
html, body {
  margin: 0;
  padding: 0;
  width: 100%%;
  min-height: 100vh;
  background: transparent;
  font-family: "Inter", "Segoe UI", system-ui, -apple-system, sans-serif;
  color: var(--tc-text);
  display: flex;
  align-items: center;
  justify-content: center;
}
.card {
  width: min(92vw, 1020px);
  padding: 28px 36px;
  background: var(--tc-bg);
  border: var(--tc-border-width) solid var(--tc-border);
  border-radius: var(--tc-radius);
  box-shadow: var(--tc-shadow);
}
.eyebrow {
  font-size: calc(0.85rem * var(--tc-font-scale));
  font-weight: 700;
  letter-spacing: 0.08em;
  color: var(--tc-accent);
  margin: 0 0 12px 0;
}
.recap {
  font-size: calc(1.15rem * var(--tc-font-scale));
  line-height: 1.55;
  color: var(--tc-text);
  margin: 0;
}
.recap + .recap {
  margin-top: 16px;
}
</style>
</head>
<body>
<main class="card" role="region" aria-label="End of stream summary">
  <div class="eyebrow">%s</div>
  %s</main>
</body>
</html>
`,
		html.EscapeString(cleanName),
		themeVar(themeVars, "--tc-bg", "rgba(15, 23, 42, 0.92)"),
		themeVar(themeVars, "--tc-bg-solid", "#0F172A"),
		themeVar(themeVars, "--tc-border", "rgba(56, 189, 248, 0.45)"),
		themeVar(themeVars, "--tc-border-width", "1px"),
		themeVar(themeVars, "--tc-shadow", "0 12px 32px rgba(0, 0, 0, 0.55)"),
		themeVar(themeVars, "--tc-accent", "#38BDF8"),
		themeVar(themeVars, "--tc-text", "#F8FAFC"),
		themeVar(themeVars, "--tc-muted", "#94A3B8"),
		themeVar(themeVars, "--tc-radius", "12px"),
		themeVar(themeVars, "--tc-font-scale", "1.00"),
		html.EscapeString(cleanName),
		bodyHTML.String(),
	)
}

func writeEndStreamSummary(
	h *pluginsdk.Host,
	settings *pluginv1.SettingsMap,
	recapParagraph string,
	streamerName string,
) ([]string, error) {
	if h == nil {
		return nil, errors.New("host unavailable")
	}
	cleanRecap := cleanRecapProse(recapParagraph)
	if cleanRecap == "" {
		return nil, errors.New("empty recap paragraph")
	}

	format := strings.ToLower(strings.TrimSpace(pluginsdk.GetSettingString(settings, "end_stream_format", "html")))
	switch format {
	case "txt", "both", "html":
	default:
		format = "html"
	}

	var saved []string
	if format == "html" || format == "both" {
		themeVars, _ := h.GetOverlayTheme()
		doc := renderEndStreamHTML(streamerName, cleanRecap, themeVars)
		path, err := h.SaveExportFileToSetting("end_stream_summary.html", []byte(doc), "end_stream_output_path")
		if err != nil {
			return saved, err
		}
		saved = append(saved, path)
	}
	if format == "txt" || format == "both" {
		path, err := h.SaveExportFileToSetting("end_stream_summary.txt", []byte(cleanRecap+"\n"), "end_stream_output_path")
		if err != nil {
			return saved, err
		}
		saved = append(saved, path)
	}
	return saved, nil
}
