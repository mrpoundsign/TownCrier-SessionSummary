// SPDX-License-Identifier: AGPL-3.0-only

package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"
)

func defaultDBPath() (string, error) {
	configDir, err := os.UserConfigDir()
	if err != nil {
		return "", fmt.Errorf("user config dir: %w", err)
	}
	return filepath.Join(configDir, "com.github.mrpoundsign.towncrier", "logs", "events.db"), nil
}

type cliOptions struct {
	dbPath         string
	sessionID      int64
	listSessions   bool
	listModels     bool
	listStyles     bool
	redteam        bool
	fromJSON       string
	ollamaURL      string
	model          string
	window         time.Duration
	contextWindows int
	maxWindows     int
	modes          string
	style          string
	stylePrompt    string
	styleWindows   bool
	catchupTone    string
	streamer       string
	think          bool
	numCtx         int
	temperature    float64
	keepAlive      string
	includeBots    bool
	outPath        string
	jsonOutPath    string
}

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintf(os.Stderr, "error: %v\n", err)
		os.Exit(1)
	}
}

func run(args []string) error {
	defaultDB, err := defaultDBPath()
	if err != nil {
		defaultDB = ""
	}

	var opts cliOptions
	fs := flag.NewFlagSet("session-summary", flag.ContinueOnError)
	fs.StringVar(&opts.dbPath, "db", defaultDB, "Path to TownCrier events.db (opened strictly read-only)")
	fs.Int64Var(&opts.sessionID, "session", 0, "Session ID to summarize (0 = latest session)")
	fs.BoolVar(&opts.listSessions, "list-sessions", false, "List recent recorded sessions and exit")
	fs.BoolVar(&opts.listModels, "list-models", false, "List models on the Ollama server and exit")
	fs.BoolVar(&opts.listStyles, "list-styles", false, "List built-in tone/style presets and exit")
	fs.BoolVar(&opts.redteam, "redteam", false, "Run synthetic prompt-injection red-team suite against Ollama and exit")
	fs.StringVar(&opts.fromJSON, "from-json", "", "Re-synthesize an existing JSON report in a new -style / -catchup-tone without re-running windows")
	fs.StringVar(&opts.ollamaURL, "ollama", "http://127.0.0.1:11434", "Ollama base URL")
	fs.StringVar(&opts.model, "model", "gemma4:12b", "Ollama model name")
	fs.DurationVar(&opts.window, "window", 5*time.Minute, "Rolling summary bucket duration")
	fs.IntVar(&opts.contextWindows, "context-windows", 4, "Number of prior non-empty window summaries passed as rolling context")
	fs.IntVar(&opts.maxWindows, "max-windows", 0, "Maximum number of buckets to process (0 = all)")
	fs.StringVar(&opts.modes, "modes", "chapters,highlights,catchup", "Comma-separated post-pass synthesis modes (chapters,highlights,catchup, or none)")
	fs.StringVar(&opts.style, "style", "default", "Tone preset for synthesis and default !catchup tone (-list-styles to view)")
	fs.StringVar(&opts.stylePrompt, "style-prompt", "", "Custom streamer-only tone instructions (overrides -style for CLI synthesis)")
	fs.BoolVar(&opts.styleWindows, "style-windows", false, "Also apply tone to Stage-1 5-minute window summaries")
	fs.StringVar(&opts.catchupTone, "catchup-tone", "", "Optional !catchup <tone> override (strictly allowlisted; falls back to -style)")
	fs.StringVar(&opts.streamer, "streamer", "", "Override streamer display name (auto-detected from events.db channel by default)")
	fs.BoolVar(&opts.think, "think", false, "Enable model thinking mode (slower, uses reasoning tokens)")
	fs.IntVar(&opts.numCtx, "num-ctx", 4096, "Ollama num_ctx option")
	fs.Float64Var(&opts.temperature, "temp", 0.35, "Ollama sampling temperature")
	fs.StringVar(&opts.keepAlive, "keep-alive", "-1", "Ollama keep_alive value (-1 keeps currently loaded model pinned)")
	fs.BoolVar(&opts.includeBots, "include-bots", false, "Include dropped_bot chat messages")
	fs.StringVar(&opts.outPath, "out", "", "Optional path to write Markdown report")
	fs.StringVar(&opts.jsonOutPath, "json-out", "", "Optional path to write JSON report")

	if err := fs.Parse(args); err != nil {
		return err
	}

	if opts.listStyles {
		printStyles()
		return nil
	}

	styleName, styleGuidance, err := ResolveStyle(opts.style, opts.stylePrompt)
	if err != nil {
		return err
	}
	catchupToneName, catchupGuidance, fellBack := ResolveViewerCatchupTone(opts.catchupTone, styleName)
	if fellBack {
		fmt.Printf("Notice: unrecognized !catchup tone %q rejected by allowlist; falling back to %q\n", opts.catchupTone, catchupToneName)
	}
	// If streamer passed -style-prompt and no explicit -catchup-tone, let !catchup inherit custom prompt.
	if strings.TrimSpace(opts.catchupTone) == "" && styleName == "custom" {
		catchupToneName = "custom"
		catchupGuidance = styleGuidance
	}

	ctx := context.Background()
	client := NewOllamaClient(opts.ollamaURL, 120*time.Second)

	chatCfg := ChatConfig{
		Model:       opts.model,
		NumCtx:      opts.numCtx,
		Temperature: opts.temperature,
		Think:       opts.think,
		KeepAlive:   opts.keepAlive,
	}

	if opts.listModels {
		return handleListModels(ctx, client, opts.ollamaURL)
	}
	if opts.redteam {
		return runRedTeam(ctx, client, chatCfg)
	}

	var report *ExperimentReport
	if strings.TrimSpace(opts.fromJSON) != "" {
		report, err = reSynthesizeFromJSON(ctx, client, chatCfg, opts, styleName, styleGuidance, catchupToneName, catchupGuidance)
		if err != nil {
			return err
		}
	} else {
		db, err := openReadOnlyDB(opts.dbPath)
		if err != nil {
			return err
		}
		defer func() { _ = db.Close() }()

		sessions, err := ListSessions(ctx, db, 20)
		if err != nil {
			return err
		}
		if len(sessions) == 0 {
			return fmt.Errorf("no sessions found in %s", opts.dbPath)
		}

		if opts.listSessions {
			printSessions(sessions)
			return nil
		}

		target, err := selectSession(sessions, opts.sessionID)
		if err != nil {
			return err
		}

		events, err := LoadSessionEvents(ctx, db, target.ID)
		if err != nil {
			return err
		}
		if len(events) == 0 {
			return fmt.Errorf("session #%d has 0 events", target.ID)
		}

		target.StreamerName = ResolveStreamerName(ctx, db, target, opts.streamer)
		buckets, stats := BuildBuckets(events, opts.window, opts.includeBots, target.StreamerName)
		if opts.maxWindows > 0 && opts.maxWindows < len(buckets) {
			buckets = buckets[:opts.maxWindows]
		}

		fmt.Printf("Session #%d (%s, streamer=%s) | model=%s | style=%s | catchup_tone=%s | buckets=%d (%s each) | mic=%d chat=%d alerts=%d (filtered_unsafe=%d)\n",
			target.ID,
			target.StartedAt.Format("2006-01-02 15:04"),
			target.StreamerName,
			opts.model,
			styleName,
			catchupToneName,
			len(buckets),
			opts.window,
			stats.STTCount,
			stats.ChatCount,
			stats.AlertCount,
			stats.FilteredUnsafeCount,
		)

		report, err = executeExperiment(ctx, client, chatCfg, target, buckets, stats, opts, styleName, styleGuidance, catchupToneName, catchupGuidance)
		if err != nil {
			return err
		}
	}

	md := RenderMarkdown(report)
	if opts.outPath != "" {
		if err := writeOutputFile(opts.outPath, []byte(md)); err != nil {
			return fmt.Errorf("write markdown report: %w", err)
		}
		fmt.Printf("\nWrote Markdown report: %s\n", opts.outPath)
	}
	if opts.jsonOutPath != "" {
		encoded, err := json.MarshalIndent(report, "", "  ")
		if err != nil {
			return fmt.Errorf("marshal JSON report: %w", err)
		}
		if err := writeOutputFile(opts.jsonOutPath, encoded); err != nil {
			return fmt.Errorf("write JSON report: %w", err)
		}
		fmt.Printf("Wrote JSON report: %s\n", opts.jsonOutPath)
	}

	if opts.outPath == "" {
		fmt.Println("\n" + md)
	} else {
		printFunHighlights(report)
	}
	return nil
}

func printStyles() {
	fmt.Println("Built-in summarization & !catchup tone presets:")
	for _, s := range BuiltinStyles() {
		aliases := "-"
		if len(s.Aliases) > 0 {
			aliases = strings.Join(s.Aliases, ", ")
		}
		fmt.Printf("  - %-18s | aliases: %-24s | %s\n", s.Name, aliases, s.Description)
	}
}

func handleListModels(ctx context.Context, client *OllamaClient, baseURL string) error {
	tags, running, err := client.ListModels(ctx)
	if err != nil {
		return err
	}
	fmt.Printf("Ollama server: %s\n\nAvailable models (%d):\n", baseURL, len(tags))
	for _, m := range tags {
		gb := float64(m.Size) / (1024 * 1024 * 1024)
		fmt.Printf("  - %-18s | %-6s | %-6s | %.2f GiB | caps=%v\n",
			m.Name, m.Details.ParameterSize, m.Details.QuantizationLevel, gb, m.Capabilities)
	}
	fmt.Printf("\nCurrently loaded in VRAM (%d):\n", len(running))
	for _, r := range running {
		vramGiB := float64(r.SizeVRAM) / (1024 * 1024 * 1024)
		fmt.Printf("  - %-18s | vram=%.2f GiB | num_ctx=%d | expires=%s\n",
			r.Name, vramGiB, r.ContextLength, r.ExpiresAt)
	}
	return nil
}

func printSessions(sessions []SessionInfo) {
	fmt.Println("Recent TownCrier sessions:")
	for _, s := range sessions {
		endStr := "ACTIVE"
		durStr := "-"
		if !s.EndedAt.IsZero() {
			endStr = s.EndedAt.Format("15:04:05")
			durStr = s.EndedAt.Sub(s.StartedAt).Round(time.Minute).String()
		}
		fmt.Printf("  id=%-4d | %s -> %s (%-7s) | total=%-4d (chat=%-3d stt=%-3d alerts=%-2d) | %s\n",
			s.ID,
			s.StartedAt.Format("2006-01-02 15:04"),
			endStr,
			durStr,
			s.TotalEvents,
			s.ChatEvents,
			s.STTEvents,
			s.AlertEvents,
			strings.Join(s.Platforms, ","),
		)
	}
}

func selectSession(sessions []SessionInfo, requestedID int64) (SessionInfo, error) {
	if requestedID <= 0 {
		return sessions[0], nil
	}
	for _, s := range sessions {
		if s.ID == requestedID {
			return s, nil
		}
	}
	return SessionInfo{}, fmt.Errorf("session #%d not found", requestedID)
}

func reSynthesizeFromJSON(
	ctx context.Context,
	client *OllamaClient,
	cfg ChatConfig,
	opts cliOptions,
	styleName, styleGuidance, catchupToneName, catchupGuidance string,
) (*ExperimentReport, error) {
	raw, err := os.ReadFile(opts.fromJSON)
	if err != nil {
		return nil, fmt.Errorf("read -from-json %s: %w", opts.fromJSON, err)
	}
	var report ExperimentReport
	if err := json.Unmarshal(raw, &report); err != nil {
		return nil, fmt.Errorf("parse -from-json %s: %w", opts.fromJSON, err)
	}
	if len(report.Windows) == 0 {
		return nil, fmt.Errorf("%s contains 0 windows", opts.fromJSON)
	}

	if cleanOverride := sanitizeUntrustedText(opts.streamer, 64); cleanOverride != "" {
		report.Session.StreamerName = cleanOverride
	} else if report.Session.StreamerName == "" && len(report.Session.Channels) > 0 {
		report.Session.StreamerName = sanitizeUntrustedText(report.Session.Channels[0], 64)
	}
	report.GeneratedAt = time.Now()
	report.Model = opts.model
	report.OllamaURL = opts.ollamaURL
	report.NumCtx = opts.numCtx
	report.Think = opts.think
	report.Style = styleName
	report.CatchupTone = catchupToneName
	report.Chapters = ""
	report.Highlights = ""
	report.CatchupMid = ""
	report.CatchupEnd = ""

	fmt.Printf("Loaded %d cached windows for Session #%d | model=%s | style=%s | catchup_tone=%s\n",
		len(report.Windows), report.Session.ID, opts.model, styleName, catchupToneName)

	runStart := time.Now()
	if err := runSyntheses(ctx, client, cfg, &report, opts, styleGuidance, catchupToneName, catchupGuidance); err != nil {
		return nil, err
	}
	report.TotalWallSec = time.Since(runStart).Seconds()
	return &report, nil
}

func executeExperiment(
	ctx context.Context,
	client *OllamaClient,
	cfg ChatConfig,
	session SessionInfo,
	buckets []Bucket,
	stats SessionStats,
	opts cliOptions,
	styleName, styleGuidance, catchupToneName, catchupGuidance string,
) (*ExperimentReport, error) {
	runStart := time.Now()
	windows := make([]WindowResult, 0, len(buckets))
	var rollingNonEmpty []WindowResult
	schema := WindowSummarySchema()
	windowStyleGuidance := ""
	if opts.styleWindows {
		windowStyleGuidance = styleGuidance
	}

	var (
		llmCalls     int
		sumWall      float64
		minWall      float64
		maxWall      float64
		sumTokPerSec float64
		tokSamples   int
	)

	for _, b := range buckets {
		wallRange := fmt.Sprintf("%s-%s", b.StartTime.Format("15:04"), b.EndTime.Format("15:04"))
		elapsedStart := formatElapsed(b.ElapsedStart)
		elapsedRange := fmt.Sprintf("%s-%s", elapsedStart, formatElapsed(b.ElapsedEnd))

		if strings.TrimSpace(b.Transcript) == "" {
			wr := WindowResult{
				Index:        b.Index,
				WallRange:    wallRange,
				ElapsedRange: elapsedRange,
				ElapsedStart: elapsedStart,
				BotCount:     b.BotCount,
				Idle:         true,
				Result: WindowSummary{
					Headline:  "Quiet / Idle",
					Summary:   "No streamer speech or chat activity recorded.",
					Topics:    []string{"idle"},
					Vibe:      "quiet",
					ClipScore: 1,
				},
			}
			windows = append(windows, wr)
			fmt.Printf("  [%02d] %s (%s) | quiet/idle (skipped LLM)\n", b.Index, elapsedStart, wallRange)
			continue
		}

		var history []WindowResult
		if opts.contextWindows > 0 && len(rollingNonEmpty) > 0 {
			start := max(len(rollingNonEmpty)-opts.contextWindows, 0)
			history = rollingNonEmpty[start:]
		}

		var summary WindowSummary
		metrics, err := client.ChatJSONSchema(ctx, cfg, BuildWindowMessages(b, history, session.StreamerName, windowStyleGuidance), schema, &summary)
		if err != nil {
			return nil, fmt.Errorf("summarize bucket %d (%s): %w", b.Index, elapsedStart, err)
		}
		SanitizeWindowSummary(&summary)

		wr := WindowResult{
			Index:        b.Index,
			WallRange:    wallRange,
			ElapsedRange: elapsedRange,
			ElapsedStart: elapsedStart,
			STTCount:     b.STTCount,
			ChatCount:    b.ChatCount,
			BotCount:     b.BotCount,
			AlertCount:   b.AlertCount,
			Result:       summary,
			Metrics:      metrics,
		}
		windows = append(windows, wr)
		rollingNonEmpty = append(rollingNonEmpty, wr)

		llmCalls++
		sumWall += metrics.WallSeconds
		if llmCalls == 1 || metrics.WallSeconds < minWall {
			minWall = metrics.WallSeconds
		}
		if metrics.WallSeconds > maxWall {
			maxWall = metrics.WallSeconds
		}
		if metrics.TokensPerSec > 0 {
			sumTokPerSec += metrics.TokensPerSec
			tokSamples++
		}

		fmt.Printf("  [%02d] %s (%s) | mic=%2d chat=%2d | clip=%d/5 | %.2fs (%.1f tok/s) | %s\n",
			b.Index, elapsedStart, wallRange, b.STTCount, b.ChatCount,
			summary.ClipScore, metrics.WallSeconds, metrics.TokensPerSec, summary.Headline)
	}

	report := &ExperimentReport{
		GeneratedAt:    time.Now(),
		Session:        session,
		Model:          opts.model,
		OllamaURL:      opts.ollamaURL,
		WindowDuration: opts.window.String(),
		NumCtx:         opts.numCtx,
		Think:          opts.think,
		Style:          styleName,
		CatchupTone:    catchupToneName,
		Stats:          stats,
		Windows:        windows,
		MinWindowSec:   minWall,
		MaxWindowSec:   maxWall,
	}
	if llmCalls > 0 {
		report.AvgWindowSec = sumWall / float64(llmCalls)
	}
	if tokSamples > 0 {
		report.AvgTokPerSec = sumTokPerSec / float64(tokSamples)
	}

	if err := runSyntheses(ctx, client, cfg, report, opts, styleGuidance, catchupToneName, catchupGuidance); err != nil {
		return nil, err
	}

	report.TotalWallSec = time.Since(runStart).Seconds()
	return report, nil
}

func runSyntheses(
	ctx context.Context,
	client *OllamaClient,
	cfg ChatConfig,
	report *ExperimentReport,
	opts cliOptions,
	styleGuidance, catchupToneName, catchupGuidance string,
) error {
	modes := parseModes(opts.modes)
	if slices.Contains(modes, "chapters") {
		fmt.Println("\nSynthesizing Stream Notes & Chapters...")
		txt, m, err := client.ChatText(ctx, cfg, BuildChaptersMessages(report.Session, report.Windows, styleGuidance))
		if err != nil {
			return fmt.Errorf("synthesize chapters: %w", err)
		}
		report.Chapters = SanitizeMarkdownOutput(txt)
		fmt.Printf("  -> Chapters done in %.2fs (%.1f tok/s)\n", m.WallSeconds, m.TokensPerSec)
	}
	if slices.Contains(modes, "highlights") {
		fmt.Println("Synthesizing Chat Highlights, Awards & Clip Radar...")
		txt, m, err := client.ChatText(ctx, cfg, BuildHighlightsMessages(report.Session, report.Stats, report.Windows, styleGuidance))
		if err != nil {
			return fmt.Errorf("synthesize highlights: %w", err)
		}
		report.Highlights = SanitizeMarkdownOutput(txt)
		fmt.Printf("  -> Highlights done in %.2fs (%.1f tok/s)\n", m.WallSeconds, m.TokensPerSec)
	}
	if slices.Contains(modes, "catchup") {
		fmt.Printf("Synthesizing Live !catchup TL;DRs (tone=%s)...\n", catchupToneName)
		midIdx := max(len(report.Windows)/2, 1)
		midTxt, m1, err := client.ChatText(ctx, cfg, BuildCatchupMessages("Mid-Stream Check-in", report.Session, report.Windows[:midIdx], catchupToneName, catchupGuidance))
		if err != nil {
			return fmt.Errorf("synthesize mid catchup: %w", err)
		}
		endTxt, m2, err := client.ChatText(ctx, cfg, BuildCatchupMessages("End-of-Stream Recap", report.Session, report.Windows, catchupToneName, catchupGuidance))
		if err != nil {
			return fmt.Errorf("synthesize end catchup: %w", err)
		}
		report.CatchupMid = SanitizeChatSafe(midTxt, 380)
		report.CatchupEnd = SanitizeChatSafe(endTxt, 380)
		fmt.Printf("  -> !catchup done in %.2fs + %.2fs\n", m1.WallSeconds, m2.WallSeconds)
	}
	return nil
}

func parseModes(raw string) []string {
	trimmed := strings.ToLower(strings.TrimSpace(raw))
	if trimmed == "" || trimmed == "none" {
		return nil
	}
	parts := strings.Split(trimmed, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		if c := strings.TrimSpace(p); c != "" {
			out = append(out, c)
		}
	}
	return out
}

func writeOutputFile(path string, data []byte) error {
	dir := filepath.Dir(path)
	if dir != "." && dir != "" {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return err
		}
	}
	return os.WriteFile(path, data, 0o644)
}

func printFunHighlights(r *ExperimentReport) {
	fmt.Printf("\nDone in %.2fs (avg %.2fs/window, %.1f tok/s)\n", r.TotalWallSec, r.AvgWindowSec, r.AvgTokPerSec)
	if r.CatchupMid != "" {
		fmt.Printf("\n[!catchup (%s) mid-stream] %s\n", r.CatchupTone, r.CatchupMid)
	}
	if r.CatchupEnd != "" {
		fmt.Printf("[!catchup (%s) end-of-stream] %s\n", r.CatchupTone, r.CatchupEnd)
	}
	if r.Chapters != "" {
		fmt.Printf("\n%s\n", r.Chapters)
	}
	if r.Highlights != "" {
		fmt.Printf("\n%s\n", r.Highlights)
	}
}
