// SPDX-License-Identifier: AGPL-3.0-only

//go:build !wasip1

package main

import (
	"encoding/json"
	"fmt"
	"maps"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mrpoundsign/TownCrier/pkg/pluginsdk"
	"github.com/mrpoundsign/TownCrier/pkg/pluginv1"
)

type mockHostHarness struct {
	t        *testing.T
	hostConn net.Conn
	plug     *sessionSummaryPlugin
	ackCh    chan *pluginv1.PluginEnvelope
	writeMu  sync.Mutex
	reqSeq   atomic.Uint64

	mu              sync.Mutex
	kv              map[string][]byte
	settings        *pluginv1.SettingsMap
	viewerNicknames map[string]string
	sessions        []*pluginv1.StreamSessionInfo
	entriesNewest   []*pluginv1.EventLogEntry
	themeVars       map[string]string
	exportDir       string
	customDir       string
	llmCalls        []*pluginv1.LLMChatRequest
	llmHandler      func(callIdx int, req *pluginv1.LLMChatRequest) string
	llmHandlerErr   func(callIdx int, req *pluginv1.LLMChatRequest) (string, *pluginv1.APIError)
	savedFiles      map[string][]byte
	triggers        []string
}

func newMockHostHarness(t *testing.T, initialSettings *pluginv1.SettingsMap) *mockHostHarness {
	t.Helper()
	hostConn, pluginConn := net.Pipe()
	plug := newSessionSummaryPlugin()
	h := &mockHostHarness{
		t:          t,
		hostConn:   hostConn,
		plug:       plug,
		ackCh:      make(chan *pluginv1.PluginEnvelope, 16),
		kv:         make(map[string][]byte),
		settings:   initialSettings,
		exportDir:  filepath.Join(t.TempDir(), "exports"),
		customDir:  filepath.Join(t.TempDir(), "endstream"),
		savedFiles: make(map[string][]byte),
		themeVars: map[string]string{
			"--tc-bg":           "rgba(99, 3, 13, 1.00)",
			"--tc-border":       "rgba(96, 16, 16, 0.65)",
			"--tc-border-width": "1px",
			"--tc-accent":       "#ffffff",
			"--tc-text":         "#ffffff",
			"--tc-radius":       "11px",
			"--tc-font-scale":   "0.94",
		},
	}

	serveDone := make(chan error, 1)
	go func() {
		serveDone <- pluginsdk.ServeConn(pluginConn, plug)
	}()

	readerDone := make(chan struct{})
	go func() {
		defer close(readerDone)
		for {
			var pEnv pluginv1.PluginEnvelope
			if err := pluginsdk.ReadFrame(hostConn, &pEnv); err != nil {
				return
			}
			h.handleEnvelope(&pEnv)
		}
	}()

	t.Cleanup(func() {
		_ = h.sendAndWaitAck(&pluginv1.HostEnvelope{
			Payload: &pluginv1.HostEnvelope_Shutdown{Shutdown: &pluginv1.ShutdownRequest{}},
		})
		_ = pluginConn.Close()
		_ = hostConn.Close()
		if err := <-serveDone; err != nil {
			t.Logf("serveDone exited with: %v", err)
		}
		<-readerDone
	})

	return h
}

func (h *mockHostHarness) sendToPlugin(env *pluginv1.HostEnvelope) {
	if env.RequestId == 0 {
		env.RequestId = h.reqSeq.Add(1)
	}
	h.writeMu.Lock()
	defer h.writeMu.Unlock()
	if err := pluginsdk.WriteFrame(h.hostConn, env); err != nil {
		h.t.Fatalf("WriteFrame failed: %v", err)
	}
}

func (h *mockHostHarness) sendAndWaitAck(env *pluginv1.HostEnvelope) *pluginv1.PluginEnvelope {
	h.sendToPlugin(env)
	select {
	case resp := <-h.ackCh:
		return resp
	case <-time.After(5 * time.Second):
		h.t.Fatalf("timed out waiting for response to %T", env.Payload)
		return nil
	}
}

func (h *mockHostHarness) handleEnvelope(pEnv *pluginv1.PluginEnvelope) {
	reply := func(resp *pluginv1.HostCallResponse) {
		h.sendToPlugin(&pluginv1.HostEnvelope{
			RequestId: pEnv.GetRequestId(),
			Payload:   &pluginv1.HostEnvelope_HostCallResponse{HostCallResponse: resp},
		})
	}

	switch pay := pEnv.Payload.(type) {
	case *pluginv1.PluginEnvelope_Log, *pluginv1.PluginEnvelope_SetTimer:
		reply(&pluginv1.HostCallResponse{Ok: true})
	case *pluginv1.PluginEnvelope_GetGlobalSettings:
		h.mu.Lock()
		gs := h.settings
		h.mu.Unlock()
		reply(&pluginv1.HostCallResponse{
			Ok:     true,
			Result: &pluginv1.HostCallResponse_GlobalSettings{GlobalSettings: &pluginv1.GetGlobalSettingsResponse{Settings: gs}},
		})
	case *pluginv1.PluginEnvelope_SaveGlobalSettings:
		h.mu.Lock()
		// Host preserves FILE settings against guest writes.
		prevPath := pluginsdk.GetSettingString(h.settings, "end_stream_output_path", "")
		h.settings = pay.SaveGlobalSettings.GetSettings()
		if prevPath != "" {
			pluginsdk.SetSettingString(h.settings, "end_stream_output_path", prevPath)
		}
		h.mu.Unlock()
		reply(&pluginv1.HostCallResponse{Ok: true})
	case *pluginv1.PluginEnvelope_GetChatFilterConfig:
		h.mu.Lock()
		nicks := maps.Clone(h.viewerNicknames)
		h.mu.Unlock()
		reply(&pluginv1.HostCallResponse{
			Ok:     true,
			Result: &pluginv1.HostCallResponse_ChatFilterConfig{ChatFilterConfig: &pluginv1.GetChatFilterConfigResponse{ViewerNicknames: nicks}},
		})
	case *pluginv1.PluginEnvelope_ListSessions:
		h.mu.Lock()
		sess := slices.Clone(h.sessions)
		h.mu.Unlock()
		reply(&pluginv1.HostCallResponse{
			Ok:     true,
			Result: &pluginv1.HostCallResponse_ListSessions{ListSessions: &pluginv1.ListSessionsResponse{Sessions: sess}},
		})
	case *pluginv1.PluginEnvelope_QueryEventLogs:
		req := pay.QueryEventLogs
		h.mu.Lock()
		var out []*pluginv1.EventLogEntry
		lim := int(req.GetLimit())
		if lim <= 0 {
			lim = 500
		}
		for _, e := range h.entriesNewest {
			if req.GetSessionId() > 0 && e.GetSessionId() != req.GetSessionId() {
				continue
			}
			ts := e.GetCreatedAtUnixMs()
			if req.GetFromUnixMs() > 0 && ts < req.GetFromUnixMs() {
				continue
			}
			if req.GetToUnixMs() > 0 && ts > req.GetToUnixMs() {
				continue
			}
			out = append(out, e)
			if len(out) >= lim {
				break
			}
		}
		h.mu.Unlock()
		reply(&pluginv1.HostCallResponse{
			Ok:     true,
			Result: &pluginv1.HostCallResponse_QueryEventLogs{QueryEventLogs: &pluginv1.QueryEventLogsResponse{Entries: out}},
		})
	case *pluginv1.PluginEnvelope_KvGet:
		h.mu.Lock()
		val, found := h.kv[pay.KvGet.GetKey()]
		h.mu.Unlock()
		reply(&pluginv1.HostCallResponse{
			Ok:     true,
			Result: &pluginv1.HostCallResponse_KvGet{KvGet: &pluginv1.KVGetResponse{Found: found, Value: slices.Clone(val)}},
		})
	case *pluginv1.PluginEnvelope_KvSet:
		h.mu.Lock()
		h.kv[pay.KvSet.GetKey()] = slices.Clone(pay.KvSet.GetValue())
		h.mu.Unlock()
		reply(&pluginv1.HostCallResponse{Ok: true})
	case *pluginv1.PluginEnvelope_KvDelete:
		h.mu.Lock()
		delete(h.kv, pay.KvDelete.GetKey())
		h.mu.Unlock()
		reply(&pluginv1.HostCallResponse{Ok: true})
	case *pluginv1.PluginEnvelope_GetOverlayTheme:
		h.mu.Lock()
		vars := h.themeVars
		h.mu.Unlock()
		reply(&pluginv1.HostCallResponse{
			Ok:     true,
			Result: &pluginv1.HostCallResponse_OverlayTheme{OverlayTheme: &pluginv1.GetOverlayThemeResponse{CssVars: vars}},
		})
	case *pluginv1.PluginEnvelope_SaveExportFile:
		req := pay.SaveExportFile
		dir := h.exportDir
		if req.GetTargetSettingKey() == "end_stream_output_path" {
			h.mu.Lock()
			if custom := pluginsdk.GetSettingString(h.settings, "end_stream_output_path", ""); custom != "" {
				dir = custom
			}
			h.mu.Unlock()
		}
		if err := os.MkdirAll(dir, 0o755); err != nil {
			h.t.Fatalf("MkdirAll: %v", err)
		}
		dst := filepath.Join(dir, filepath.Base(req.GetFilename()))
		if err := os.WriteFile(dst, req.GetData(), 0o600); err != nil {
			h.t.Fatalf("WriteFile: %v", err)
		}
		h.mu.Lock()
		h.savedFiles[filepath.Base(req.GetFilename())] = slices.Clone(req.GetData())
		h.mu.Unlock()
		reply(&pluginv1.HostCallResponse{
			Ok:     true,
			Result: &pluginv1.HostCallResponse_SaveExportFile{SaveExportFile: &pluginv1.SaveExportFileResponse{SavedPath: dst}},
		})
	case *pluginv1.PluginEnvelope_EmitTrigger:
		h.mu.Lock()
		h.triggers = append(h.triggers, pay.EmitTrigger.GetTriggerId())
		h.mu.Unlock()
		reply(&pluginv1.HostCallResponse{Ok: true})
	case *pluginv1.PluginEnvelope_LlmChat:
		req := pay.LlmChat
		h.mu.Lock()
		idx := len(h.llmCalls)
		h.llmCalls = append(h.llmCalls, req)
		handler := h.llmHandler
		handlerErr := h.llmHandlerErr
		h.mu.Unlock()
		content := ""
		var apiErr *pluginv1.APIError
		if handlerErr != nil {
			content, apiErr = handlerErr(idx, req)
		} else if handler != nil {
			content = handler(idx, req)
		}
		if apiErr != nil {
			reply(&pluginv1.HostCallResponse{Ok: false, Error: apiErr})
			break
		}
		reply(&pluginv1.HostCallResponse{
			Ok:     true,
			Result: &pluginv1.HostCallResponse_LlmChat{LlmChat: &pluginv1.LLMChatResponse{Content: content, Model: "mock-llm"}},
		})
	default:
		h.ackCh <- pEnv
	}
}

func (h *mockHostHarness) initPlugin(tzName string, utcOffSec int32) {
	ack := h.sendAndWaitAck(&pluginv1.HostEnvelope{
		Payload: &pluginv1.HostEnvelope_Init{
			Init: &pluginv1.InitRequest{
				HostAppVersion:       "test",
				HostTzName:           tzName,
				HostUtcOffsetSeconds: utcOffSec,
			},
		},
	})
	if !ack.GetAck().GetOk() {
		h.t.Fatalf("Init failed: %v", ack.GetAck().GetError())
	}
}

func TestPaginatedFetchAndFullRecapAcrossOBSRestart(t *testing.T) {
	// Session starting 2026-12-11 21:37:20 PST (-08:00), lasting ~82 minutes, with an OBS restart gap.
	baseStartMs := time.Date(2026, 12, 11, 21, 37, 20, 0, time.FixedZone("PST", -8*3600)).UnixMilli()
	settings := pluginsdk.EnsureSettingsMap(nil)
	pluginsdk.SetSettingString(settings, "streamer_name", "mrpoundsign")
	pluginsdk.SetSettingString(settings, "default_style", "dry-sarcasm")
	pluginsdk.SetSettingNumber(settings, "window_minutes", 5)
	pluginsdk.SetSettingString(settings, "end_stream_format", "both")

	h := newMockHostHarness(t, settings)
	pluginsdk.SetSettingString(settings, "end_stream_output_path", h.customDir)
	h.sessions = []*pluginv1.StreamSessionInfo{
		{
			Id:              36,
			StartedAtUnixMs: baseStartMs,
			Channels:        []string{"mrpoundsign"},
		},
	}

	// Build 1,100 events newest-first spanning 82 minutes, with a 130s OBS restart gap around +28m..+30m.
	var newest []*pluginv1.EventLogEntry
	// +80m..+31m (Segment 2 after OBS restart at +30m10s)
	seg2Start := baseStartMs + 30*60*1000 + 20*1000
	for i := 599; i >= 0; i-- {
		ts := seg2Start + int64(i)*5000 // spans ~50 min
		kind := "stt"
		user := ""
		text := fmt.Sprintf("Second segment debugging step %d", i)
		if i%4 == 0 {
			kind = "message"
			user = "dark_3rd_dimension"
			if i%8 == 0 {
				user = "KarenChauDesigns"
			}
			text = fmt.Sprintf("Chat reaction %d", i)
		}
		newest = append(newest, &pluginv1.EventLogEntry{
			Id:              fmt.Sprintf("s2-%d", i),
			SessionId:       36,
			Kind:            kind,
			UserName:        user,
			DisplayName:     user,
			RawText:         text,
			CreatedAtUnixMs: ts,
		})
	}
	// Segment 1: +3m..+28m (25m)
	seg1First := baseStartMs + 3*60*1000
	for i := 499; i >= 0; i-- {
		ts := seg1First + int64(i)*3000 // spans 25 min -> ends at +28m00s, leaving 140s gap to seg2Start!
		kind := "stt"
		user := ""
		text := fmt.Sprintf("First segment setup line %d", i)
		if i%10 == 0 {
			kind = "message"
			user = "KarenChauDesigns"
			text = "Music is too loud!"
		}
		newest = append(newest, &pluginv1.EventLogEntry{
			Id:              fmt.Sprintf("s1-%d", i),
			SessionId:       36,
			Kind:            kind,
			UserName:        user,
			DisplayName:     user,
			RawText:         text,
			CreatedAtUnixMs: ts,
		})
	}
	h.entriesNewest = newest

	// Seed an old single Window #0 in KV (simulating what happened last night).
	seedState := sessionState{
		SessionID:            36,
		SessionStartMs:       seg1First, // drifted late! Should get corrected back to baseStartMs
		LastSummarizedUnixMs: seg1First + 8*60*1000,
		NextWindowIndex:      1,
		StreamerName:         "mrpoundsign",
		Windows: []StoredWindow{
			{
				Index:        0,
				StartUnixMs:  seg1First,
				EndUnixMs:    seg1First + 8*60*1000,
				ElapsedStart: "0:00:00",
				ElapsedRange: "0:00:00-0:15:00",
				STTCount:     50,
				ChatCount:    10,
				Result: WindowSummary{
					Headline:  "Early Setup",
					Summary:   "mrpoundsign started setting up the LLM bot.",
					ClipScore: 3,
				},
			},
		},
		ChatterCounts: map[string]int{"KarenChauDesigns": 10},
	}
	rawSeed, _ := json.Marshal(seedState)
	h.kv[sessionKVKey(36)] = rawSeed

	var sawRecapPrompt string
	var sawChaptersPrompt string
	var sawHighlightsPrompt string
	h.llmHandler = func(_ int, req *pluginv1.LLMChatRequest) string {
		sys := req.GetMessages()[0].GetContent()
		usr := req.GetMessages()[len(req.GetMessages())-1].GetContent()
		switch {
		case strings.Contains(sys, "JSON object matching the schema"):
			return `{"headline":"Coding Window","summary":"mrpoundsign kept iterating with chat.","topics":["dev"],"vibe":"chill","notable_moment":"Second segment debugging step","clip_score":4}`
		case strings.Contains(sys, "running \"Story So Far\""):
			return "mrpoundsign spent Segment 1 fixing audio with KarenChauDesigns, restarted OBS, and continued coding with dark_3rd_dimension."
		case strings.Contains(sys, "End-Stream Scene"):
			sawRecapPrompt = usr
			return "mrpoundsign spent 82 minutes wrangling OBS restarts, silent music bugs, and local LLM summaries.\n\nKarenChauDesigns kept warning about the audio while dark_3rd_dimension fueled nonstop chat chaos until the raid."
		case strings.Contains(sys, "post-stream notes"):
			sawChaptersPrompt = usr
			return "### Chapters\n- 0:03:00 (9:40 PM) — Early Setup\n- 0:00:00 (10:07 PM) — Part 2 Debugging"
		case strings.Contains(sys, "community recap host"):
			sawHighlightsPrompt = usr
			return "### Running Gags & Best Exchanges\n- Music volume checks\n\n### Chatter Awards\n- dark_3rd_dimension\n- KarenChauDesigns\n\n### Top 5 Clip Radar\n1. [0:00:00 (10:07 PM)] — OBS restart recovery"
		default:
			return "Summary output."
		}
	}

	h.initPlugin("PST", -8*3600)

	// Run actionCatchup once first to verify auto-advancing completed windows.
	cResp := h.sendAndWaitAck(&pluginv1.HostEnvelope{
		Payload: &pluginv1.HostEnvelope_RunAction{
			RunAction: &pluginv1.RunActionRequest{ActionId: "catchup"},
		},
	}).GetRunActionResponse()
	if cResp.GetError() != nil {
		t.Fatalf("catchup error: %v", cResp.GetError())
	}
	if wc := parseInt64Arg(cResp.GetUpdatedArgs(), "window_count", 0); wc < 3 {
		t.Fatalf("expected actionCatchup to auto-advance windows (got %d)", wc)
	}

	// Now run Test Generate button via OnConfigAction (generates full backfill + End-Stream files + status info).
	btnAck := h.sendAndWaitAck(&pluginv1.HostEnvelope{
		Payload: &pluginv1.HostEnvelope_OnConfigAction{
			OnConfigAction: &pluginv1.OnConfigActionRequest{
				ActionKey: "test_generate_last_session",
				Settings:  settings,
			},
		},
	}).GetAck()
	if !btnAck.GetOk() {
		t.Fatalf("OnConfigAction failed: %v", btnAck.GetError())
	}

	// Verify pagination read all 1,100 events and backfilled across BOTH segments!
	if !strings.Contains(sawRecapPrompt, "VERIFIED TOP CHATTERS:") || !strings.Contains(sawRecapPrompt, "KarenChauDesigns:") || !strings.Contains(sawRecapPrompt, "Second segment debugging step") {
		t.Fatalf("expected top chatters and notable moments in recap prompt:\n%s", sawRecapPrompt)
	}
	if !strings.Contains(sawChaptersPrompt, "Segment 2 (VOD Part 2") || !strings.Contains(sawChaptersPrompt, "9:40 PM") {
		t.Fatalf("expected multi-segment VOD + local clock times in chapters prompt:\n%s", sawChaptersPrompt)
	}
	if !strings.Contains(sawHighlightsPrompt, "dark_3rd_dimension: ") || !strings.Contains(sawHighlightsPrompt, "KarenChauDesigns: ") {
		t.Fatalf("expected full-session chatter counts in highlights prompt:\n%s", sawHighlightsPrompt)
	}

	// Verify End-Stream HTML and TXT files contain ONLY the paragraph summary and host theme CSS vars.
	htmlBytes := h.savedFiles["end_stream_summary.html"]
	txtBytes := h.savedFiles["end_stream_summary.txt"]
	if len(htmlBytes) == 0 || len(txtBytes) == 0 {
		t.Fatalf("expected end_stream_summary.html and .txt to be saved, got keys: %v", slices.Collect(func(yield func(string) bool) {
			for k := range h.savedFiles {
				if !yield(k) {
					return
				}
			}
		}))
	}
	htmlStr := string(htmlBytes)
	if !strings.Contains(htmlStr, "rgba(99, 3, 13, 1.00)") || strings.Contains(htmlStr, "### Chapters") || strings.Count(htmlStr, `<p class="recap">`) != 2 {
		t.Fatalf("unexpected End-Stream HTML content:\n%s", htmlStr)
	}
	if strings.Contains(string(txtBytes), "###") {
		t.Fatalf("expected End-Stream TXT to be paragraph-only:\n%s", string(txtBytes))
	}

	// Verify Full Markdown export has Session header metadata, Stream Recap, both segments, Chapters, and Running Gags.
	mdBytes := h.savedFiles["session_36_summary_dry-sarcasm.md"]
	mdStr := string(mdBytes)
	if !strings.Contains(mdStr, "Stream Segments (OBS Restart)") || !strings.Contains(mdStr, "Broadcast Time:") || !strings.Contains(mdStr, "### Stream Recap") || !strings.Contains(mdStr, "### Chapters") || !strings.Contains(mdStr, "### Running Gags") {
		t.Fatalf("expected session header, recap, chapters, and highlights in Markdown:\n%s", mdStr)
	}

	// Verify end_stream_status InfoValue was persisted via SaveGlobalSettings.
	if statusTxt := infoTextForTest(h.settings.GetValues()["end_stream_status"]); !strings.Contains(statusTxt, "Session #36") {
		t.Fatalf("expected updated end_stream_status, got %q", statusTxt)
	}
}

func TestGenerateRecapOnlyModeWritesEndStreamFast(t *testing.T) {
	baseStartMs := time.Date(2026, 12, 11, 21, 0, 0, 0, time.FixedZone("PST", -8*3600)).UnixMilli()
	settings := pluginsdk.EnsureSettingsMap(nil)
	pluginsdk.SetSettingString(settings, "streamer_name", "mrpoundsign")
	pluginsdk.SetSettingString(settings, "end_stream_format", "html")

	h := newMockHostHarness(t, settings)
	h.sessions = []*pluginv1.StreamSessionInfo{{Id: 40, StartedAtUnixMs: baseStartMs, Channels: []string{"mrpoundsign"}}}
	seed := sessionState{
		SessionID:            40,
		SessionStartMs:       baseStartMs,
		LastSummarizedUnixMs: baseStartMs + 5*60*1000,
		StreamerName:         "mrpoundsign",
		Windows: []StoredWindow{
			{
				Index: 0, StartUnixMs: baseStartMs, EndUnixMs: baseStartMs + 5*60*1000,
				ElapsedStart: "0:00:00", ElapsedRange: "0:00:00-0:05:00",
				Result: WindowSummary{Headline: "Coding", Summary: "Built OBS outro card.", NotableMoment: "KarenChauDesigns cheered the clean layout.", ClipScore: 4},
			},
		},
		ChatterCounts: map[string]int{"KarenChauDesigns": 5},
	}
	raw, _ := json.Marshal(seed)
	h.kv[sessionKVKey(40)] = raw

	var recapUsr string
	h.llmHandler = func(_ int, req *pluginv1.LLMChatRequest) string {
		if strings.Contains(req.GetMessages()[0].GetContent(), "End-Stream Scene") {
			recapUsr = req.GetMessages()[len(req.GetMessages())-1].GetContent()
			return "mrpoundsign wrapped up the End-Stream scene integration cleanly <script>alert(1)</script>.\n\nKarenChauDesigns cheered the clean layout from chat."
		}
		return "ok"
	}

	h.initPlugin("PST", -8*3600)
	args := pluginsdk.EnsureActionArgs(nil)
	pluginsdk.SetArgString(args, "mode", "recap_only")
	resp := h.sendAndWaitAck(&pluginv1.HostEnvelope{
		Payload: &pluginv1.HostEnvelope_RunAction{
			RunAction: &pluginv1.RunActionRequest{ActionId: "generate_recap", Args: args},
		},
	}).GetRunActionResponse()
	if resp.GetError() != nil {
		t.Fatalf("recap_only error: %v", resp.GetError())
	}
	if len(h.llmCalls) != 1 {
		t.Fatalf("expected exactly 1 fast LLM call for recap_only, got %d", len(h.llmCalls))
	}
	if !strings.Contains(recapUsr, "VERIFIED TOP CHATTERS:") || !strings.Contains(recapUsr, "KarenChauDesigns: 5 msgs") || !strings.Contains(recapUsr, "KarenChauDesigns cheered the clean layout.") {
		t.Fatalf("expected top chatters and notable moment in recap_only prompt:\n%s", recapUsr)
	}
	htmlOut := string(h.savedFiles["end_stream_summary.html"])
	if !strings.Contains(htmlOut, "&lt;script&gt;alert(1)&lt;/script&gt;") {
		t.Fatalf("expected HTML escaping in end_stream_summary.html:\n%s", htmlOut)
	}
	if endPath := pluginsdk.GetArgString(resp.GetUpdatedArgs(), "end_stream_path", ""); !strings.HasSuffix(endPath, "end_stream_summary.html") {
		t.Fatalf("expected end_stream_path action arg, got %q", endPath)
	}
}

func infoTextForTest(sv *pluginv1.SettingValue) string {
	if sv == nil || sv.GetInfoVal() == nil {
		return ""
	}
	return sv.GetInfoVal().GetText()
}

func TestEndedSessionStripsStalePendingEventsAndRetriesContextOverflow(t *testing.T) {
	baseStartMs := time.Date(2026, 12, 11, 21, 37, 20, 0, time.FixedZone("PST", -8*3600)).UnixMilli()
	endedAtMs := baseStartMs + 20*60*1000
	settings := pluginsdk.EnsureSettingsMap(nil)
	pluginsdk.SetSettingString(settings, "streamer_name", "mrpoundsign")
	pluginsdk.SetSettingString(settings, "end_stream_format", "txt")

	h := newMockHostHarness(t, settings)
	h.sessions = []*pluginv1.StreamSessionInfo{
		{
			Id:              36,
			StartedAtUnixMs: baseStartMs,
			EndedAtUnixMs:   endedAtMs,
			Channels:        []string{"mrpoundsign"},
		},
	}

	// Build 25 valid events inside [baseStartMs..endedAtMs] spanning one 10-minute window.
	var newest []*pluginv1.EventLogEntry
	for i := 24; i >= 0; i-- {
		newest = append(newest, &pluginv1.EventLogEntry{
			Id:              fmt.Sprintf("ev-%d", i),
			SessionId:       36,
			Kind:            "stt",
			RawText:         fmt.Sprintf("Debugging issue %d: %s", i, strings.Repeat("details ", 15)),
			CreatedAtUnixMs: baseStartMs + 5*60*1000 + int64(i)*25000,
		})
	}
	h.entriesNewest = newest

	// Seed stale offline events in session:36:pending 14 hours AFTER EndedAtUnixMs (simulating today's bug).
	stalePend := pendingBufferState{
		SessionID:      36,
		SessionStartMs: baseStartMs,
		StreamerName:   "mrpoundsign",
		Events: []BufferedEvent{
			{
				EventID:     "stale-1",
				TimestampMs: endedAtMs + 14*60*60*1000,
				Kind:        "stt",
				Source:      "streamer_mic",
				Text:        "This stale offline sentence must never create VOD Part 2",
			},
		},
	}
	rawPend, _ := json.Marshal(stalePend)
	h.kv[pendingKVKey(36)] = rawPend

	var retriedSmaller bool
	var staleLeaked bool
	var firstWinLen int
	h.llmHandlerErr = func(_ int, req *pluginv1.LLMChatRequest) (string, *pluginv1.APIError) {
		sys := req.GetMessages()[0].GetContent()
		usr := req.GetMessages()[len(req.GetMessages())-1].GetContent()
		if strings.Contains(usr, "This stale offline sentence") {
			staleLeaked = true
		}
		if strings.Contains(sys, "JSON object matching the schema") {
			if firstWinLen == 0 {
				firstWinLen = len(usr)
				return "", &pluginv1.APIError{
					Code:    pluginv1.ErrorCode_ERROR_CODE_INTERNAL,
					Message: `remote llm chat HTTP 400: {"error":"the prompt is longer than the context length currently available to the model"}`,
				}
			}
			if len(usr) < firstWinLen {
				retriedSmaller = true
			}
			return `{"headline":"Session Debugged","summary":"mrpoundsign debugged the plugin cleanly.","topics":["dev"],"vibe":"focused","notable_moment":"Debugging issue","clip_score":4}`, nil
		}
		if strings.Contains(sys, "End-Stream Scene") {
			return "mrpoundsign spent 20 minutes debugging without phantom offline segments.\n\nChat kept him focused while the retry handling kicked in cleanly.", nil
		}
		if strings.Contains(sys, "post-stream notes") {
			return "### Chapters\n- 0:05:00 (9:42 PM) — Debugging", nil
		}
		if strings.Contains(sys, "community recap host") {
			return "### Running Gags & Best Exchanges\n- Debugging loop\n\n### Chatter Awards\n- None\n\n### Top 5 Clip Radar\n1. [0:05:00 (9:42 PM)] — Debugging", nil
		}
		return "ok", nil
	}

	h.initPlugin("PST", -8*3600)
	resp := h.sendAndWaitAck(&pluginv1.HostEnvelope{
		Payload: &pluginv1.HostEnvelope_RunAction{
			RunAction: &pluginv1.RunActionRequest{ActionId: "generate_recap"},
		},
	}).GetRunActionResponse()
	if staleLeaked {
		t.Fatal("stale post-end pending event leaked into LLM prompt")
	}
	if resp.GetError() != nil {
		t.Fatalf("generate_recap error: %v", resp.GetError())
	}
	if !retriedSmaller {
		t.Fatal("expected automatic retry with smaller prompt after HTTP 400 context length error")
	}
	mdOut := string(h.savedFiles["session_36_summary_dry-sarcasm.md"])
	if strings.Contains(mdOut, "Stream Segments (OBS Restart)") || strings.Contains(mdOut, "VOD Part 2") {
		t.Fatalf("expected stale offline events excluded (no phantom OBS restart segment):\n%s", mdOut)
	}
	if _, stillExists := h.kv[pendingKVKey(36)]; stillExists {
		t.Fatal("expected stale session:36:pending key cleared after ended-session backfill")
	}
}

func TestCatchupNicknamesAndSentenceBoundaryWithCatchupLong(t *testing.T) {
	baseStartMs := time.Date(2026, 12, 12, 18, 0, 0, 0, time.FixedZone("PST", -8*3600)).UnixMilli()
	settings := pluginsdk.EnsureSettingsMap(nil)
	pluginsdk.SetSettingString(settings, "streamer_name", "MrPoundsign")

	h := newMockHostHarness(t, settings)
	h.viewerNicknames = map[string]string{
		"karenchaudesigns": "Karen",
	}
	h.sessions = []*pluginv1.StreamSessionInfo{
		{Id: 50, StartedAtUnixMs: baseStartMs, Channels: []string{"MrPoundsign"}},
	}
	seed := sessionState{
		SessionID:            50,
		SessionStartMs:       baseStartMs,
		LastSummarizedUnixMs: baseStartMs + 10*60*1000,
		StreamerName:         "MrPoundsign",
		RunningSummary:       "MrPoundsign spent the evening debugging local LLM summaries with KarenChauDesigns.",
		Windows: []StoredWindow{
			{
				Index: 0, StartUnixMs: baseStartMs, EndUnixMs: baseStartMs + 5*60*1000,
				ElapsedStart: "0:00:00", ElapsedRange: "0:00:00-0:05:00",
				Result: WindowSummary{Headline: "LLM Setup", Summary: "MrPoundsign tuned prompts with KarenChauDesigns.", ClipScore: 3},
			},
			{
				Index: 1, StartUnixMs: baseStartMs + 5*60*1000, EndUnixMs: baseStartMs + 10*60*1000,
				ElapsedStart: "0:05:00", ElapsedRange: "0:05:00-0:10:00",
				Result: WindowSummary{Headline: "Boss Fight", Summary: "MrPoundsign started fighting a new boss.", ClipScore: 4},
			},
		},
		ChatterCounts: map[string]int{"KarenChauDesigns": 12},
	}
	raw, _ := json.Marshal(seed)
	h.kv[sessionKVKey(50)] = raw

	var sawCatchupPrompt string
	longResponse := "MrPoundsign spent the early stream tuning local LLM infrastructure, refining word clouds, and fixing audio ducking while KarenChauDesigns kept testing edge cases in chat. " +
		"After surviving a repeating TTS loop and a strange debate over British melons, he switched over to Path of Exile 2 for a late-night gaming detour. " +
		"Right now he is fighting a tough new boss while KarenChauDesigns, Dark, and the rest of chat cheer on every dodge roll, risky flask use, and near-death escape across the entire arena tonight!"
	if len([]rune(longResponse)) <= maxCatchupChars {
		t.Fatalf("test fixture must exceed maxCatchupChars (%d), got %d", maxCatchupChars, len([]rune(longResponse)))
	}

	h.llmHandler = func(_ int, req *pluginv1.LLMChatRequest) string {
		sawCatchupPrompt = req.GetMessages()[len(req.GetMessages())-1].GetContent()
		return longResponse
	}

	h.initPlugin("PST", -8*3600)
	resp := h.sendAndWaitAck(&pluginv1.HostEnvelope{
		Payload: &pluginv1.HostEnvelope_RunAction{
			RunAction: &pluginv1.RunActionRequest{ActionId: "catchup"},
		},
	}).GetRunActionResponse()
	if resp.GetError() != nil {
		t.Fatalf("catchup error: %v", resp.GetError())
	}

	if !strings.Contains(sawCatchupPrompt, "VIEWER NICKNAMES") || !strings.Contains(sawCatchupPrompt, "KarenChauDesigns -> Karen") {
		t.Fatalf("expected VIEWER NICKNAMES in catchup prompt:\n%s", sawCatchupPrompt)
	}

	out := resp.GetUpdatedArgs()
	shortTxt := pluginsdk.GetArgString(out, "catchup", "")
	longTxt := pluginsdk.GetArgString(out, "catchup_long", "")

	if strings.Contains(shortTxt, "KarenChauDesigns") || strings.Contains(longTxt, "KarenChauDesigns") {
		t.Fatalf("expected KarenChauDesigns replaced with Karen:\nshort=%q\nlong=%q", shortTxt, longTxt)
	}
	if !strings.Contains(shortTxt, "Karen") || !strings.Contains(longTxt, "Karen") {
		t.Fatalf("expected Karen in both catchup and catchup_long:\nshort=%q\nlong=%q", shortTxt, longTxt)
	}
	if len([]rune(shortTxt)) > maxCatchupChars {
		t.Fatalf("expected catchup <= %d runes, got %d: %q", maxCatchupChars, len([]rune(shortTxt)), shortTxt)
	}
	if !strings.HasSuffix(shortTxt, ".") && !strings.HasSuffix(shortTxt, "!") && !strings.HasSuffix(shortTxt, "?") {
		t.Fatalf("expected catchup to end at a clean sentence boundary, got %q", shortTxt)
	}
	if len([]rune(longTxt)) <= maxCatchupChars {
		t.Fatalf("expected catchup_long to preserve full >%d rune text, got %d: %q", maxCatchupChars, len([]rune(longTxt)), longTxt)
	}
}

func TestCatchupScopeRecentInvalidModeAndAngleRotation(t *testing.T) {
	baseStartMs := time.Date(2026, 12, 12, 18, 0, 0, 0, time.FixedZone("PST", -8*3600)).UnixMilli()
	settings := pluginsdk.EnsureSettingsMap(nil)
	pluginsdk.SetSettingString(settings, "streamer_name", "MrPoundsign")
	pluginsdk.SetSettingString(settings, "default_style", "dry-sarcasm")

	h := newMockHostHarness(t, settings)
	h.sessions = []*pluginv1.StreamSessionInfo{
		{Id: 55, StartedAtUnixMs: baseStartMs, Channels: []string{"MrPoundsign"}},
	}
	seed := sessionState{
		SessionID:            55,
		SessionStartMs:       baseStartMs,
		LastSummarizedUnixMs: baseStartMs + 20*60*1000,
		StreamerName:         "MrPoundsign",
		RunningSummary:       "HOUR_ONE_DIGEST_MARKER: MrPoundsign fixed early OBS audio.",
		Windows: []StoredWindow{
			{Index: 0, StartUnixMs: baseStartMs, EndUnixMs: baseStartMs + 5*60*1000, ElapsedStart: "0:00:00", ElapsedRange: "0:00:00-0:05:00", Result: WindowSummary{Headline: "Win0 Old", Summary: "Old summary zero.", ClipScore: 2}},
			{Index: 1, StartUnixMs: baseStartMs + 5*60*1000, EndUnixMs: baseStartMs + 10*60*1000, ElapsedStart: "0:05:00", ElapsedRange: "0:05:00-0:10:00", Result: WindowSummary{Headline: "Win1 Old", Summary: "Old summary one.", ClipScore: 2}},
			{Index: 2, StartUnixMs: baseStartMs + 10*60*1000, EndUnixMs: baseStartMs + 15*60*1000, ElapsedStart: "0:10:00", ElapsedRange: "0:10:00-0:15:00", Result: WindowSummary{Headline: "Win2 Recent", Summary: "Recent summary two.", ClipScore: 3}},
			{Index: 3, StartUnixMs: baseStartMs + 15*60*1000, EndUnixMs: baseStartMs + 20*60*1000, ElapsedStart: "0:15:00", ElapsedRange: "0:15:00-0:20:00", Result: WindowSummary{Headline: "Win3 Newest", Summary: "Newest summary three.", ClipScore: 4}},
		},
	}
	raw, _ := json.Marshal(seed)
	h.kv[sessionKVKey(55)] = raw

	var sysPrompts, usrPrompts []string
	var temps []float64
	h.llmHandler = func(idx int, req *pluginv1.LLMChatRequest) string {
		sysPrompts = append(sysPrompts, req.GetMessages()[0].GetContent())
		usrPrompts = append(usrPrompts, req.GetMessages()[len(req.GetMessages())-1].GetContent())
		temps = append(temps, req.GetTemperature())
		if idx == 0 {
			return "First opener alpha beta gamma delta epsilon zeta eta. Everything stayed chaotic."
		}
		return "Second opener totally fresh angle right now. Stream wrapped smoothly."
	}

	h.initPlugin("PST", -8*3600)

	// 1. Invalid viewer tone with skip_on_invalid_mode=true returns valid_mode=false with 0 LLM calls.
	badArgs := pluginsdk.EnsureActionArgs(nil)
	pluginsdk.SetArgString(badArgs, "tone", "nonexistent")
	pluginsdk.SetArgString(badArgs, "skip_on_invalid_mode", "true")
	badResp := h.sendAndWaitAck(&pluginv1.HostEnvelope{
		Payload: &pluginv1.HostEnvelope_RunAction{
			RunAction: &pluginv1.RunActionRequest{ActionId: "catchup", Args: badArgs},
		},
	}).GetRunActionResponse()
	if badResp.GetError() != nil {
		t.Fatalf("unexpected error on invalid mode skip: %v", badResp.GetError())
	}
	if len(h.llmCalls) != 0 {
		t.Fatalf("expected 0 LLM calls when skip_on_invalid_mode=true, got %d", len(h.llmCalls))
	}
	badOut := badResp.GetUpdatedArgs()
	if pluginsdk.GetArgString(badOut, "valid_mode", "") != "false" {
		t.Fatalf("expected valid_mode=false, got %q", pluginsdk.GetArgString(badOut, "valid_mode", ""))
	}
	if !strings.Contains(pluginsdk.GetArgString(badOut, "available_modes", ""), "noir") {
		t.Fatalf("expected available_modes populated, got %q", pluginsdk.GetArgString(badOut, "available_modes", ""))
	}

	// 2. Scope="recent" with unresolved "%rawInput%" tone and recent_windows=2 omits HOUR_ONE_DIGEST_MARKER and Win0/Win1.
	recArgs := pluginsdk.EnsureActionArgs(nil)
	pluginsdk.SetArgString(recArgs, "scope", "recent")
	pluginsdk.SetArgString(recArgs, "recent_windows", "2")
	pluginsdk.SetArgString(recArgs, "tone", "%rawInput%")
	recResp := h.sendAndWaitAck(&pluginv1.HostEnvelope{
		Payload: &pluginv1.HostEnvelope_RunAction{
			RunAction: &pluginv1.RunActionRequest{ActionId: "catchup", Args: recArgs},
		},
	}).GetRunActionResponse()
	if recResp.GetError() != nil {
		t.Fatalf("recent catchup error: %v", recResp.GetError())
	}
	recOut := recResp.GetUpdatedArgs()
	if pluginsdk.GetArgString(recOut, "valid_mode", "") != "true" ||
		pluginsdk.GetArgString(recOut, "catchup_scope", "") != "recent" ||
		pluginsdk.GetArgString(recOut, "catchup_tone", "") != "dry-sarcasm" {
		t.Fatalf("unexpected recent catchup metadata: valid=%q scope=%q tone=%q",
			pluginsdk.GetArgString(recOut, "valid_mode", ""),
			pluginsdk.GetArgString(recOut, "catchup_scope", ""),
			pluginsdk.GetArgString(recOut, "catchup_tone", ""))
	}
	if strings.Contains(usrPrompts[0], "HOUR_ONE_DIGEST_MARKER") ||
		strings.Contains(usrPrompts[0], "Win0 Old") ||
		!strings.Contains(usrPrompts[0], "Win2 Recent") ||
		!strings.Contains(usrPrompts[0], "Win3 Newest") {
		t.Fatalf("recent scope prompt did not filter to last 2 windows:\n%s", usrPrompts[0])
	}
	if !strings.Contains(sysPrompts[0], "OPENING ANGLE (Present-First)") {
		t.Fatalf("expected first angle Present-First, got:\n%s", sysPrompts[0])
	}
	if temps[0] < 0.77 || temps[0] > 0.79 {
		t.Fatalf("expected catchup temperature ~0.78, got %v", temps[0])
	}

	// 3. Second call (full scope) rotates angle to Banter-First and bans first call's opening phrase.
	fullResp := h.sendAndWaitAck(&pluginv1.HostEnvelope{
		Payload: &pluginv1.HostEnvelope_RunAction{
			RunAction: &pluginv1.RunActionRequest{ActionId: "catchup"},
		},
	}).GetRunActionResponse()
	if fullResp.GetError() != nil {
		t.Fatalf("full catchup error: %v", fullResp.GetError())
	}
	if !strings.Contains(sysPrompts[1], "OPENING ANGLE (Banter-First)") {
		t.Fatalf("expected second angle Banter-First, got:\n%s", sysPrompts[1])
	}
	if !strings.Contains(sysPrompts[1], "First opener alpha beta gamma delta epsilon") {
		t.Fatalf("expected prior opening phrase banned in second prompt:\n%s", sysPrompts[1])
	}
	if !strings.Contains(usrPrompts[1], "HOUR_ONE_DIGEST_MARKER") {
		t.Fatalf("expected full scope prompt to include HOUR_ONE_DIGEST_MARKER:\n%s", usrPrompts[1])
	}
}
