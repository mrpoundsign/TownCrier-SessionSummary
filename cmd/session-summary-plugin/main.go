package main

import (
	"cmp"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/mrpoundsign/TownCrier/pkg/pluginsdk"
	"github.com/mrpoundsign/TownCrier/pkg/pluginv1"
)

const (
	pluginUUID              = "com.github.mrpoundsign.towncrier.session-summary"
	maxPersistedEvents      = 500
	compressBatchSize       = 3
	minCompressTail         = 3
	maxRunningSummaryRunes  = 1600
	maxCatchupLivePeek      = 10
	maxCatchupChars         = 470
	maxBootstrapEvents      = 120
	maxBackfillWindowEvents = 140
	eventLogPageLimit       = 500
	maxEventLogPages        = 40
	backfillGapSplitMs      = 120 * 1000
	startupBootstrapTimerID = "startup_bootstrap"
	startupBootstrapDelayMs = 3000
	resumeLookbackMs        = 60 * 60 * 1000
)

var pluginVersion = "0.2.0"

type sessionState struct {
	SessionID            int64             `json:"session_id"`
	SessionStartMs       int64             `json:"session_start_ms"`
	LastSummarizedUnixMs int64             `json:"last_summarized_unix_ms,omitempty"`
	NextWindowIndex      int               `json:"next_window_index,omitempty"`
	Bootstrapped         bool              `json:"bootstrapped,omitempty"`
	RunningSummary       string            `json:"running_summary,omitempty"`
	CompressedUpToIndex  int               `json:"compressed_up_to_index,omitempty"`
	StreamerName         string            `json:"streamer_name,omitempty"`
	Windows              []StoredWindow    `json:"windows,omitempty"`
	Segments             []StreamSegment   `json:"segments,omitempty"`
	ChatterCounts        map[string]int    `json:"chatter_counts,omitempty"`
	ChatterRoles         map[string]string `json:"chatter_roles,omitempty"`
	CatchupCount         int               `json:"catchup_count,omitempty"`
	LastCatchupTone      string            `json:"last_catchup_tone,omitempty"`
	RecentCatchupOpeners []string          `json:"recent_catchup_openers,omitempty"`
}

type pendingBufferState struct {
	SessionID      int64           `json:"session_id"`
	SessionStartMs int64           `json:"session_start_ms,omitempty"`
	StreamerName   string          `json:"streamer_name,omitempty"`
	Segments       []StreamSegment `json:"segments,omitempty"`
	Events         []BufferedEvent `json:"events,omitempty"`
}

type sessionSummaryPlugin struct {
	pluginsdk.BasePlugin

	bootstrapMu    sync.Mutex
	mu             sync.Mutex
	host           *pluginsdk.Host
	settings       *pluginv1.SettingsMap
	filterCfg      *pluginv1.GetChatFilterConfigResponse
	liveBuffer     []BufferedEvent
	liveSegments   []StreamSegment
	liveStartMs    int64
	liveSessID     int64
	liveStreamer   string
	hydratedSessID int64
	needsBackfill  bool
}

func newSessionSummaryPlugin() *sessionSummaryPlugin {
	return &sessionSummaryPlugin{}
}

func init() {
	pluginsdk.Register(newSessionSummaryPlugin())
}

func (p *sessionSummaryPlugin) Manifest() *pluginv1.Manifest {
	styleChoices := make([]*pluginv1.SelectOption, 0, len(BuiltinStyles()))
	for _, s := range BuiltinStyles() {
		styleChoices = append(styleChoices, &pluginv1.SelectOption{
			Label: fmt.Sprintf("%s — %s", s.Name, s.Description),
			Value: s.Name,
		})
	}
	actionStyleChoices := make([]*pluginv1.SelectOption, 0, len(styleChoices)+1)
	actionStyleChoices = append(actionStyleChoices, &pluginv1.SelectOption{
		Label: "(Use Plugin Default)",
		Value: "",
	})
	actionStyleChoices = append(actionStyleChoices, styleChoices...)

	catchupToneChoices := make([]*pluginv1.SelectOption, 0, len(styleChoices)+3)
	catchupToneChoices = append(catchupToneChoices,
		&pluginv1.SelectOption{Label: "(Use Plugin Default)", Value: ""},
		&pluginv1.SelectOption{Label: "(Viewer Input — %rawInput%)", Value: "%rawInput%"},
		&pluginv1.SelectOption{Label: "(Random — Rotate Each Call)", Value: "random"},
	)
	catchupToneChoices = append(catchupToneChoices, styleChoices...)

	return &pluginv1.Manifest{
		Uuid:        pluginUUID,
		Name:        "Session Summary (LLM)",
		Version:     pluginVersion,
		Author:      "TownCrier",
		Description: "Low-priority rolling livestream summarizer (chat + Whisper STT) exposing Summarize Window, !catchup TL;DR, and Stream Recap plugin actions.",
		ApiVersion: &pluginv1.ProtocolVersion{
			Major:        1,
			Minor:        6,
			Patch:        0,
			MinHostMinor: 6,
		},
		RequiredCapabilities: []string{
			"core.v1",
			"events.v1",
			"eventlog.v1",
			"exports.v1",
			"stt.v1",
			"kv.v1",
			"bot.actions.v1",
			"llm.chat.v1",
		},
		SubscribedEvents: []string{
			"message",
			"redemption",
			"sub",
			"resub",
			"gift_sub",
			"cheer",
			"raid",
			"outgoing_raid",
			"announcement",
			"stream_online",
			"stream_offline",
			"stt_transcript",
		},
		Permissions: &pluginv1.Permissions{
			ReadEvents: true,
			KvStorage:  true,
			RunActions: true,
			UseLlm:     true,
		},
		MaxMemoryMb: 128,
		GlobalSettingsSchema: []*pluginv1.SettingField{
			{
				Key:         "streamer_name",
				Label:       "Streamer Display Name",
				Type:        pluginv1.SettingFieldType_SETTING_FIELD_TYPE_TEXT,
				Section:     "General",
				Placeholder: "Auto-detected from channel if blank",
				Help:        "Optional override for how your name appears in summaries (e.g. MrPoundsign).",
			},
			{
				Key:          "default_style",
				Label:        "Default Summary & !catchup Style",
				Type:         pluginv1.SettingFieldType_SETTING_FIELD_TYPE_SELECT,
				Section:      "General",
				DefaultValue: &pluginv1.SettingValue{Kind: &pluginv1.SettingValue_StringVal{StringVal: "default"}},
				Options:      styleChoices,
				Help:         "Default tone used for Stream Recap, Highlights, and !catchup when no valid tone override is passed.",
			},
			{
				Key:         "model",
				Label:       "LLM Model Override",
				Type:        pluginv1.SettingFieldType_SETTING_FIELD_TYPE_TEXT,
				Section:     "LLM & Performance",
				Placeholder: "Blank = host/worker default (recommended)",
				Help:        "Optional Ollama model tag (e.g. gemma4:12b). Leave blank to share the worker's already-loaded model without VRAM reloads.",
			},
			{
				Key:          "window_minutes",
				Label:        "Rolling Window Minutes",
				Type:         pluginv1.SettingFieldType_SETTING_FIELD_TYPE_NUMBER,
				Section:      "LLM & Performance",
				DefaultValue: &pluginv1.SettingValue{Kind: &pluginv1.SettingValue_NumberVal{NumberVal: 5}},
				MinValue:     1,
				MaxValue:     30,
				Step:         1,
			},
			{
				Key:          "context_windows",
				Label:        "Rolling Context Windows",
				Type:         pluginv1.SettingFieldType_SETTING_FIELD_TYPE_NUMBER,
				Section:      "LLM & Performance",
				DefaultValue: &pluginv1.SettingValue{Kind: &pluginv1.SettingValue_NumberVal{NumberVal: 4}},
				MinValue:     0,
				MaxValue:     8,
				Step:         1,
			},
			{
				Key:          "num_ctx",
				Label:        "Context Window (num_ctx)",
				Type:         pluginv1.SettingFieldType_SETTING_FIELD_TYPE_NUMBER,
				Section:      "LLM & Performance",
				DefaultValue: &pluginv1.SettingValue{Kind: &pluginv1.SettingValue_NumberVal{NumberVal: 4096}},
				MinValue:     1024,
				MaxValue:     16384,
				Step:         512,
				Help:         "Keep at 4096 to match live translation and avoid Ollama VRAM reloads.",
			},
			{
				Key:          "think",
				Label:        "Enable Thinking Mode (Slower)",
				Type:         pluginv1.SettingFieldType_SETTING_FIELD_TYPE_BOOL,
				Section:      "LLM & Performance",
				DefaultValue: &pluginv1.SettingValue{Kind: &pluginv1.SettingValue_BoolVal{BoolVal: false}},
			},
			{
				Key:          "include_bots",
				Label:        "Include Bot Messages",
				Type:         pluginv1.SettingFieldType_SETTING_FIELD_TYPE_BOOL,
				Section:      "Filtering",
				DefaultValue: &pluginv1.SettingValue{Kind: &pluginv1.SettingValue_BoolVal{BoolVal: false}},
			},
			{
				Key:          "max_stored_windows",
				Label:        "Max Stored Windows Per Session",
				Type:         pluginv1.SettingFieldType_SETTING_FIELD_TYPE_NUMBER,
				Section:      "Filtering",
				DefaultValue: &pluginv1.SettingValue{Kind: &pluginv1.SettingValue_NumberVal{NumberVal: 60}},
				MinValue:     5,
				MaxValue:     200,
				Step:         5,
			},
			{
				Key:         "end_stream_output_path",
				Label:       "End-Stream Summary Location",
				Type:        pluginv1.SettingFieldType_SETTING_FIELD_TYPE_FILE,
				Section:     "End-Stream Scene",
				Placeholder: "Blank = TownCrier plugin exports folder",
				Help:        "Optional folder or file path (.html / .txt) for the paragraph-only End-Stream Scene summary. Can be run inside an action right before switching OBS scenes.",
			},
			{
				Key:          "end_stream_format",
				Label:        "End-Stream Output Format",
				Type:         pluginv1.SettingFieldType_SETTING_FIELD_TYPE_SELECT,
				Section:      "End-Stream Scene",
				DefaultValue: &pluginv1.SettingValue{Kind: &pluginv1.SettingValue_StringVal{StringVal: "html"}},
				Options: []*pluginv1.SelectOption{
					{Label: "HTML Card (TownCrier Global Theme)", Value: "html"},
					{Label: "Plain Text (.txt)", Value: "txt"},
					{Label: "Both HTML + Plain Text", Value: "both"},
				},
			},
			{
				Key:          "test_generate_last_session",
				Label:        "Test Generate from Last Session",
				Type:         pluginv1.SettingFieldType_SETTING_FIELD_TYPE_BUTTON,
				Section:      "End-Stream Scene",
				DefaultValue: &pluginv1.SettingValue{Kind: &pluginv1.SettingValue_ButtonVal{ButtonVal: &pluginv1.ButtonValue{Label: "Test Generate from Last Session"}}},
				Help:         "Backfills unsummarized windows from your latest recorded session and writes both the End-Stream scene summary and full Markdown recap.",
			},
			{
				Key:     "end_stream_status",
				Label:   "Last End-Stream Output",
				Type:    pluginv1.SettingFieldType_SETTING_FIELD_TYPE_INFO,
				Section: "End-Stream Scene",
			},
		},
		Actions: []*pluginv1.ActionDescriptor{
			{
				Id:          "summarize_window",
				Name:        "Summarize Recent Window",
				Category:    "Session Summary",
				Description: "Summarizes the current buffered window (or recent event log) and stores it for !catchup/recaps. Sets %window_headline%, %window_summary%, %window_vibe%, %window_clip_score%, %window_notable%, %window_idle%, %window_count%, %running_summary%, %session_id%, %streamer_name%.",
				ParamsSchema: []*pluginv1.SettingField{
					{
						Key:          "window_minutes",
						Label:        "Window Minutes (optional)",
						Type:         pluginv1.SettingFieldType_SETTING_FIELD_TYPE_NUMBER,
						DefaultValue: &pluginv1.SettingValue{Kind: &pluginv1.SettingValue_NumberVal{NumberVal: 5}},
						MinValue:     1,
						MaxValue:     60,
						Step:         1,
					},
					{
						Key:         "session_id",
						Label:       "Session ID (0 = current/latest)",
						Type:        pluginv1.SettingFieldType_SETTING_FIELD_TYPE_TEXT,
						Placeholder: "0",
					},
					{
						Key:     "style",
						Label:   "Optional Window Style",
						Type:    pluginv1.SettingFieldType_SETTING_FIELD_TYPE_SELECT,
						Options: actionStyleChoices,
						Help:    "Leave blank for factual window summaries (recommended).",
					},
				},
			},
			{
				Id:          "catchup",
				Name:        "Generate !catchup TL;DR",
				Category:    "Session Summary",
				Description: "Generates a chat/TTS-safe TL;DR for full stream or recent ~15-20 min. Sets %catchup% (<=470 chars), %catchup_long% (untruncated), %catchup_tone%, %catchup_scope%, %valid_mode%, %available_modes%, %window_count%, %session_id%, %streamer_name%.",
				ParamsSchema: []*pluginv1.SettingField{
					{
						Key:          "scope",
						Label:        "Summary Scope",
						Type:         pluginv1.SettingFieldType_SETTING_FIELD_TYPE_SELECT,
						DefaultValue: &pluginv1.SettingValue{Kind: &pluginv1.SettingValue_StringVal{StringVal: "full"}},
						Options: []*pluginv1.SelectOption{
							{Label: "Full Stream So Far", Value: "full"},
							{Label: "Recent (~15-20 min)", Value: "recent"},
						},
						Help: "Full summarizes the whole stream arc (!catchup). Recent covers only the newest ~15-20 minutes (great for periodic timers).",
					},
					{
						Key:          "tone",
						Label:        "Tone / Mode",
						Type:         pluginv1.SettingFieldType_SETTING_FIELD_TYPE_SELECT,
						DefaultValue: &pluginv1.SettingValue{Kind: &pluginv1.SettingValue_StringVal{StringVal: ""}},
						Options:      catchupToneChoices,
						Help:         "Choose a preset, Random (rotates voices), or Viewer Input (%rawInput%). When using Viewer Input, %valid_mode% reports false on unknown modes.",
					},
					{
						Key:          "skip_on_invalid_mode",
						Label:        "Skip LLM on Invalid Mode",
						Type:         pluginv1.SettingFieldType_SETTING_FIELD_TYPE_BOOL,
						DefaultValue: &pluginv1.SettingValue{Kind: &pluginv1.SettingValue_BoolVal{BoolVal: false}},
						Help:         "If enabled and a viewer supplies an unrecognized tone, skip the LLM call and return %valid_mode%=false immediately so your bot can send a help reply.",
					},
					{
						Key:          "recent_windows",
						Label:        "Recent Scope Window Count",
						Type:         pluginv1.SettingFieldType_SETTING_FIELD_TYPE_NUMBER,
						DefaultValue: &pluginv1.SettingValue{Kind: &pluginv1.SettingValue_NumberVal{NumberVal: 3}},
						MinValue:     1,
						MaxValue:     8,
						Step:         1,
						Help:         "Number of recent 5-minute windows used when Scope is set to Recent.",
					},
					{
						Key:         "session_id",
						Label:       "Session ID (0 = current/latest)",
						Type:        pluginv1.SettingFieldType_SETTING_FIELD_TYPE_TEXT,
						Placeholder: "0",
					},
					{
						Key:          "fallback_minutes",
						Label:        "Fallback Log Minutes",
						Type:         pluginv1.SettingFieldType_SETTING_FIELD_TYPE_NUMBER,
						DefaultValue: &pluginv1.SettingValue{Kind: &pluginv1.SettingValue_NumberVal{NumberVal: 15}},
						MinValue:     1,
						MaxValue:     60,
						Step:         1,
						Help:         "If no windows are stored yet, summarize the last N minutes from Event Logs first.",
					},
				},
			},
			{
				Id:          "generate_recap",
				Name:        "Generate Stream Recap & Chapters",
				Category:    "Session Summary",
				Description: "Generates Stream Notes, Chapters, and/or Chat Highlights. Sets %recap%, %chapters%, %highlights%, %markdown%, %export_path%, %end_stream_path%, %style%, %window_count%, %session_id%, %streamer_name%.",
				ParamsSchema: []*pluginv1.SettingField{
					{
						Key:          "mode",
						Label:        "Output Mode",
						Type:         pluginv1.SettingFieldType_SETTING_FIELD_TYPE_SELECT,
						DefaultValue: &pluginv1.SettingValue{Kind: &pluginv1.SettingValue_StringVal{StringVal: "both"}},
						Options: []*pluginv1.SelectOption{
							{Label: "Chapters + Highlights (Both)", Value: "both"},
							{Label: "End-Stream Paragraph Only (Fast)", Value: "recap_only"},
							{Label: "Stream Recap & Chapters Only", Value: "chapters"},
							{Label: "Highlights, Awards & Clip Radar Only", Value: "highlights"},
						},
					},
					{
						Key:     "style",
						Label:   "Style Override",
						Type:    pluginv1.SettingFieldType_SETTING_FIELD_TYPE_SELECT,
						Options: actionStyleChoices,
					},
					{
						Key:         "session_id",
						Label:       "Session ID (0 = current/latest)",
						Type:        pluginv1.SettingFieldType_SETTING_FIELD_TYPE_TEXT,
						Placeholder: "0",
					},
					{
						Key:          "export_markdown",
						Label:        "Export Markdown File",
						Type:         pluginv1.SettingFieldType_SETTING_FIELD_TYPE_BOOL,
						DefaultValue: &pluginv1.SettingValue{Kind: &pluginv1.SettingValue_BoolVal{BoolVal: true}},
					},
				},
			},
		},
		Triggers: []*pluginv1.TriggerDescriptor{
			{
				Id:          "window_summarized",
				Name:        "Window Summarized",
				Category:    "Session Summary",
				Description: "Fired after Summarize Recent Window finishes (%window_headline%, %window_summary%, %window_clip_score%).",
			},
			{
				Id:          "session_recap_ready",
				Name:        "Session Recap Ready",
				Category:    "Session Summary",
				Description: "Fired after Generate Stream Recap & Chapters finishes (%recap%, %chapters%, %highlights%, %export_path%).",
			},
		},
	}
}

func (p *sessionSummaryPlugin) Init(h *pluginsdk.Host) error {
	p.mu.Lock()
	p.host = h
	p.mu.Unlock()

	if h != nil {
		if gs, err := h.GetGlobalSettings(); err == nil {
			p.mu.Lock()
			p.settings = gs
			p.mu.Unlock()
		}
		if fc, err := h.GetChatFilterConfig(); err == nil {
			p.mu.Lock()
			p.filterCfg = fc
			p.mu.Unlock()
		}
		if resp, err := h.ListSessions(5); err == nil && resp != nil {
			for _, s := range resp.GetSessions() {
				if s != nil && s.GetId() > 0 && s.GetEndedAtUnixMs() == 0 {
					var ch string
					if len(s.GetChannels()) > 0 {
						ch = s.GetChannels()[0]
					}
					p.hydrateSessionFromKV(h, s.GetId(), s.GetStartedAtUnixMs(), ch)
					break
				}
			}
		}
		_ = h.SetTimer(startupBootstrapTimerID, "", startupBootstrapDelayMs)
		h.Logf("Session Summary (LLM) plugin initialized (v%s)", pluginVersion)
	}
	return nil
}

func (p *sessionSummaryPlugin) OnTimer(timerID, _ string) error {
	if timerID != startupBootstrapTimerID {
		return nil
	}
	h, settings := p.snapshotHostAndSettings()
	if h == nil {
		return nil
	}
	_ = h.SetTimer(startupBootstrapTimerID, "", 0)

	p.mu.Lock()
	sessID := p.liveSessID
	streamer := p.liveStreamer
	knownStartMs := p.liveStartMs
	p.mu.Unlock()

	if sessID <= 0 {
		resp, err := h.ListSessions(5)
		if err != nil || resp == nil {
			return nil
		}
		nowMs := time.Now().UnixMilli()
		var target *pluginv1.StreamSessionInfo
		for _, s := range resp.GetSessions() {
			if s != nil && s.GetId() > 0 && s.GetEndedAtUnixMs() == 0 {
				target = s
				break
			}
		}
		if target == nil {
			for _, s := range resp.GetSessions() {
				if s != nil && s.GetId() > 0 && s.GetEndedAtUnixMs() > 0 && nowMs-s.GetEndedAtUnixMs() <= resumeLookbackMs {
					target = s
					break
				}
			}
		}
		if target == nil {
			return nil
		}
		sessID = target.GetId()
		knownStartMs = target.GetStartedAtUnixMs()
		if len(target.GetChannels()) > 0 {
			streamer = target.GetChannels()[0]
		}
	}

	if cfgName := sanitizeUntrustedText(pluginsdk.GetSettingString(settings, "streamer_name", ""), 64); cfgName != "" {
		streamer = cfgName
	}
	if streamer == "" {
		streamer = "the streamer"
	}

	p.hydrateSessionFromKV(h, sessID, knownStartMs, streamer)
	st := p.loadSessionStateForSettings(h, settings, sessID, streamer)
	winMin := max(int(pluginsdk.GetSettingNumber(settings, "window_minutes", 5)), 1)
	p.bootstrapSessionFromEventLog(h, settings, &st, winMin)
	return nil
}

func (p *sessionSummaryPlugin) Shutdown() error {
	p.mu.Lock()
	h := p.host
	sessID := p.liveSessID
	startMs := p.liveStartMs
	streamer := p.liveStreamer
	segs := slices.Clone(p.liveSegments)
	var events []BufferedEvent
	if len(p.liveBuffer) > 0 {
		src := p.liveBuffer
		if len(src) > maxPersistedEvents {
			src = src[len(src)-maxPersistedEvents:]
		}
		events = slices.Clone(src)
	}
	p.mu.Unlock()

	if h != nil && sessID > 0 && (len(events) > 0 || len(segs) > 0) {
		pend := pendingBufferState{
			SessionID:      sessID,
			SessionStartMs: startMs,
			StreamerName:   streamer,
			Segments:       segs,
			Events:         events,
		}
		if data, err := json.Marshal(pend); err == nil {
			_ = h.KVSet(pendingKVKey(sessID), data)
		}
	}
	return nil
}

func (p *sessionSummaryPlugin) OnGlobalSettings(settings *pluginv1.SettingsMap) error {
	p.mu.Lock()
	p.settings = settings
	p.mu.Unlock()
	return nil
}

func (p *sessionSummaryPlugin) OnConfigAction(actionKey string, settings *pluginv1.SettingsMap) error {
	if strings.TrimSpace(actionKey) != "test_generate_last_session" {
		return nil
	}
	h, baseSettings := p.snapshotHostAndSettings()
	if h == nil {
		return errors.New("host not initialized")
	}
	merged := mergeSettingsWith(baseSettings, settings)
	args := pluginsdk.EnsureActionArgs(nil)
	pluginsdk.SetArgString(args, "mode", "both")
	pluginsdk.SetArgString(args, "session_id", "0")
	pluginsdk.SetArgString(args, "export_markdown", "true")

	resp, err := p.runGenerateRecap(h, merged, args)
	if err != nil {
		return err
	}
	if resp.GetError() != nil {
		return errors.New(resp.GetError().GetMessage())
	}

	out := resp.GetUpdatedArgs()
	endPaths := pluginsdk.GetArgString(out, "end_stream_paths", "")
	mdPath := pluginsdk.GetArgString(out, "export_path", "")
	backfillWarn := pluginsdk.GetArgString(out, "backfill_warning", "")
	sessID := parseInt64Arg(out, "session_id", 0)
	winCount := parseInt64Arg(out, "window_count", 0)

	var statusParts []string
	if endPaths != "" {
		statusParts = append(statusParts, "End-Stream: "+endPaths)
	}
	if mdPath != "" {
		statusParts = append(statusParts, "Recap MD: "+mdPath)
	}
	if backfillWarn != "" {
		statusParts = append(statusParts, "Backfill warning: "+backfillWarn)
	}
	statusText := fmt.Sprintf("Session #%d (%d windows) — %s", sessID, winCount, strings.Join(statusParts, " | "))

	curSettings, _ := h.GetGlobalSettings()
	updated := mergeSettingsWith(curSettings, merged)
	pluginsdk.SetSettingInfo(updated, "end_stream_status", statusText, true)
	if saveErr := h.SaveGlobalSettings(updated); saveErr != nil {
		h.Logf("SaveGlobalSettings(end_stream_status) failed: %v", saveErr)
	}
	p.mu.Lock()
	p.settings = updated
	p.mu.Unlock()
	return nil
}

func (p *sessionSummaryPlugin) OnEvent(ev *pluginv1.StreamEvent) error {
	if ev == nil || ev.GetStreamSessionId() <= 0 {
		return nil
	}
	kind := strings.ToLower(strings.TrimSpace(ev.GetKind()))
	if kind == "" || kind == "moderation" {
		return nil
	}

	ts := ev.GetTimestampUnixMs()
	if ts <= 0 {
		ts = time.Now().UnixMilli()
	}

	p.mu.Lock()
	defer p.mu.Unlock()

	if kind == "stream_offline" || kind == "stream_online" {
		p.ensureLiveSessionLocked(ev.GetStreamSessionId(), ts, ev.GetChannel())
		p.recordLiveSegmentEventLocked(kind, ts)
		return nil
	}

	if p.shouldSkipBotLocked(ev) {
		return nil
	}
	p.ensureLiveSessionLocked(ev.GetStreamSessionId(), ts, ev.GetChannel())

	speaker := strings.TrimSpace(ev.GetDisplayName())
	if speaker == "" {
		speaker = strings.TrimSpace(ev.GetUserName())
	}

	var be BufferedEvent
	if kind == "message" {
		roles := notableRoles(ev.GetRoles())
		be = BufferedEvent{
			EventID:     ev.GetId(),
			TimestampMs: ts,
			Kind:        kind,
			Source:      "untrusted_viewer_chat",
			Speaker:     speaker,
			Roles:       roles,
			Text:        ev.GetText(),
			Translated:  ev.GetTranslatedText(),
		}
	} else {
		txt := strings.TrimSpace(ev.GetText())
		if txt == "" {
			txt = strings.TrimSpace(ev.GetRewardTitle())
		}
		if txt == "" {
			txt = strings.TrimSpace(ev.GetItemName())
		}
		be = BufferedEvent{
			EventID:     ev.GetId(),
			TimestampMs: ts,
			Kind:        kind,
			Source:      "platform_alert",
			Speaker:     speaker,
			Text:        txt,
		}
	}

	if slices.Contains(ev.GetRoles(), "broadcaster") && speaker != "" {
		p.liveStreamer = preferCasedName(p.liveStreamer, sanitizeUntrustedText(speaker, 64))
	}
	p.appendLiveEventLocked(be)
	return nil
}

func (p *sessionSummaryPlugin) OnVoiceTranscript(ev *pluginv1.VoiceTranscriptEvent) error {
	if ev == nil || ev.GetStreamSessionId() <= 0 {
		return nil
	}
	text := strings.TrimSpace(ev.GetNormalizedText())
	if text == "" {
		text = strings.TrimSpace(ev.GetText())
	}
	if text == "" {
		return nil
	}
	ts := ev.GetTimestampUnixMs()
	if ts <= 0 {
		ts = time.Now().UnixMilli()
	}

	p.mu.Lock()
	defer p.mu.Unlock()
	p.ensureLiveSessionLocked(ev.GetStreamSessionId(), ts, "")
	p.appendLiveEventLocked(BufferedEvent{
		EventID:     ev.GetId(),
		TimestampMs: ts,
		Kind:        "stt",
		Source:      "streamer_mic",
		Text:        text,
	})
	return nil
}

func (p *sessionSummaryPlugin) ensureLiveSessionLocked(sessID, tsMs int64, channel string) {
	if sessID > 0 && p.liveSessID > 0 && p.liveSessID != sessID {
		p.liveSessID = sessID
		p.liveStartMs = tsMs
		p.liveBuffer = nil
		p.liveSegments = nil
		p.hydratedSessID = 0
		p.needsBackfill = false
	} else if p.liveSessID == 0 && sessID > 0 {
		p.liveSessID = sessID
	}
	if p.liveStartMs == 0 && tsMs > 0 {
		p.liveStartMs = tsMs
	}
	if clean := sanitizeUntrustedText(channel, 64); clean != "" {
		p.liveStreamer = preferCasedName(p.liveStreamer, clean)
	}
}

func (p *sessionSummaryPlugin) recordLiveSegmentEventLocked(kind string, tsMs int64) {
	if tsMs <= 0 {
		tsMs = time.Now().UnixMilli()
	}
	if kind == "stream_offline" {
		if len(p.liveSegments) == 0 {
			start := p.liveStartMs
			if start <= 0 || start > tsMs {
				start = tsMs
			}
			p.liveSegments = append(p.liveSegments, StreamSegment{
				Index:       1,
				StartUnixMs: start,
				EndUnixMs:   tsMs,
			})
			return
		}
		last := &p.liveSegments[len(p.liveSegments)-1]
		if last.EndUnixMs == 0 || tsMs > last.EndUnixMs {
			last.EndUnixMs = tsMs
		}
		return
	}
	if kind == "stream_online" {
		if len(p.liveSegments) == 0 {
			start := p.liveStartMs
			if start <= 0 || tsMs < start {
				start = tsMs
			}
			p.liveSegments = append(p.liveSegments, StreamSegment{
				Index:       1,
				StartUnixMs: start,
			})
			return
		}
		last := p.liveSegments[len(p.liveSegments)-1]
		if last.EndUnixMs > 0 && tsMs > last.EndUnixMs {
			p.liveSegments = append(p.liveSegments, StreamSegment{
				Index:       len(p.liveSegments) + 1,
				StartUnixMs: tsMs,
			})
		}
	}
}

func (p *sessionSummaryPlugin) appendLiveEventLocked(be BufferedEvent) {
	p.liveBuffer = append(p.liveBuffer, be)
	if len(p.liveBuffer) > 1000 {
		p.liveBuffer = p.liveBuffer[len(p.liveBuffer)-1000:]
	}
}

func (p *sessionSummaryPlugin) shouldSkipBotLocked(ev *pluginv1.StreamEvent) bool {
	if strings.EqualFold(ev.GetKind(), "announcement") {
		return false
	}
	if !strings.EqualFold(ev.GetKind(), "message") {
		return false
	}
	includeBots := pluginsdk.GetSettingBool(p.settings, "include_bots", false)
	if includeBots {
		return false
	}
	if ev.GetIsBotSignal() {
		return true
	}
	if p.filterCfg != nil {
		u := strings.ToLower(strings.TrimPrefix(strings.TrimSpace(ev.GetUserName()), "@"))
		for _, cb := range p.filterCfg.GetCustomBots() {
			if strings.EqualFold(strings.TrimPrefix(strings.TrimSpace(cb), "@"), u) && u != "" {
				return true
			}
		}
		txt := strings.TrimSpace(ev.GetText())
		for _, pref := range p.filterCfg.GetIgnoredPrefixes() {
			if pref != "" && strings.HasPrefix(txt, pref) {
				return true
			}
		}
	}
	return false
}

func (p *sessionSummaryPlugin) RunAction(req *pluginv1.RunActionRequest) (*pluginv1.RunActionResponse, error) {
	if req == nil {
		return actionErr(pluginv1.ErrorCode_ERROR_CODE_INVALID_ARGUMENT, "nil RunActionRequest"), nil
	}
	switch req.GetActionId() {
	case "summarize_window":
		return p.actionSummarizeWindow(req.GetArgs())
	case "catchup":
		return p.actionCatchup(req.GetArgs())
	case "generate_recap":
		return p.actionGenerateRecap(req.GetArgs())
	default:
		return actionErr(pluginv1.ErrorCode_ERROR_CODE_NOT_FOUND, fmt.Sprintf("unknown action %q", req.GetActionId())), nil
	}
}

func (p *sessionSummaryPlugin) snapshotHostAndSettings() (*pluginsdk.Host, *pluginv1.SettingsMap) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.host, p.settings
}

func (p *sessionSummaryPlugin) actionSummarizeWindow(args *pluginv1.ActionArgs) (*pluginv1.RunActionResponse, error) {
	h, settings := p.snapshotHostAndSettings()
	if h == nil {
		return actionErr(pluginv1.ErrorCode_ERROR_CODE_HOST_NOT_READY, "host not initialized"), nil
	}

	winMin := int(pluginsdk.GetSettingNumber(settings, "window_minutes", 5))
	if argMin := parseIntArg(args, "window_minutes", 0); argMin > 0 {
		winMin = argMin
	}
	if winMin <= 0 {
		winMin = 5
	}

	reqSessID := parseInt64Arg(args, "session_id", 0)
	styleArg := strings.TrimSpace(pluginsdk.GetArgString(args, "style", ""))
	var styleGuidance string
	if styleArg != "" {
		_, styleGuidance, _ = ResolveViewerCatchupTone(styleArg, "default")
	}

	win, st, err := p.summarizeAndStoreWindow(h, settings, reqSessID, winMin, styleGuidance)
	if err != nil {
		return actionErr(pluginv1.ErrorCode_ERROR_CODE_INTERNAL, err.Error()), nil
	}

	out := pluginsdk.EnsureActionArgs(nil)
	pluginsdk.SetArgString(out, "window_headline", win.Result.Headline)
	pluginsdk.SetArgString(out, "window_summary", win.Result.Summary)
	pluginsdk.SetArgString(out, "window_vibe", win.Result.Vibe)
	pluginsdk.SetArgInt(out, "window_clip_score", int64(win.Result.ClipScore))
	pluginsdk.SetArgString(out, "window_notable", win.Result.NotableMoment)
	pluginsdk.SetArgInt(out, "window_count", int64(len(st.Windows)))
	pluginsdk.SetArgBool(out, "window_idle", win.Idle)
	pluginsdk.SetArgInt(out, "session_id", st.SessionID)
	pluginsdk.SetArgString(out, "streamer_name", st.StreamerName)
	pluginsdk.SetArgString(out, "running_summary", st.RunningSummary)

	_ = h.EmitTrigger("window_summarized", out)
	return &pluginv1.RunActionResponse{
		ContinueChain: true,
		UpdatedArgs:   out,
	}, nil
}

func (p *sessionSummaryPlugin) actionCatchup(args *pluginv1.ActionArgs) (*pluginv1.RunActionResponse, error) {
	h, settings := p.snapshotHostAndSettings()
	if h == nil {
		return actionErr(pluginv1.ErrorCode_ERROR_CODE_HOST_NOT_READY, "host not initialized"), nil
	}

	reqSessID := parseInt64Arg(args, "session_id", 0)
	scope := strings.ToLower(strings.TrimSpace(pluginsdk.GetArgString(args, "scope", "full")))
	if scope != "recent" {
		scope = "full"
	}
	skipInvalid := parseBoolArg(args, "skip_on_invalid_mode", false)
	recentCount := min(max(parseIntArg(args, "recent_windows", 3), 1), 8)
	defaultStyle := pluginsdk.GetSettingString(settings, "default_style", "default")
	rawTone := resolveRawCatchupToneArg(args)

	sessID, streamerName, knownStartMs, knownEndMs := p.resolveSessionAndStreamer(h, settings, reqSessID)
	p.hydrateSessionFromKV(h, sessID, knownStartMs, streamerName)
	st := p.loadSessionStateForSettings(h, settings, sessID, streamerName)
	if knownStartMs > 0 && (st.SessionStartMs == 0 || knownStartMs < st.SessionStartMs) {
		st.SessionStartMs = knownStartMs
	}

	toneName, toneGuidance, validMode := ResolveCatchupToneWithPool(rawTone, defaultStyle, st.LastCatchupTone, st.CatchupCount)
	availModes := AvailableCatchupModes()
	if !validMode {
		h.Logf("Unrecognized !catchup tone %q rejected by allowlist; valid_mode=false (fallback=%q)", sanitizeUntrustedText(rawTone, 40), toneName)
		if skipInvalid {
			out := pluginsdk.EnsureActionArgs(nil)
			pluginsdk.SetArgString(out, "catchup", "")
			pluginsdk.SetArgString(out, "catchup_long", "")
			pluginsdk.SetArgString(out, "catchup_tone", toneName)
			pluginsdk.SetArgString(out, "catchup_scope", scope)
			pluginsdk.SetArgBool(out, "valid_mode", false)
			pluginsdk.SetArgString(out, "available_modes", availModes)
			pluginsdk.SetArgInt(out, "window_count", int64(len(st.Windows)))
			pluginsdk.SetArgInt(out, "session_id", st.SessionID)
			pluginsdk.SetArgString(out, "streamer_name", st.StreamerName)
			return &pluginv1.RunActionResponse{
				ContinueChain: true,
				UpdatedArgs:   out,
			}, nil
		}
	}

	winMin := max(int(pluginsdk.GetSettingNumber(settings, "window_minutes", 5)), 1)
	p.bootstrapSessionFromEventLog(h, settings, &st, winMin)

	// Automatically advance completed rolling windows so a single timer/command builds full-stream context.
	_ = p.backfillUnsummarizedWindows(h, settings, &st, knownEndMs, winMin, 2, len(st.Windows) == 0, true)

	// Cold-start fallback if event logs were unavailable and no windows exist yet.
	if len(st.Windows) == 0 {
		fbMin := max(winMin, 15)
		if argFb := parseIntArg(args, "fallback_minutes", 0); argFb > 0 {
			fbMin = argFb
		}
		if _, updated, err := p.summarizeAndStoreWindow(h, settings, sessID, fbMin, ""); err == nil {
			st = updated
		}
	}

	var catchupText, catchupLong string
	if len(st.Windows) == 0 && st.RunningSummary == "" {
		catchupText = st.StreamerName + "'s stream hasn't logged enough chat or mic activity to summarize yet."
		catchupLong = catchupText
	} else {
		fc := p.refreshFilterConfig(h)
		var rawNicknames map[string]string
		if fc != nil {
			rawNicknames = fc.GetViewerNicknames()
		}
		var recentWindows []StoredWindow
		runningForPrompt := ""
		if scope == "recent" {
			if len(st.Windows) > recentCount {
				recentWindows = st.Windows[len(st.Windows)-recentCount:]
			} else {
				recentWindows = st.Windows
			}
		} else {
			runningForPrompt = st.RunningSummary
			recentWindows = selectRecentWindowsForCatchup(st)
		}
		peekEvents := p.peekLiveEventsForCatchup(st)
		promptNicks, replaceNicks := buildSessionCatchupNicknames(rawNicknames, st, peekEvents)
		livePeekJSONL, _, _, _ := formatTranscriptJSONLInZone(peekEvents, st.StreamerName, hostLoc(h))
		msgs := buildCatchupMessages(
			st.StreamerName, runningForPrompt, recentWindows, livePeekJSONL,
			toneName, toneGuidance, promptNicks, scope, st.CatchupCount, st.RecentCatchupOpeners,
		)
		resp, err := p.callLLMWithTemp(h, settings, msgs, false, "", 0.78)
		if err != nil {
			return actionErr(pluginv1.ErrorCode_ERROR_CODE_INTERNAL, fmt.Sprintf("llm catchup failed: %v", err)), nil
		}
		cased := restoreCanonicalUsernameCasing(resp.GetContent(), st.StreamerName, canonicalChatterNames(st))
		nicknamed := applyViewerNicknames(cased, replaceNicks, st.StreamerName)
		catchupLong = SanitizeChatSafe(nicknamed, 0)
		catchupText = SanitizeChatSafe(nicknamed, maxCatchupChars)

		st.CatchupCount++
		st.LastCatchupTone = toneName
		if opener := catchupOpeningPhrase(catchupLong); opener != "" {
			st.RecentCatchupOpeners = append(st.RecentCatchupOpeners, opener)
			if len(st.RecentCatchupOpeners) > 3 {
				st.RecentCatchupOpeners = st.RecentCatchupOpeners[len(st.RecentCatchupOpeners)-3:]
			}
		}
		p.saveSessionState(h, st)
	}

	out := pluginsdk.EnsureActionArgs(nil)
	pluginsdk.SetArgString(out, "catchup", catchupText)
	pluginsdk.SetArgString(out, "catchup_long", catchupLong)
	pluginsdk.SetArgString(out, "catchup_tone", toneName)
	pluginsdk.SetArgString(out, "catchup_scope", scope)
	pluginsdk.SetArgBool(out, "valid_mode", validMode)
	pluginsdk.SetArgString(out, "available_modes", availModes)
	pluginsdk.SetArgInt(out, "window_count", int64(len(st.Windows)))
	pluginsdk.SetArgInt(out, "session_id", st.SessionID)
	pluginsdk.SetArgString(out, "streamer_name", st.StreamerName)

	return &pluginv1.RunActionResponse{
		ContinueChain: true,
		UpdatedArgs:   out,
	}, nil
}

func (p *sessionSummaryPlugin) actionGenerateRecap(args *pluginv1.ActionArgs) (*pluginv1.RunActionResponse, error) {
	h, settings := p.snapshotHostAndSettings()
	if h == nil {
		return actionErr(pluginv1.ErrorCode_ERROR_CODE_HOST_NOT_READY, "host not initialized"), nil
	}
	return p.runGenerateRecap(h, settings, args)
}

func (p *sessionSummaryPlugin) runGenerateRecap(
	h *pluginsdk.Host,
	settings *pluginv1.SettingsMap,
	args *pluginv1.ActionArgs,
) (*pluginv1.RunActionResponse, error) {
	reqSessID := parseInt64Arg(args, "session_id", 0)
	mode := strings.ToLower(strings.TrimSpace(pluginsdk.GetArgString(args, "mode", "both")))
	if mode == "" {
		mode = "both"
	}
	defaultStyle := pluginsdk.GetSettingString(settings, "default_style", "default")
	styleArg := strings.TrimSpace(pluginsdk.GetArgString(args, "style", ""))
	styleName, styleGuidance, _ := ResolveViewerCatchupTone(styleArg, defaultStyle)

	exportMD := true
	if rawExp := strings.TrimSpace(pluginsdk.GetArgString(args, "export_markdown", "")); rawExp != "" {
		exportMD = !strings.EqualFold(rawExp, "false") && rawExp != "0"
	}

	sessID, streamerName, knownStartMs, knownEndMs := p.resolveSessionAndStreamer(h, settings, reqSessID)
	p.hydrateSessionFromKV(h, sessID, knownStartMs, streamerName)
	st := p.loadSessionStateForSettings(h, settings, sessID, streamerName)
	if knownStartMs > 0 && (st.SessionStartMs == 0 || knownStartMs < st.SessionStartMs) {
		st.SessionStartMs = knownStartMs
	}
	winMin := max(int(pluginsdk.GetSettingNumber(settings, "window_minutes", 5)), 1)
	var backfillWarning string
	if err := p.backfillUnsummarizedWindows(h, settings, &st, knownEndMs, winMin, 0, true, true); err != nil {
		backfillWarning = err.Error()
		h.Logf("full-session backfill warning: %v", err)
	}
	if len(st.Windows) == 0 {
		if _, updated, err := p.summarizeAndStoreWindow(h, settings, sessID, max(winMin, 30), ""); err == nil {
			st = updated
		}
	}
	if len(st.Windows) == 0 {
		return actionErr(pluginv1.ErrorCode_ERROR_CODE_NOT_FOUND, "no events or stored windows available to summarize"), nil
	}

	loc := hostLoc(h)
	chatterNames := canonicalChatterNames(st)
	top := sortTopChatters(st.ChatterCounts, st.ChatterRoles)
	var chaptersMD, highlightsMD, recapOnly string
	var endStreamPaths []string

	switch mode {
	case "recap_only", "both", "chapters":
		resp, err := p.callLLM(h, settings, buildRecapOnlyMessages(st.SessionID, st.StreamerName, st.RunningSummary, top, st.Windows, st.Segments, loc, styleGuidance), false, "")
		if err != nil {
			return actionErr(pluginv1.ErrorCode_ERROR_CODE_INTERNAL, fmt.Sprintf("recap llm failed: %v", err)), nil
		}
		recapOnly = cleanRecapProse(restoreCanonicalUsernameCasing(resp.GetContent(), st.StreamerName, chatterNames))
		if recapOnly == "" {
			recapOnly = cleanRecapProse(restoreCanonicalUsernameCasing(st.RunningSummary, st.StreamerName, chatterNames))
		}
		if recapOnly != "" {
			if paths, wErr := writeEndStreamSummary(h, settings, recapOnly, st.StreamerName); wErr == nil {
				endStreamPaths = paths
			} else {
				h.Logf("writeEndStreamSummary failed: %v", wErr)
			}
		}
	}

	if mode == "both" || mode == "chapters" {
		resp, err := p.callLLM(h, settings, buildChaptersMessages(st.SessionID, st.StreamerName, st.RunningSummary, st.Windows, st.Segments, loc, styleGuidance), false, "")
		if err != nil {
			return actionErr(pluginv1.ErrorCode_ERROR_CODE_INTERNAL, fmt.Sprintf("chapters llm failed: %v", err)), nil
		}
		chaptersMD = SanitizeMarkdownOutput(restoreCanonicalUsernameCasing(resp.GetContent(), st.StreamerName, chatterNames))
	}

	if mode == "both" || mode == "highlights" {
		resp, err := p.callLLM(h, settings, buildHighlightsMessages(st.StreamerName, st.RunningSummary, top, st.Windows, st.Segments, loc, styleGuidance), false, "")
		if err != nil {
			return actionErr(pluginv1.ErrorCode_ERROR_CODE_INTERNAL, fmt.Sprintf("highlights llm failed: %v", err)), nil
		}
		highlightsMD = SanitizeMarkdownOutput(restoreCanonicalUsernameCasing(resp.GetContent(), st.StreamerName, chatterNames))
	}

	var markdownStr string
	if mode != "recap_only" {
		sessionEndMs := max(st.LastSummarizedUnixMs, st.Windows[len(st.Windows)-1].EndUnixMs)
		var fullMD strings.Builder
		fullMD.WriteString(formatSessionHeaderMarkdown(st.SessionID, st.StreamerName, styleName, st.SessionStartMs, sessionEndMs, st.Windows, st.Segments, loc))
		if recapOnly != "" && !strings.Contains(chaptersMD, "### Stream Recap") {
			fullMD.WriteString("### Stream Recap\n")
			fullMD.WriteString(recapOnly)
			fullMD.WriteString("\n\n")
		}
		if chaptersMD != "" {
			fullMD.WriteString(chaptersMD)
			fullMD.WriteString("\n\n")
		}
		if highlightsMD != "" {
			fullMD.WriteString(highlightsMD)
			fullMD.WriteString("\n\n")
		}
		markdownStr = strings.TrimSpace(fullMD.String())
	}

	var exportPath string
	if exportMD && markdownStr != "" {
		filename := fmt.Sprintf("session_%d_summary_%s.md", st.SessionID, styleName)
		if saved, err := h.SaveExportFile(filename, []byte(markdownStr)); err == nil {
			exportPath = saved
		} else {
			h.Logf("SaveExportFile(%s) failed: %v", filename, err)
		}
	}

	out := pluginsdk.EnsureActionArgs(nil)
	pluginsdk.SetArgString(out, "recap", recapOnly)
	pluginsdk.SetArgString(out, "chapters", chaptersMD)
	pluginsdk.SetArgString(out, "highlights", highlightsMD)
	pluginsdk.SetArgString(out, "markdown", markdownStr)
	pluginsdk.SetArgString(out, "export_path", exportPath)
	pluginsdk.SetArgString(out, "end_stream_paths", strings.Join(endStreamPaths, "; "))
	if len(endStreamPaths) > 0 {
		pluginsdk.SetArgString(out, "end_stream_path", endStreamPaths[0])
	}
	pluginsdk.SetArgString(out, "style", styleName)
	pluginsdk.SetArgInt(out, "window_count", int64(len(st.Windows)))
	pluginsdk.SetArgInt(out, "session_id", st.SessionID)
	pluginsdk.SetArgString(out, "streamer_name", st.StreamerName)
	if backfillWarning != "" {
		pluginsdk.SetArgString(out, "backfill_warning", backfillWarning)
	}

	_ = h.EmitTrigger("session_recap_ready", out)
	return &pluginv1.RunActionResponse{
		ContinueChain: true,
		UpdatedArgs:   out,
	}, nil
}

func (p *sessionSummaryPlugin) summarizeAndStoreWindow(
	h *pluginsdk.Host,
	settings *pluginv1.SettingsMap,
	reqSessID int64,
	winMinutes int,
	styleGuidance string,
) (StoredWindow, sessionState, error) {
	sessID, streamerName, knownStartMs, knownEndMs := p.resolveSessionAndStreamer(h, settings, reqSessID)
	p.hydrateSessionFromKV(h, sessID, knownStartMs, streamerName)
	st := p.loadSessionStateForSettings(h, settings, sessID, streamerName)
	if knownStartMs > 0 && (st.SessionStartMs == 0 || knownStartMs < st.SessionStartMs) {
		st.SessionStartMs = knownStartMs
	}
	p.bootstrapSessionFromEventLog(h, settings, &st, winMinutes)

	events, winStartMs, winEndMs := p.collectWindowEvents(h, settings, st, knownEndMs, winMinutes)
	if st.SessionStartMs == 0 && knownStartMs > 0 {
		st.SessionStartMs = knownStartMs
	}
	if st.SessionStartMs == 0 && winStartMs > 0 {
		st.SessionStartMs = winStartMs
	}
	if st.SessionStartMs == 0 {
		st.SessionStartMs = time.Now().Add(-time.Duration(winMinutes) * time.Minute).UnixMilli()
	}
	p.syncLiveSegmentsToState(&st)

	sw, err := p.summarizeEventSlice(h, settings, &st, events, events, winStartMs, winEndMs, styleGuidance, true, true)
	if err != nil {
		return StoredWindow{}, st, err
	}
	if st.SessionID > 0 {
		_ = h.KVDelete(pendingKVKey(st.SessionID))
	}
	return sw, st, nil
}

func (p *sessionSummaryPlugin) summarizeEventSlice(
	h *pluginsdk.Host,
	settings *pluginv1.SettingsMap,
	st *sessionState,
	allSliceEvents []BufferedEvent,
	promptEvents []BufferedEvent,
	winStartMs, winEndMs int64,
	styleGuidance string,
	allowCompress bool,
	mergeChatter bool,
) (StoredWindow, error) {
	if winEndMs < winStartMs {
		winEndMs = winStartMs
	}
	if st.ChatterCounts == nil {
		st.ChatterCounts = make(map[string]int)
	}
	if st.ChatterRoles == nil {
		st.ChatterRoles = make(map[string]string)
	}

	explicitStreamer := hasExplicitStreamerSetting(settings)
	var maxEventTs int64
	var fullSTTCnt, fullChatCnt, fullAlertCnt int
	for _, ev := range allSliceEvents {
		if ev.TimestampMs > maxEventTs {
			maxEventTs = ev.TimestampMs
		}
		switch ev.Source {
		case "streamer_mic":
			if strings.TrimSpace(ev.Text) != "" {
				fullSTTCnt++
			}
		case "untrusted_viewer_chat":
			if strings.TrimSpace(ev.Text) != "" {
				fullChatCnt++
			}
			if name := sanitizeUntrustedText(ev.Speaker, 64); name != "" {
				if !explicitStreamer {
					st.StreamerName = preferCasedName(st.StreamerName, name)
				}
				if mergeChatter {
					addChatterCount(st, name, ev.Roles)
				}
			}
		default:
			if strings.TrimSpace(ev.Text) != "" {
				fullAlertCnt++
			}
			if !explicitStreamer {
				if name := sanitizeUntrustedText(ev.Speaker, 64); name != "" {
					st.StreamerName = preferCasedName(st.StreamerName, name)
				}
			}
		}
	}
	normalizeSessionNames(st, explicitStreamer)

	loc := hostLoc(h)
	elStart := max(time.Duration(winStartMs-st.SessionStartMs)*time.Millisecond, 0)
	elEnd := max(time.Duration(winEndMs-st.SessionStartMs)*time.Millisecond, elStart)
	elapsedStartStr := formatElapsed(elStart)
	elapsedRange := fmt.Sprintf("%s-%s", elapsedStartStr, formatElapsed(elEnd))

	segIdx, segStartMs := segmentForTime(st.Segments, st.SessionStartMs, winStartMs)
	vodElapsedStr := formatElapsed(max(time.Duration(winStartMs-segStartMs)*time.Millisecond, 0))
	localTimeStr := formatClockTime(winStartMs, loc)

	maxChars := windowJSONLCharBudget(effectiveNumCtx(settings))
	fittedEvents, jsonl := fitEventsToJSONLBudget(promptEvents, st.StreamerName, loc, maxChars)
	var sw StoredWindow
	sw.Index = st.NextWindowIndex
	st.NextWindowIndex++
	sw.StartUnixMs = winStartMs
	sw.EndUnixMs = winEndMs
	sw.ElapsedStart = elapsedStartStr
	sw.ElapsedRange = elapsedRange
	sw.VodElapsedStart = vodElapsedStr
	sw.LocalTime = localTimeStr
	sw.SegmentIndex = segIdx
	sw.STTCount = fullSTTCnt
	sw.ChatCount = fullChatCnt
	sw.AlertCount = fullAlertCnt

	if strings.TrimSpace(jsonl) == "" {
		sw.Idle = true
		sw.Result = WindowSummary{
			Headline:  "Quiet / Idle",
			Summary:   "No streamer speech or chat activity recorded.",
			Topics:    []string{"idle"},
			Vibe:      "quiet",
			ClipScore: 1,
		}
	} else {
		ctxN := max(int(pluginsdk.GetSettingNumber(settings, "context_windows", 4)), 0)
		var history []StoredWindow
		for i := len(st.Windows) - 1; i >= 0 && len(history) < ctxN; i-- {
			if !st.Windows[i].Idle && st.Windows[i].EndUnixMs <= winStartMs {
				history = append(history, st.Windows[i])
			}
		}
		slices.Reverse(history)

		rangeLabel := elapsedRange
		if localTimeStr != "" {
			rangeLabel = fmt.Sprintf("%s (VOD %s, %s)", elapsedRange, vodElapsedStr, localTimeStr)
		}
		msgs := buildWindowMessages(rangeLabel, fullSTTCnt, fullChatCnt, fullAlertCnt, jsonl, st.RunningSummary, history, st.StreamerName, styleGuidance)
		resp, err := p.callLLM(h, settings, msgs, true, windowSummarySchemaJSON)
		if err != nil && isContextLengthError(err) && len(fittedEvents) > 2 {
			retryBudget := min(max(maxChars/2, 800), max((len(jsonl)*2)/3, 800))
			_, retryJSONL := fitEventsToJSONLBudget(fittedEvents, st.StreamerName, loc, retryBudget)
			if retryJSONL != "" && len(retryJSONL) < len(jsonl) {
				retryMsgs := buildWindowMessages(rangeLabel, fullSTTCnt, fullChatCnt, fullAlertCnt, retryJSONL, st.RunningSummary, history, st.StreamerName, styleGuidance)
				resp, err = p.callLLM(h, settings, retryMsgs, true, windowSummarySchemaJSON)
			}
		}
		if err != nil {
			return StoredWindow{}, fmt.Errorf("llm window summary: %w", err)
		}
		var ws WindowSummary
		if err := json.Unmarshal([]byte(stripCodeFences(resp.GetContent())), &ws); err != nil {
			return StoredWindow{}, fmt.Errorf("parse window summary json: %w", err)
		}
		SanitizeWindowSummary(&ws)
		chatterNames := canonicalChatterNames(*st)
		ws.Headline = restoreCanonicalUsernameCasing(ws.Headline, st.StreamerName, chatterNames)
		ws.Summary = restoreCanonicalUsernameCasing(ws.Summary, st.StreamerName, chatterNames)
		ws.NotableMoment = restoreCanonicalUsernameCasing(ws.NotableMoment, st.StreamerName, chatterNames)
		sw.Result = ws
		sw.NotableTime = findNotableTimeLabel(allSliceEvents, ws.NotableMoment, st.Segments, st.SessionStartMs, loc)
	}

	st.Windows = append(st.Windows, sw)
	slices.SortStableFunc(st.Windows, func(a, b StoredWindow) int {
		return cmp.Compare(a.StartUnixMs, b.StartUnixMs)
	})
	reindexWindows(st)
	if maxEventTs > st.LastSummarizedUnixMs {
		st.LastSummarizedUnixMs = maxEventTs
	}
	if allowCompress {
		p.compressAllReadyWindows(h, settings, st)
	}
	maxStored := max(int(pluginsdk.GetSettingNumber(settings, "max_stored_windows", 60)), 5)
	if len(st.Windows) > maxStored {
		st.Windows = st.Windows[len(st.Windows)-maxStored:]
	}
	p.saveSessionState(h, *st)
	return sw, nil
}

func selectWindowsToCompress(st sessionState, keepTail, batchSize int) ([]StoredWindow, int) {
	if keepTail < 1 {
		keepTail = 1
	}
	if batchSize < 1 {
		batchSize = 1
	}
	var uncompressed []StoredWindow
	for _, w := range st.Windows {
		if w.Index >= st.CompressedUpToIndex {
			uncompressed = append(uncompressed, w)
		}
	}
	if len(uncompressed) < keepTail+batchSize {
		return nil, st.CompressedUpToIndex
	}
	batch := uncompressed[:len(uncompressed)-keepTail]
	return batch, batch[len(batch)-1].Index + 1
}

func (p *sessionSummaryPlugin) maybeCompressRunningSummary(
	h *pluginsdk.Host,
	settings *pluginv1.SettingsMap,
	st *sessionState,
) {
	if h == nil || st == nil {
		return
	}
	keepTail := max(min(int(pluginsdk.GetSettingNumber(settings, "context_windows", 4)), 4), minCompressTail)
	if len(st.Windows) >= minCompressTail+compressBatchSize && keepTail > minCompressTail {
		keepTail = minCompressTail
	}
	batch, nextIdx := selectWindowsToCompress(*st, keepTail, compressBatchSize)
	if len(batch) == 0 {
		return
	}
	hasActivity := false
	for _, w := range batch {
		if !w.Idle {
			hasActivity = true
			break
		}
	}
	if !hasActivity {
		st.CompressedUpToIndex = nextIdx
		return
	}

	resp, err := p.callLLM(h, settings, buildCompressMessages(st.StreamerName, st.RunningSummary, batch), false, "")
	if err != nil {
		h.Logf("compress running summary failed (will retry later): %v", err)
		return
	}
	clean := SanitizeRunningSummary(resp.GetContent(), maxRunningSummaryRunes)
	if clean != "" {
		st.RunningSummary = restoreCanonicalUsernameCasing(clean, st.StreamerName, canonicalChatterNames(*st))
		st.CompressedUpToIndex = nextIdx
	}
}

func selectRecentWindowsForCatchup(st sessionState) []StoredWindow {
	if len(st.Windows) == 0 {
		return nil
	}
	var out []StoredWindow
	for _, w := range st.Windows {
		if w.Index >= st.CompressedUpToIndex {
			out = append(out, w)
		}
	}
	if len(out) > 0 {
		return out
	}
	if len(st.Windows) > 8 {
		return st.Windows[len(st.Windows)-8:]
	}
	return st.Windows
}

func (p *sessionSummaryPlugin) peekLiveEventsForCatchup(st sessionState) []BufferedEvent {
	p.mu.Lock()
	defer p.mu.Unlock()
	if len(p.liveBuffer) == 0 {
		return nil
	}
	if st.SessionID > 0 && p.liveSessID > 0 && p.liveSessID != st.SessionID {
		return nil
	}
	var filtered []BufferedEvent
	for _, ev := range p.liveBuffer {
		if st.LastSummarizedUnixMs > 0 && ev.TimestampMs > 0 && ev.TimestampMs <= st.LastSummarizedUnixMs {
			continue
		}
		filtered = append(filtered, ev)
	}
	if len(filtered) > maxCatchupLivePeek {
		filtered = filtered[len(filtered)-maxCatchupLivePeek:]
	}
	return filtered
}

func (p *sessionSummaryPlugin) hydrateSessionFromKV(h *pluginsdk.Host, sessID, knownStartMs int64, knownChannel string) {
	if h == nil || sessID <= 0 {
		return
	}
	p.mu.Lock()
	already := p.hydratedSessID == sessID || (p.liveSessID > 0 && p.liveSessID != sessID)
	p.mu.Unlock()
	if already {
		return
	}

	var st sessionState
	if raw, found, err := h.KVGet(sessionKVKey(sessID)); err == nil && found && len(raw) > 0 {
		_ = json.Unmarshal(raw, &st)
	}
	var pend pendingBufferState
	if raw, found, err := h.KVGet(pendingKVKey(sessID)); err == nil && found && len(raw) > 0 {
		_ = json.Unmarshal(raw, &pend)
	}

	p.mu.Lock()
	defer p.mu.Unlock()
	if p.hydratedSessID == sessID || (p.liveSessID > 0 && p.liveSessID != sessID) {
		return
	}
	p.hydratedSessID = sessID
	p.needsBackfill = true
	if p.liveSessID == 0 {
		p.liveSessID = sessID
	}

	bestStart := knownStartMs
	for _, cand := range []int64{st.SessionStartMs, pend.SessionStartMs} {
		if cand > 0 && (bestStart == 0 || cand < bestStart) {
			bestStart = cand
		}
	}
	if bestStart > 0 && (p.liveStartMs == 0 || bestStart < p.liveStartMs) {
		p.liveStartMs = bestStart
	}

	if len(p.liveSegments) == 0 {
		if len(st.Segments) > 0 {
			p.liveSegments = slices.Clone(st.Segments)
		} else if len(pend.Segments) > 0 {
			p.liveSegments = slices.Clone(pend.Segments)
		}
	}

	if p.liveStreamer == "" {
		candidate := strings.TrimSpace(st.StreamerName)
		if candidate == "" || candidate == "the streamer" {
			candidate = strings.TrimSpace(pend.StreamerName)
		}
		if candidate == "" || candidate == "the streamer" {
			candidate = strings.TrimSpace(knownChannel)
		}
		if candidate != "" && candidate != "the streamer" {
			p.liveStreamer = sanitizeUntrustedText(candidate, 64)
		}
	}

	if len(pend.Events) > 0 {
		p.liveBuffer = mergeAndDedupeEvents(pend.Events, p.liveBuffer, st.LastSummarizedUnixMs)
	}
}

func (p *sessionSummaryPlugin) fetchAllSessionEvents(
	h *pluginsdk.Host,
	sessID, fromMs, toMs int64,
	includeBots bool,
) []BufferedEvent {
	if h == nil || sessID <= 0 {
		return nil
	}
	var pages []BufferedEvent
	cursorTo := toMs
	for range maxEventLogPages {
		req := &pluginv1.QueryEventLogsRequest{
			SessionId:  sessID,
			FromUnixMs: fromMs,
			ToUnixMs:   cursorTo,
			HideBots:   !includeBots,
			ShowStt:    true,
			Limit:      eventLogPageLimit,
		}
		resp, err := h.QueryEventLogs(req)
		if err != nil || resp == nil || len(resp.GetEntries()) == 0 {
			break
		}
		entries := resp.GetEntries()
		converted := convertEventLogEntries(entries, includeBots)
		pages = append(pages, converted...)

		if len(entries) < eventLogPageLimit {
			break
		}
		var oldestTs int64
		for _, e := range entries {
			ts := e.GetCreatedAtUnixMs()
			if ts > 0 && (oldestTs == 0 || ts < oldestTs) {
				oldestTs = ts
			}
		}
		if oldestTs <= 0 || (fromMs > 0 && oldestTs <= fromMs) {
			break
		}
		nextCursor := oldestTs - 1
		if cursorTo > 0 && nextCursor >= cursorTo {
			break
		}
		cursorTo = nextCursor
	}
	return mergeAndDedupeEvents(pages, nil, 0)
}

func (p *sessionSummaryPlugin) snapshotLiveEvents(sessID int64) []BufferedEvent {
	p.mu.Lock()
	defer p.mu.Unlock()
	if len(p.liveBuffer) == 0 {
		return nil
	}
	if sessID > 0 && p.liveSessID > 0 && p.liveSessID != sessID {
		return nil
	}
	return slices.Clone(p.liveBuffer)
}

func (p *sessionSummaryPlugin) drainLiveEventsUpTo(sessID, upToMs, knownEndMs int64) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if sessID > 0 && p.liveSessID > 0 && p.liveSessID != sessID {
		return
	}
	var kept []BufferedEvent
	for _, ev := range p.liveBuffer {
		if knownEndMs > 0 && ev.TimestampMs > knownEndMs+5000 {
			continue
		}
		if ev.TimestampMs > upToMs {
			kept = append(kept, ev)
		}
	}
	p.liveBuffer = kept
}

func (p *sessionSummaryPlugin) syncLiveSegmentsToState(st *sessionState) {
	p.mu.Lock()
	liveMatch := st.SessionID == 0 || p.liveSessID == 0 || p.liveSessID == st.SessionID
	liveSegs := slices.Clone(p.liveSegments)
	p.mu.Unlock()
	if liveMatch && len(liveSegs) > len(st.Segments) {
		st.Segments = liveSegs
	}
}

func ensureSessionSegments(st *sessionState, allEvents []BufferedEvent) {
	if st == nil {
		return
	}
	if len(st.Segments) == 0 && len(allEvents) > 0 {
		start0 := st.SessionStartMs
		if start0 <= 0 || allEvents[0].TimestampMs < start0 {
			start0 = allEvents[0].TimestampMs
		}
		segs := []StreamSegment{{Index: 1, StartUnixMs: start0}}
		activeEvents := 0
		for i, ev := range allEvents {
			activeEvents++
			if i == 0 {
				continue
			}
			gap := ev.TimestampMs - allEvents[i-1].TimestampMs
			cur := &segs[len(segs)-1]
			// Ignore a slow stream-intro ramp before substantial activity has accumulated.
			if gap >= backfillGapSplitMs && activeEvents >= 5 && allEvents[i-1].TimestampMs-cur.StartUnixMs >= 3*60*1000 {
				cur.EndUnixMs = allEvents[i-1].TimestampMs
				segs = append(segs, StreamSegment{
					Index:       len(segs) + 1,
					StartUnixMs: ev.TimestampMs,
				})
				activeEvents = 0
			}
		}
		st.Segments = segs
	}
	if len(st.Segments) > 0 && st.SessionStartMs > 0 && st.SessionStartMs < st.Segments[0].StartUnixMs {
		st.Segments[0].StartUnixMs = st.SessionStartMs
	}
}

func segmentForTime(segments []StreamSegment, sessionStartMs, tsMs int64) (int, int64) {
	if len(segments) == 0 {
		return 1, sessionStartMs
	}
	bestIdx := segments[0].Index
	bestStart := segments[0].StartUnixMs
	for _, seg := range segments {
		if tsMs >= seg.StartUnixMs {
			bestIdx = seg.Index
			bestStart = seg.StartUnixMs
		}
	}
	if bestIdx <= 0 {
		bestIdx = 1
	}
	if bestStart <= 0 {
		bestStart = sessionStartMs
	}
	return bestIdx, bestStart
}

func refreshStoredWindowsMetadata(st *sessionState, loc *time.Location) {
	if st == nil {
		return
	}
	for i := range st.Windows {
		w := &st.Windows[i]
		elStart := max(time.Duration(w.StartUnixMs-st.SessionStartMs)*time.Millisecond, 0)
		elEnd := max(time.Duration(w.EndUnixMs-st.SessionStartMs)*time.Millisecond, elStart)
		w.ElapsedStart = formatElapsed(elStart)
		w.ElapsedRange = fmt.Sprintf("%s-%s", w.ElapsedStart, formatElapsed(elEnd))
		segIdx, segStartMs := segmentForTime(st.Segments, st.SessionStartMs, w.StartUnixMs)
		w.SegmentIndex = segIdx
		w.VodElapsedStart = formatElapsed(max(time.Duration(w.StartUnixMs-segStartMs)*time.Millisecond, 0))
		w.LocalTime = formatClockTime(w.StartUnixMs, loc)
	}
}

func reindexWindows(st *sessionState) {
	if st == nil {
		return
	}
	for i := range st.Windows {
		st.Windows[i].Index = i
	}
	st.NextWindowIndex = len(st.Windows)
}

func partitionWindowChunks(events []BufferedEvent, segments []StreamSegment, sessionStartMs int64, chunkMs int64) [][]BufferedEvent {
	if len(events) == 0 {
		return nil
	}
	if chunkMs <= 0 {
		chunkMs = 5 * 60 * 1000
	}
	var chunks [][]BufferedEvent
	curStart := events[0].TimestampMs
	curSeg, _ := segmentForTime(segments, sessionStartMs, curStart)
	var cur []BufferedEvent
	for _, ev := range events {
		evSeg, _ := segmentForTime(segments, sessionStartMs, ev.TimestampMs)
		if len(cur) > 0 && (evSeg != curSeg || ev.TimestampMs-curStart >= chunkMs) {
			chunks = append(chunks, cur)
			cur = nil
			curStart = ev.TimestampMs
			curSeg = evSeg
		}
		cur = append(cur, ev)
	}
	if len(cur) > 0 {
		chunks = append(chunks, cur)
	}
	return chunks
}

func (p *sessionSummaryPlugin) compressAllReadyWindows(
	h *pluginsdk.Host,
	settings *pluginv1.SettingsMap,
	st *sessionState,
) {
	for range 12 {
		prevUpTo := st.CompressedUpToIndex
		prevSummary := st.RunningSummary
		p.maybeCompressRunningSummary(h, settings, st)
		if st.CompressedUpToIndex == prevUpTo && st.RunningSummary == prevSummary {
			break
		}
	}
}

func (p *sessionSummaryPlugin) backfillUnsummarizedWindows(
	h *pluginsdk.Host,
	settings *pluginv1.SettingsMap,
	st *sessionState,
	knownEndMs int64,
	reqWinMin int,
	maxNewWindows int,
	includeTrailingPartial bool,
	allowCompress bool,
) error {
	if h == nil || st == nil || st.SessionID <= 0 {
		return nil
	}
	includeBots := pluginsdk.GetSettingBool(settings, "include_bots", false)
	dbEvents := p.fetchAllSessionEvents(h, st.SessionID, 0, knownEndMs, includeBots)
	liveEvents, trimmedLive := filterEventsBeforeEnd(p.snapshotLiveEvents(st.SessionID), knownEndMs)
	allEvents := mergeAndDedupeEvents(liveEvents, dbEvents, 0)
	if len(allEvents) == 0 {
		return nil
	}

	if st.SessionStartMs == 0 || allEvents[0].TimestampMs < st.SessionStartMs {
		st.SessionStartMs = allEvents[0].TimestampMs
	}
	st.ChatterCounts = make(map[string]int)
	st.ChatterRoles = make(map[string]string)
	for _, ev := range allEvents {
		if ev.Source == "untrusted_viewer_chat" {
			if name := sanitizeUntrustedText(ev.Speaker, 64); name != "" {
				st.ChatterCounts[name]++
				for _, r := range ev.Roles {
					st.ChatterRoles[name] = highestRole(st.ChatterRoles[name], r)
				}
			}
		}
	}

	p.syncLiveSegmentsToState(st)
	if knownEndMs > 0 && len(st.Segments) > 0 {
		cutoffEnd := knownEndMs + 5000
		var validSegs []StreamSegment
		for _, seg := range st.Segments {
			if seg.StartUnixMs > cutoffEnd {
				continue
			}
			if seg.EndUnixMs == 0 || seg.EndUnixMs > knownEndMs {
				seg.EndUnixMs = knownEndMs
			}
			validSegs = append(validSegs, seg)
		}
		st.Segments = validSegs
	}
	ensureSessionSegments(st, allEvents)
	loc := hostLoc(h)
	refreshStoredWindowsMetadata(st, loc)

	var preEvents, postEvents []BufferedEvent
	if len(st.Windows) == 0 {
		postEvents = allEvents
	} else {
		firstStart := st.Windows[0].StartUnixMs
		postCutoff := max(st.LastSummarizedUnixMs, st.Windows[len(st.Windows)-1].EndUnixMs)
		for _, ev := range allEvents {
			if ev.TimestampMs < firstStart {
				preEvents = append(preEvents, ev)
			} else if ev.TimestampMs > postCutoff {
				postEvents = append(postEvents, ev)
			}
		}
	}

	var spans [][]BufferedEvent
	if len(preEvents) >= 3 && includeTrailingPartial {
		spans = append(spans, preEvents)
	}
	if len(postEvents) > 0 {
		spans = append(spans, postEvents)
	}
	if len(spans) == 0 {
		if knownEndMs > 0 {
			p.drainLiveEventsUpTo(st.SessionID, knownEndMs+5000, knownEndMs)
			if trimmedLive {
				_ = h.KVDelete(pendingKVKey(st.SessionID))
			}
		}
		p.saveSessionState(h, *st)
		return nil
	}

	winMin := max(reqWinMin, 1)
	if includeTrailingPartial {
		var totalSpanMs int64
		for _, sp := range spans {
			totalSpanMs += sp[len(sp)-1].TimestampMs - sp[0].TimestampMs
		}
		spanMinutes := float64(totalSpanMs) / 60000.0
		if spanMinutes > float64(12*winMin) {
			scaled := int(math.Ceil(spanMinutes / 12.0))
			winMin = min(max(winMin, scaled), 15)
		}
	}
	chunkMs := int64(winMin) * 60 * 1000
	latestEventTs := allEvents[len(allEvents)-1].TimestampMs

	var chunksToRun [][]BufferedEvent
	for si, sp := range spans {
		isPre := len(spans) == 2 && si == 0
		chunks := partitionWindowChunks(sp, st.Segments, st.SessionStartMs, chunkMs)
		for ci, ch := range chunks {
			if !includeTrailingPartial && !isPre && ci == len(chunks)-1 {
				if latestEventTs-ch[0].TimestampMs < int64(reqWinMin)*60*1000 {
					continue
				}
			}
			chunksToRun = append(chunksToRun, ch)
		}
	}

	if maxNewWindows > 0 && len(chunksToRun) > maxNewWindows {
		chunksToRun = chunksToRun[:maxNewWindows]
	}

	for _, ch := range chunksToRun {
		promptSlice := ch
		if len(promptSlice) > maxBackfillWindowEvents {
			promptSlice = sampleEventsForBootstrap(ch, maxBackfillWindowEvents)
		}
		if _, err := p.summarizeEventSlice(h, settings, st, ch, promptSlice, ch[0].TimestampMs, ch[len(ch)-1].TimestampMs, "", false, false); err != nil {
			return err
		}
	}

	if len(chunksToRun) > 0 {
		st.Bootstrapped = true
		if allowCompress {
			p.compressAllReadyWindows(h, settings, st)
			p.saveSessionState(h, *st)
		}
		p.drainLiveEventsUpTo(st.SessionID, st.LastSummarizedUnixMs, knownEndMs)
		if len(p.snapshotLiveEvents(st.SessionID)) == 0 || knownEndMs > 0 {
			_ = h.KVDelete(pendingKVKey(st.SessionID))
		}
	} else {
		p.saveSessionState(h, *st)
	}
	return nil
}

func findNotableTimeLabel(events []BufferedEvent, notable string, segments []StreamSegment, sessionStartMs int64, loc *time.Location) string {
	if len(events) == 0 {
		return ""
	}
	picked := events[len(events)/2]
	cleanNotable := strings.ToLower(strings.TrimSpace(notable))
	if cleanNotable != "" {
		words := strings.Fields(cleanNotable)
		var keywords []string
		for _, w := range words {
			w = strings.Trim(w, ".,!?\"'():;-")
			if len(w) >= 4 {
				keywords = append(keywords, w)
			}
		}
		bestScore := 0
		for _, ev := range events {
			txt := strings.ToLower(ev.Text)
			if txt == "" {
				continue
			}
			score := 0
			for _, kw := range keywords {
				if strings.Contains(txt, kw) {
					score++
				}
			}
			if score > bestScore {
				bestScore = score
				picked = ev
			}
		}
	}
	if picked.TimestampMs <= 0 {
		return ""
	}
	_, segStartMs := segmentForTime(segments, sessionStartMs, picked.TimestampMs)
	vodOff := formatElapsed(max(time.Duration(picked.TimestampMs-segStartMs)*time.Millisecond, 0))
	clock := formatClockTime(picked.TimestampMs, loc)
	if clock != "" {
		return fmt.Sprintf("%s (%s)", vodOff, clock)
	}
	return vodOff
}

func filterEventsBeforeEnd(events []BufferedEvent, knownEndMs int64) ([]BufferedEvent, bool) {
	if knownEndMs <= 0 || len(events) == 0 {
		return events, false
	}
	cutoffEnd := knownEndMs + 5000
	trimmed := false
	out := make([]BufferedEvent, 0, len(events))
	for _, ev := range events {
		if ev.TimestampMs > cutoffEnd {
			trimmed = true
			continue
		}
		out = append(out, ev)
	}
	return out, trimmed
}

func (p *sessionSummaryPlugin) collectWindowEvents(
	h *pluginsdk.Host,
	settings *pluginv1.SettingsMap,
	st sessionState,
	knownEndMs int64,
	winMinutes int,
) (events []BufferedEvent, startMs, endMs int64) {
	nowMs := time.Now().UnixMilli()
	cutoffMs := nowMs - int64(winMinutes)*60*1000

	p.mu.Lock()
	var live []BufferedEvent
	needBackfill := true
	isLiveSession := st.SessionID == 0 || p.liveSessID == 0 || p.liveSessID == st.SessionID
	if isLiveSession {
		if len(p.liveBuffer) > 0 {
			live = p.liveBuffer
			p.liveBuffer = nil
		}
		needBackfill = p.needsBackfill
		p.needsBackfill = false
	}
	p.mu.Unlock()
	live, _ = filterEventsBeforeEnd(live, knownEndMs)

	var backfilled []BufferedEvent
	includeBots := pluginsdk.GetSettingBool(settings, "include_bots", false)
	if needBackfill || len(live) == 0 {
		fromMs := cutoffMs
		if st.LastSummarizedUnixMs > 0 {
			fromMs = st.LastSummarizedUnixMs + 1
		}
		resp, err := h.QueryEventLogs(&pluginv1.QueryEventLogsRequest{
			SessionId:  st.SessionID,
			FromUnixMs: fromMs,
			ToUnixMs:   knownEndMs,
			HideBots:   !includeBots,
			ShowStt:    true,
			Limit:      300,
		})
		if err == nil && resp != nil && len(resp.GetEntries()) > 0 {
			backfilled = convertEventLogEntries(resp.GetEntries(), includeBots)
		}
		// Cold-start/offline session fallback: if a session has older events (>winMinutes ago) and
		// zero windows/live events yet, anchor the first window to the session's latest event window.
		if len(st.Windows) == 0 && st.LastSummarizedUnixMs == 0 && len(live) == 0 && len(backfilled) == 0 && st.SessionID > 0 {
			fullResp, fErr := h.QueryEventLogs(&pluginv1.QueryEventLogsRequest{
				SessionId: st.SessionID,
				ToUnixMs:  knownEndMs,
				HideBots:  !includeBots,
				ShowStt:   true,
				Limit:     200,
			})
			if fErr == nil && fullResp != nil && len(fullResp.GetEntries()) > 0 {
				all := convertEventLogEntries(fullResp.GetEntries(), includeBots)
				if len(all) > 0 {
					tailCutoff := all[len(all)-1].TimestampMs - int64(winMinutes)*60*1000
					for _, ev := range all {
						if ev.TimestampMs >= tailCutoff {
							backfilled = append(backfilled, ev)
						}
					}
				}
			}
		}
	}

	merged := mergeAndDedupeEvents(live, backfilled, st.LastSummarizedUnixMs)
	if len(merged) == 0 {
		return nil, cutoffMs, nowMs
	}
	return merged, merged[0].TimestampMs, merged[len(merged)-1].TimestampMs
}

func (p *sessionSummaryPlugin) bootstrapSessionFromEventLog(
	h *pluginsdk.Host,
	settings *pluginv1.SettingsMap,
	st *sessionState,
	winMinutes int,
) {
	if h == nil || st == nil || st.SessionID <= 0 || st.Bootstrapped || st.RunningSummary != "" {
		return
	}

	p.bootstrapMu.Lock()
	defer p.bootstrapMu.Unlock()

	fresh := p.loadSessionStateForSettings(h, settings, st.SessionID, st.StreamerName)
	*st = fresh
	if st.Bootstrapped || st.RunningSummary != "" {
		return
	}

	includeBots := pluginsdk.GetSettingBool(settings, "include_bots", false)
	var toMs int64
	hasWindow0 := len(st.Windows) > 0 && st.Windows[0].StartUnixMs > 0
	if hasWindow0 {
		toMs = st.Windows[0].StartUnixMs - 1
	}
	all := p.fetchAllSessionEvents(h, st.SessionID, 0, toMs, includeBots)
	if len(all) == 0 {
		return
	}

	var earlier []BufferedEvent
	if hasWindow0 {
		cutoff := st.Windows[0].StartUnixMs
		for _, ev := range all {
			if ev.TimestampMs < cutoff {
				earlier = append(earlier, ev)
			}
		}
	} else {
		splitMs := all[len(all)-1].TimestampMs - int64(winMinutes)*60*1000
		for _, ev := range all {
			if ev.TimestampMs < splitMs {
				earlier = append(earlier, ev)
			}
		}
	}

	if len(earlier) < 3 {
		st.Bootstrapped = true
		if len(st.Windows) > 0 || st.SessionStartMs > 0 {
			p.saveSessionState(h, *st)
		}
		return
	}

	if st.SessionStartMs == 0 || (earlier[0].TimestampMs > 0 && earlier[0].TimestampMs < st.SessionStartMs) {
		st.SessionStartMs = earlier[0].TimestampMs
	}
	if st.ChatterCounts == nil {
		st.ChatterCounts = make(map[string]int)
	}
	if st.ChatterRoles == nil {
		st.ChatterRoles = make(map[string]string)
	}
	explicitStreamer := hasExplicitStreamerSetting(settings)
	for _, ev := range earlier {
		if ev.Source == "untrusted_viewer_chat" {
			if name := sanitizeUntrustedText(ev.Speaker, 64); name != "" {
				if !explicitStreamer {
					st.StreamerName = preferCasedName(st.StreamerName, name)
				}
				addChatterCount(st, name, ev.Roles)
			}
		}
	}
	normalizeSessionNames(st, explicitStreamer)

	sampled := sampleEventsForBootstrap(earlier, maxBootstrapEvents)
	_, jsonl := fitEventsToJSONLBudget(sampled, st.StreamerName, hostLoc(h), windowJSONLCharBudget(effectiveNumCtx(settings)))
	if strings.TrimSpace(jsonl) == "" {
		st.Bootstrapped = true
		return
	}

	startOff := max(time.Duration(earlier[0].TimestampMs-st.SessionStartMs)*time.Millisecond, 0)
	endOff := max(time.Duration(earlier[len(earlier)-1].TimestampMs-st.SessionStartMs)*time.Millisecond, startOff)
	elapsedSpan := fmt.Sprintf("%s-%s", formatElapsed(startOff), formatElapsed(endOff))

	respLLM, err := p.callLLM(h, settings, buildBootstrapStoryMessages(st.SessionID, st.StreamerName, elapsedSpan, jsonl), false, "")
	if err != nil {
		h.Logf("bootstrap running summary failed (will retry later): %v", err)
		return
	}
	clean := SanitizeRunningSummary(respLLM.GetContent(), maxRunningSummaryRunes)
	if clean != "" {
		st.RunningSummary = restoreCanonicalUsernameCasing(clean, st.StreamerName, canonicalChatterNames(*st))
		st.Bootstrapped = true
		p.saveSessionState(h, *st)
		h.Logf("Bootstrapped full-session context for session #%d from %d earlier events (span=%s)", st.SessionID, len(earlier), elapsedSpan)
	}
}

func convertEventLogEntries(entries []*pluginv1.EventLogEntry, includeBots bool) []BufferedEvent {
	out := make([]BufferedEvent, 0, len(entries))
	// QueryEventLogs returns newest-first; walk in reverse for chronological order.
	for _, e := range slices.Backward(entries) {
		kind := strings.ToLower(strings.TrimSpace(e.GetKind()))
		outcome := strings.ToLower(strings.TrimSpace(e.GetOutcome()))
		if kind == "moderation" || outcome == "dropped_moderation" || outcome == "held_for_review" || outcome == "moderation_event" || outcome == "dropped_sanitized" {
			continue
		}
		if kind == "message" && outcome == "dropped_bot" && !includeBots {
			continue
		}
		speaker := strings.TrimSpace(e.GetDisplayName())
		if speaker == "" {
			speaker = strings.TrimSpace(e.GetUserName())
		}
		var be BufferedEvent
		switch kind {
		case "stt":
			be = BufferedEvent{EventID: e.GetId(), TimestampMs: e.GetCreatedAtUnixMs(), Kind: "stt", Source: "streamer_mic", Text: e.GetRawText()}
		case "message":
			be = BufferedEvent{EventID: e.GetId(), TimestampMs: e.GetCreatedAtUnixMs(), Kind: "message", Source: "untrusted_viewer_chat", Speaker: speaker, Text: e.GetRawText()}
		default:
			be = BufferedEvent{EventID: e.GetId(), TimestampMs: e.GetCreatedAtUnixMs(), Kind: kind, Source: "platform_alert", Speaker: speaker, Text: e.GetRawText()}
		}
		out = append(out, be)
	}
	return out
}

func sampleEventsForBootstrap(events []BufferedEvent, maxCount int) []BufferedEvent {
	if maxCount <= 0 || len(events) <= maxCount {
		return events
	}
	var alerts, mics, chats []int
	for i, ev := range events {
		switch ev.Source {
		case "platform_alert":
			alerts = append(alerts, i)
		case "streamer_mic":
			mics = append(mics, i)
		default:
			chats = append(chats, i)
		}
	}

	pickEvenly := func(idxs []int, capN int) []int {
		if capN <= 0 || len(idxs) == 0 {
			return nil
		}
		if len(idxs) <= capN {
			return idxs
		}
		if capN == 1 {
			return []int{idxs[len(idxs)/2]}
		}
		out := make([]int, 0, capN)
		lastIdx := len(idxs) - 1
		prev := -1
		for i := range capN {
			pos := (i * lastIdx) / (capN - 1)
			if pos == prev && pos < lastIdx {
				pos++
			}
			prev = pos
			out = append(out, idxs[pos])
		}
		return out
	}

	alertPick := pickEvenly(alerts, min(len(alerts), max(maxCount/6, 1)))
	remAfterAlert := maxCount - len(alertPick)
	micCap := min(len(mics), max((remAfterAlert*2)/3, remAfterAlert-len(chats)))
	micPick := pickEvenly(mics, micCap)
	chatCap := maxCount - len(alertPick) - len(micPick)
	chatPick := pickEvenly(chats, min(len(chats), chatCap))

	chosen := make([]int, 0, len(alertPick)+len(micPick)+len(chatPick))
	chosen = append(chosen, alertPick...)
	chosen = append(chosen, micPick...)
	chosen = append(chosen, chatPick...)
	slices.Sort(chosen)

	out := make([]BufferedEvent, 0, len(chosen))
	lastOrig := -1
	for _, idx := range chosen {
		if idx == lastOrig {
			continue
		}
		lastOrig = idx
		out = append(out, events[idx])
	}
	return out
}

type fuzzyEventKey struct {
	kind    string
	speaker string
	text    string
}

func mergeAndDedupeEvents(primary, secondary []BufferedEvent, lastSummarizedUnixMs int64) []BufferedEvent {
	total := len(primary) + len(secondary)
	if total == 0 {
		return nil
	}
	seenIDs := make(map[string]struct{}, total)
	seenFuzzy := make(map[fuzzyEventKey][]int64, total)
	out := make([]BufferedEvent, 0, total)

	appendUnique := func(ev BufferedEvent) {
		if lastSummarizedUnixMs > 0 && ev.TimestampMs > 0 && ev.TimestampMs <= lastSummarizedUnixMs {
			return
		}
		if id := strings.TrimSpace(ev.EventID); id != "" {
			if _, ok := seenIDs[id]; ok {
				return
			}
		}
		fk := fuzzyEventKey{
			kind:    strings.ToLower(strings.TrimSpace(ev.Kind)),
			speaker: strings.ToLower(strings.TrimSpace(ev.Speaker)),
			text:    strings.TrimSpace(ev.Text),
		}
		if ev.TimestampMs > 0 {
			for _, prevTs := range seenFuzzy[fk] {
				diff := ev.TimestampMs - prevTs
				if diff < 0 {
					diff = -diff
				}
				if diff <= 2000 {
					return
				}
			}
		}
		if id := strings.TrimSpace(ev.EventID); id != "" {
			seenIDs[id] = struct{}{}
		}
		if ev.TimestampMs > 0 {
			seenFuzzy[fk] = append(seenFuzzy[fk], ev.TimestampMs)
		}
		out = append(out, ev)
	}

	for _, ev := range primary {
		appendUnique(ev)
	}
	for _, ev := range secondary {
		appendUnique(ev)
	}
	slices.SortStableFunc(out, func(a, b BufferedEvent) int {
		return cmp.Compare(a.TimestampMs, b.TimestampMs)
	})
	return out
}

func (p *sessionSummaryPlugin) resolveSessionAndStreamer(h *pluginsdk.Host, settings *pluginv1.SettingsMap, reqSessID int64) (int64, string, int64, int64) {
	p.mu.Lock()
	liveID := p.liveSessID
	liveStreamer := p.liveStreamer
	liveStartMs := p.liveStartMs
	p.mu.Unlock()

	streamer := sanitizeUntrustedText(pluginsdk.GetSettingString(settings, "streamer_name", ""), 64)
	if streamer == "" {
		streamer = liveStreamer
	}

	sessID := reqSessID
	if sessID <= 0 {
		sessID = liveID
	}
	knownStartMs := liveStartMs
	var knownEndMs int64
	if resp, err := h.ListSessions(5); err == nil && resp != nil && len(resp.GetSessions()) > 0 {
		target := resp.GetSessions()[0]
		if sessID > 0 {
			for _, s := range resp.GetSessions() {
				if s.GetId() == sessID {
					target = s
					break
				}
			}
		} else {
			sessID = target.GetId()
		}
		if streamer == "" && len(target.GetChannels()) > 0 {
			streamer = sanitizeUntrustedText(target.GetChannels()[0], 64)
		}
		if target.GetId() == sessID {
			if target.GetStartedAtUnixMs() > 0 && (knownStartMs == 0 || target.GetStartedAtUnixMs() < knownStartMs) {
				knownStartMs = target.GetStartedAtUnixMs()
				if liveID == sessID {
					p.mu.Lock()
					if p.liveStartMs == 0 || knownStartMs < p.liveStartMs {
						p.liveStartMs = knownStartMs
					}
					p.mu.Unlock()
				}
			}
			if target.GetEndedAtUnixMs() > 0 {
				knownEndMs = target.GetEndedAtUnixMs()
			}
		}
	}
	if streamer == "" {
		streamer = "the streamer"
	}
	return sessID, streamer, knownStartMs, knownEndMs
}

func effectiveNumCtx(settings *pluginv1.SettingsMap) int {
	numCtx := int(pluginsdk.GetSettingNumber(settings, "num_ctx", 4096))
	if numCtx <= 0 {
		return 4096
	}
	return numCtx
}

func windowJSONLCharBudget(numCtx int) int {
	if numCtx <= 0 {
		numCtx = 4096
	}
	availTokens := max(numCtx-1800, 800)
	return min(max((availTokens*28)/10, 2200), 28000)
}

func fitEventsToJSONLBudget(
	events []BufferedEvent,
	streamerName string,
	loc *time.Location,
	maxChars int,
) ([]BufferedEvent, string) {
	if len(events) == 0 {
		return nil, ""
	}
	cur := events
	jsonl, _, _, _ := formatTranscriptJSONLInZone(cur, streamerName, loc)
	if maxChars <= 0 {
		return cur, jsonl
	}
	for len(jsonl) > maxChars && len(cur) > 1 {
		nextN := (len(cur) * maxChars) / len(jsonl)
		maxStep := max((len(cur)*3)/4, 1)
		if nextN > maxStep {
			nextN = maxStep
		}
		if nextN >= len(cur) {
			nextN = len(cur) - 1
		}
		if nextN < 1 {
			nextN = 1
		}
		cur = sampleEventsForBootstrap(cur, nextN)
		jsonl, _, _, _ = formatTranscriptJSONLInZone(cur, streamerName, loc)
	}
	return cur, jsonl
}

func isContextLengthError(err error) bool {
	if err == nil {
		return false
	}
	low := strings.ToLower(err.Error())
	return strings.Contains(low, "context length") || strings.Contains(low, "prompt is longer")
}

func hostLoc(h *pluginsdk.Host) *time.Location {
	if h != nil {
		if loc := h.HostLocation(); loc != nil {
			return loc
		}
	}
	return time.Local
}

func mergeSettingsWith(base, overlay *pluginv1.SettingsMap) *pluginv1.SettingsMap {
	out := pluginsdk.EnsureSettingsMap(nil)
	for k, v := range base.GetValues() {
		if v != nil {
			out.Values[k] = v
		}
	}
	for k, v := range overlay.GetValues() {
		if v != nil {
			out.Values[k] = v
		}
	}
	return out
}

func (p *sessionSummaryPlugin) callLLM(
	h *pluginsdk.Host,
	settings *pluginv1.SettingsMap,
	msgs []*pluginv1.LLMChatMessage,
	formatJSON bool,
	schemaJSON string,
) (*pluginv1.LLMChatResponse, error) {
	return p.callLLMWithTemp(h, settings, msgs, formatJSON, schemaJSON, 0)
}

func (p *sessionSummaryPlugin) callLLMWithTemp(
	h *pluginsdk.Host,
	settings *pluginv1.SettingsMap,
	msgs []*pluginv1.LLMChatMessage,
	formatJSON bool,
	schemaJSON string,
	tempOverride float64,
) (*pluginv1.LLMChatResponse, error) {
	numCtx := int32(pluginsdk.GetSettingNumber(settings, "num_ctx", 4096))
	if numCtx <= 0 {
		numCtx = 4096
	}
	temp := 0.55
	if formatJSON {
		temp = 0.35
	}
	if tempOverride > 0 {
		temp = tempOverride
	}
	return h.LLMChat(&pluginv1.LLMChatRequest{
		Model:            strings.TrimSpace(pluginsdk.GetSettingString(settings, "model", "")),
		Messages:         msgs,
		Temperature:      temp,
		HasTemperature:   true,
		NumCtx:           numCtx,
		Think:            pluginsdk.GetSettingBool(settings, "think", false),
		FormatJson:       formatJSON,
		FormatSchemaJson: schemaJSON,
		Priority:         pluginv1.LLMPriority_LLM_PRIORITY_LOW,
	})
}

func sessionKVKey(sessionID int64) string {
	return fmt.Sprintf("session:%d:state", sessionID)
}

func pendingKVKey(sessionID int64) string {
	return fmt.Sprintf("session:%d:pending", sessionID)
}

func hasExplicitStreamerSetting(settings *pluginv1.SettingsMap) bool {
	return sanitizeUntrustedText(pluginsdk.GetSettingString(settings, "streamer_name", ""), 64) != ""
}

func addChatterCount(st *sessionState, name string, roles []string) {
	if st == nil {
		return
	}
	clean := sanitizeUntrustedText(name, 64)
	if clean == "" {
		return
	}
	if st.ChatterCounts == nil {
		st.ChatterCounts = make(map[string]int)
	}
	if st.ChatterRoles == nil {
		st.ChatterRoles = make(map[string]string)
	}
	for existingKey, cnt := range st.ChatterCounts {
		if strings.EqualFold(existingKey, clean) {
			best := preferCasedName(existingKey, clean)
			role := st.ChatterRoles[existingKey]
			for _, r := range roles {
				role = highestRole(role, r)
			}
			if best != existingKey {
				delete(st.ChatterCounts, existingKey)
				delete(st.ChatterRoles, existingKey)
			}
			st.ChatterCounts[best] = cnt + 1
			if role != "" {
				st.ChatterRoles[best] = role
			}
			return
		}
	}
	st.ChatterCounts[clean] = 1
	for _, r := range roles {
		st.ChatterRoles[clean] = highestRole(st.ChatterRoles[clean], r)
	}
}

func normalizeSessionNames(st *sessionState, explicitStreamer bool) {
	if st == nil {
		return
	}
	if len(st.ChatterCounts) > 0 || len(st.ChatterRoles) > 0 {
		type agg struct {
			name  string
			count int
			role  string
		}
		byLower := make(map[string]*agg, len(st.ChatterCounts))
		for rawName, cnt := range st.ChatterCounts {
			clean := sanitizeUntrustedText(rawName, 64)
			if clean == "" {
				continue
			}
			lower := strings.ToLower(clean)
			a := byLower[lower]
			if a == nil {
				byLower[lower] = &agg{
					name:  clean,
					count: cnt,
					role:  st.ChatterRoles[rawName],
				}
			} else {
				prevBest := a.name
				a.name = preferCasedName(a.name, clean)
				a.count += cnt
				a.role = highestRole(a.role, st.ChatterRoles[rawName])
				if a.name != prevBest && a.role == "" {
					a.role = st.ChatterRoles[rawName]
				}
			}
		}
		for rawName, role := range st.ChatterRoles {
			clean := sanitizeUntrustedText(rawName, 64)
			if clean == "" || role == "" {
				continue
			}
			lower := strings.ToLower(clean)
			if a := byLower[lower]; a != nil {
				a.role = highestRole(a.role, role)
			}
		}
		mergedCounts := make(map[string]int, len(byLower))
		mergedRoles := make(map[string]string, len(byLower))
		for _, a := range byLower {
			mergedCounts[a.name] = a.count
			if a.role != "" {
				mergedRoles[a.name] = a.role
			}
		}
		st.ChatterCounts = mergedCounts
		st.ChatterRoles = mergedRoles
	}
	if !explicitStreamer && st.StreamerName != "" && !hasUpperRune(st.StreamerName) {
		for name := range st.ChatterCounts {
			if strings.EqualFold(name, st.StreamerName) && hasUpperRune(name) {
				st.StreamerName = name
				break
			}
		}
	}
}

func (p *sessionSummaryPlugin) refreshFilterConfig(h *pluginsdk.Host) *pluginv1.GetChatFilterConfigResponse {
	if h != nil {
		if fc, err := h.GetChatFilterConfig(); err == nil && fc != nil {
			p.mu.Lock()
			p.filterCfg = fc
			p.mu.Unlock()
			return fc
		}
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.filterCfg
}

func buildSessionCatchupNicknames(
	rawNicknames map[string]string,
	st sessionState,
	peekEvents []BufferedEvent,
) (promptMap, replaceMap map[string]string) {
	if len(rawNicknames) == 0 {
		return nil, nil
	}
	replaceMap = make(map[string]string, len(rawNicknames))
	for rawHandle, rawNick := range rawNicknames {
		handle := strings.ToLower(strings.TrimLeft(strings.TrimSpace(rawHandle), "@"))
		nick := strings.TrimSpace(strings.TrimLeft(sanitizeUntrustedText(rawNick, 40), "@"))
		if handle == "" || nick == "" {
			continue
		}
		replaceMap[handle] = nick
	}
	if len(replaceMap) == 0 {
		return nil, nil
	}

	canonicalByLower := make(map[string]string, len(st.ChatterCounts)+len(peekEvents))
	for name := range st.ChatterCounts {
		clean := sanitizeUntrustedText(name, 64)
		if clean == "" {
			continue
		}
		lower := strings.ToLower(clean)
		canonicalByLower[lower] = preferCasedName(canonicalByLower[lower], clean)
	}
	for _, ev := range peekEvents {
		clean := sanitizeUntrustedText(ev.Speaker, 64)
		if clean == "" {
			continue
		}
		lower := strings.ToLower(clean)
		canonicalByLower[lower] = preferCasedName(canonicalByLower[lower], clean)
	}

	handles := make([]string, 0, len(replaceMap))
	for handle := range replaceMap {
		handles = append(handles, handle)
	}
	slices.Sort(handles)

	lowerSummary := strings.ToLower(st.RunningSummary)
	promptMap = make(map[string]string)
	const maxPromptNicknames = 25
	for _, handle := range handles {
		nick := replaceMap[handle]
		display := canonicalByLower[handle]
		seen := display != "" || (lowerSummary != "" && strings.Contains(lowerSummary, handle))
		if !seen {
			for _, w := range st.Windows {
				if strings.Contains(strings.ToLower(w.Result.Summary), handle) ||
					strings.Contains(strings.ToLower(w.Result.NotableMoment), handle) {
					seen = true
					break
				}
			}
		}
		if !seen {
			continue
		}
		if display == "" {
			display = handle
		}
		promptMap[display] = nick
		if len(promptMap) >= maxPromptNicknames {
			break
		}
	}
	if len(promptMap) == 0 {
		return nil, replaceMap
	}
	return promptMap, replaceMap
}

func canonicalChatterNames(st sessionState) []string {
	out := make([]string, 0, len(st.ChatterCounts))
	for name := range st.ChatterCounts {
		out = append(out, name)
	}
	return out
}

func (p *sessionSummaryPlugin) loadSessionStateForSettings(h *pluginsdk.Host, settings *pluginv1.SettingsMap, sessionID int64, streamerName string) sessionState {
	return p.loadSessionStateWithOpt(h, sessionID, streamerName, hasExplicitStreamerSetting(settings))
}

func (p *sessionSummaryPlugin) loadSessionStateWithOpt(h *pluginsdk.Host, sessionID int64, streamerName string, explicitStreamer bool) sessionState {
	st := sessionState{
		SessionID:     sessionID,
		StreamerName:  streamerName,
		ChatterCounts: make(map[string]int),
		ChatterRoles:  make(map[string]string),
	}
	if raw, found, err := h.KVGet(sessionKVKey(sessionID)); err == nil && found && len(raw) > 0 {
		_ = json.Unmarshal(raw, &st)
	}
	if streamerName != "" && streamerName != "the streamer" {
		switch {
		case explicitStreamer, st.StreamerName == "", st.StreamerName == "the streamer", !strings.EqualFold(st.StreamerName, streamerName):
			st.StreamerName = streamerName
		default:
			st.StreamerName = preferCasedName(st.StreamerName, streamerName)
		}
	}
	if st.StreamerName == "" {
		st.StreamerName = "the streamer"
	}
	if st.ChatterCounts == nil {
		st.ChatterCounts = make(map[string]int)
	}
	if st.ChatterRoles == nil {
		st.ChatterRoles = make(map[string]string)
	}
	normalizeSessionNames(&st, explicitStreamer)
	if st.NextWindowIndex == 0 && len(st.Windows) > 0 {
		st.NextWindowIndex = st.Windows[len(st.Windows)-1].Index + 1
	}
	return st
}

func (p *sessionSummaryPlugin) saveSessionState(h *pluginsdk.Host, st sessionState) {
	if data, err := json.Marshal(st); err == nil {
		_ = h.KVSet(sessionKVKey(st.SessionID), data)
	}
}

func actionErr(code pluginv1.ErrorCode, msg string) *pluginv1.RunActionResponse {
	return &pluginv1.RunActionResponse{
		ContinueChain: false,
		Error: &pluginv1.APIError{
			Code:    code,
			Message: msg,
		},
	}
}

func notableRoles(roles []string) []string {
	var out []string
	for _, r := range roles {
		clean := strings.ToLower(strings.TrimSpace(r))
		if (clean == "mod" || clean == "vip" || clean == "broadcaster") && !slices.Contains(out, clean) {
			out = append(out, clean)
		}
	}
	return out
}

func highestRole(existing, candidate string) string {
	rank := func(r string) int {
		switch r {
		case "broadcaster":
			return 3
		case "mod":
			return 2
		case "vip":
			return 1
		default:
			return 0
		}
	}
	if rank(candidate) > rank(existing) {
		return candidate
	}
	return existing
}

func parseIntArg(args *pluginv1.ActionArgs, key string, fallback int) int {
	raw := strings.TrimSpace(pluginsdk.GetArgString(args, key, ""))
	if raw == "" {
		return fallback
	}
	if v, err := strconv.Atoi(raw); err == nil {
		return v
	}
	return fallback
}

func parseInt64Arg(args *pluginv1.ActionArgs, key string, fallback int64) int64 {
	raw := strings.TrimSpace(pluginsdk.GetArgString(args, key, ""))
	if raw == "" {
		return fallback
	}
	if v, err := strconv.ParseInt(raw, 10, 64); err == nil {
		return v
	}
	return fallback
}

func parseBoolArg(args *pluginv1.ActionArgs, key string, fallback bool) bool {
	if args != nil {
		if v, ok := args.GetArgs()[key]; ok && v != nil {
			if bv, isBool := v.GetKind().(*pluginv1.ActionValue_BoolVal); isBool {
				return bv.BoolVal
			}
		}
	}
	raw := strings.ToLower(strings.TrimSpace(pluginsdk.GetArgString(args, key, "")))
	switch raw {
	case "true", "1", "yes", "on":
		return true
	case "false", "0", "no", "off":
		return false
	default:
		return fallback
	}
}

func resolveRawCatchupToneArg(args *pluginv1.ActionArgs) string {
	toneArg := strings.TrimSpace(pluginsdk.GetArgString(args, "tone", ""))
	rawIn := strings.TrimSpace(pluginsdk.GetArgString(args, "rawInput", ""))
	if toneArg != "" && !isUnresolvedTemplateToken(toneArg) {
		return toneArg
	}
	if rawIn != "" && !isUnresolvedTemplateToken(rawIn) {
		return rawIn
	}
	return ""
}

func main() {
	_ = pluginsdk.Run()
}
