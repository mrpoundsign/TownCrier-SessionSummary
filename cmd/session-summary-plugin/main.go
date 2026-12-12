package main

import (
	"cmp"
	"encoding/json"
	"fmt"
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
	startupBootstrapTimerID = "startup_bootstrap"
	startupBootstrapDelayMs = 3000
	resumeLookbackMs        = 60 * 60 * 1000
)

var pluginVersion = "0.1.0"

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
	ChatterCounts        map[string]int    `json:"chatter_counts,omitempty"`
	ChatterRoles         map[string]string `json:"chatter_roles,omitempty"`
}

type pendingBufferState struct {
	SessionID      int64           `json:"session_id"`
	SessionStartMs int64           `json:"session_start_ms,omitempty"`
	StreamerName   string          `json:"streamer_name,omitempty"`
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
			"stt_transcript",
		},
		Permissions: &pluginv1.Permissions{
			ReadEvents: true,
			KvStorage:  true,
			RunActions: true,
			UseLlm:     true,
		},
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
		},
		Actions: []*pluginv1.ActionDescriptor{
			{
				Id:          "summarize_window",
				Name:        "Summarize Recent Window",
				Category:    "Session Summary",
				Description: "Summarizes the current buffered 5-minute window (or recent event log) at low GPU priority and stores it for !catchup and recaps.",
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
				Description: "Generates a chat/TTS-safe TL;DR (%catchup%) with optional allowlisted tone (e.g. %rawInput%).",
				ParamsSchema: []*pluginv1.SettingField{
					{
						Key:         "tone",
						Label:       "Tone (or %rawInput%)",
						Type:        pluginv1.SettingFieldType_SETTING_FIELD_TYPE_TEXT,
						Placeholder: "%rawInput%",
						Help:        "Optional preset tone (e.g. dry-sarcasm, noir, nature-doc, corporate-minutes, pirate). Unrecognized values safely fall back to Default Style.",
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
				Description: "Generates Stream Notes, Chapters, and/or Chat Highlights (%recap%, %chapters%, %highlights%, %export_path%).",
				ParamsSchema: []*pluginv1.SettingField{
					{
						Key:          "mode",
						Label:        "Output Mode",
						Type:         pluginv1.SettingFieldType_SETTING_FIELD_TYPE_SELECT,
						DefaultValue: &pluginv1.SettingValue{Kind: &pluginv1.SettingValue_StringVal{StringVal: "both"}},
						Options: []*pluginv1.SelectOption{
							{Label: "Chapters + Highlights (Both)", Value: "both"},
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
	st := p.loadSessionState(h, sessID, streamer)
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
	var events []BufferedEvent
	if len(p.liveBuffer) > 0 {
		src := p.liveBuffer
		if len(src) > maxPersistedEvents {
			src = src[len(src)-maxPersistedEvents:]
		}
		events = slices.Clone(src)
	}
	p.mu.Unlock()

	if h != nil && sessID > 0 && len(events) > 0 {
		pend := pendingBufferState{
			SessionID:      sessID,
			SessionStartMs: startMs,
			StreamerName:   streamer,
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

func (p *sessionSummaryPlugin) OnEvent(ev *pluginv1.StreamEvent) error {
	if ev == nil {
		return nil
	}
	kind := strings.ToLower(strings.TrimSpace(ev.GetKind()))
	if kind == "" || kind == "moderation" {
		return nil
	}

	p.mu.Lock()
	defer p.mu.Unlock()

	if p.shouldSkipBotLocked(ev) {
		return nil
	}
	p.ensureLiveSessionLocked(ev.GetStreamSessionId(), ev.GetTimestampUnixMs(), ev.GetChannel())

	speaker := strings.TrimSpace(ev.GetDisplayName())
	if speaker == "" {
		speaker = strings.TrimSpace(ev.GetUserName())
	}
	ts := ev.GetTimestampUnixMs()
	if ts <= 0 {
		ts = time.Now().UnixMilli()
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

	if slices.Contains(ev.GetRoles(), "broadcaster") && p.liveStreamer == "" && speaker != "" {
		p.liveStreamer = sanitizeUntrustedText(speaker, 64)
	}
	p.appendLiveEventLocked(be)
	return nil
}

func (p *sessionSummaryPlugin) OnVoiceTranscript(ev *pluginv1.VoiceTranscriptEvent) error {
	if ev == nil {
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
		p.hydratedSessID = 0
		p.needsBackfill = false
	} else if p.liveSessID == 0 && sessID > 0 {
		p.liveSessID = sessID
	}
	if p.liveStartMs == 0 && tsMs > 0 {
		p.liveStartMs = tsMs
	}
	if p.liveStreamer == "" && strings.TrimSpace(channel) != "" {
		p.liveStreamer = sanitizeUntrustedText(channel, 64)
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
	defaultStyle := pluginsdk.GetSettingString(settings, "default_style", "default")
	rawTone := firstNonEmptyArg(args, "tone", "rawInput")
	toneName, toneGuidance, fellBack := ResolveViewerCatchupTone(rawTone, defaultStyle)
	if fellBack {
		h.Logf("Unrecognized !catchup tone %q rejected by allowlist; falling back to %q", sanitizeUntrustedText(rawTone, 40), toneName)
	}

	sessID, streamerName, knownStartMs := p.resolveSessionAndStreamer(h, settings, reqSessID)
	p.hydrateSessionFromKV(h, sessID, knownStartMs, streamerName)
	st := p.loadSessionState(h, sessID, streamerName)
	winMin := max(int(pluginsdk.GetSettingNumber(settings, "window_minutes", 5)), 1)
	p.bootstrapSessionFromEventLog(h, settings, &st, winMin)

	// If no windows are stored yet, summarize recent minutes on the fly so !catchup works immediately.
	if len(st.Windows) == 0 {
		fbMin := max(winMin, 15)
		if argFb := parseIntArg(args, "fallback_minutes", 0); argFb > 0 {
			fbMin = argFb
		}
		if _, updated, err := p.summarizeAndStoreWindow(h, settings, sessID, fbMin, ""); err == nil {
			st = updated
		}
	}

	var catchupText string
	if len(st.Windows) == 0 && st.RunningSummary == "" {
		catchupText = st.StreamerName + "'s stream hasn't logged enough chat or mic activity to summarize yet."
	} else {
		recentWindows := selectRecentWindowsForCatchup(st)
		peekEvents := p.peekLiveEventsForCatchup(st)
		livePeekJSONL, _, _, _ := formatTranscriptJSONL(peekEvents, st.StreamerName)
		msgs := buildCatchupMessages(st.StreamerName, st.RunningSummary, recentWindows, livePeekJSONL, toneName, toneGuidance)
		resp, err := p.callLLM(h, settings, msgs, false, "")
		if err != nil {
			return actionErr(pluginv1.ErrorCode_ERROR_CODE_INTERNAL, fmt.Sprintf("llm catchup failed: %v", err)), nil
		}
		catchupText = SanitizeChatSafe(resp.GetContent(), maxCatchupChars)
	}

	out := pluginsdk.EnsureActionArgs(nil)
	pluginsdk.SetArgString(out, "catchup", catchupText)
	pluginsdk.SetArgString(out, "catchup_tone", toneName)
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

	sessID, streamerName, knownStartMs := p.resolveSessionAndStreamer(h, settings, reqSessID)
	p.hydrateSessionFromKV(h, sessID, knownStartMs, streamerName)
	st := p.loadSessionState(h, sessID, streamerName)
	winMin := max(int(pluginsdk.GetSettingNumber(settings, "window_minutes", 5)), 1)
	p.bootstrapSessionFromEventLog(h, settings, &st, winMin)
	if len(st.Windows) == 0 {
		if _, updated, err := p.summarizeAndStoreWindow(h, settings, sessID, 30, ""); err == nil {
			st = updated
		}
	}
	if len(st.Windows) == 0 {
		return actionErr(pluginv1.ErrorCode_ERROR_CODE_NOT_FOUND, "no events or stored windows available to summarize"), nil
	}

	var chaptersMD, highlightsMD, recapOnly string
	if mode == "both" || mode == "chapters" {
		resp, err := p.callLLM(h, settings, buildChaptersMessages(st.SessionID, st.StreamerName, st.RunningSummary, st.Windows, styleGuidance), false, "")
		if err != nil {
			return actionErr(pluginv1.ErrorCode_ERROR_CODE_INTERNAL, fmt.Sprintf("chapters llm failed: %v", err)), nil
		}
		chaptersMD = SanitizeMarkdownOutput(resp.GetContent())
		recapOnly = extractRecapSection(chaptersMD)
	}
	if mode == "both" || mode == "highlights" {
		top := sortTopChatters(st.ChatterCounts, st.ChatterRoles)
		resp, err := p.callLLM(h, settings, buildHighlightsMessages(st.StreamerName, st.RunningSummary, top, st.Windows, styleGuidance), false, "")
		if err != nil {
			return actionErr(pluginv1.ErrorCode_ERROR_CODE_INTERNAL, fmt.Sprintf("highlights llm failed: %v", err)), nil
		}
		highlightsMD = SanitizeMarkdownOutput(resp.GetContent())
	}

	var fullMD strings.Builder
	fmt.Fprintf(&fullMD, "# Session #%d Summary — %s (`style=%s`)\n\n", st.SessionID, st.StreamerName, styleName)
	if chaptersMD != "" {
		fullMD.WriteString(chaptersMD)
		fullMD.WriteString("\n\n")
	}
	if highlightsMD != "" {
		fullMD.WriteString(highlightsMD)
		fullMD.WriteString("\n\n")
	}
	markdownStr := strings.TrimSpace(fullMD.String())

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
	pluginsdk.SetArgString(out, "style", styleName)
	pluginsdk.SetArgInt(out, "window_count", int64(len(st.Windows)))
	pluginsdk.SetArgInt(out, "session_id", st.SessionID)
	pluginsdk.SetArgString(out, "streamer_name", st.StreamerName)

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
	sessID, streamerName, knownStartMs := p.resolveSessionAndStreamer(h, settings, reqSessID)
	p.hydrateSessionFromKV(h, sessID, knownStartMs, streamerName)
	st := p.loadSessionState(h, sessID, streamerName)
	p.bootstrapSessionFromEventLog(h, settings, &st, winMinutes)

	events, winStartMs, winEndMs := p.collectWindowEvents(h, settings, st, winMinutes)
	if st.SessionStartMs == 0 && knownStartMs > 0 {
		st.SessionStartMs = knownStartMs
	}
	if st.SessionStartMs == 0 && winStartMs > 0 {
		st.SessionStartMs = winStartMs
	}
	if st.SessionStartMs == 0 {
		st.SessionStartMs = time.Now().Add(-time.Duration(winMinutes) * time.Minute).UnixMilli()
	}

	// Merge chatter counts from this window's deduplicated events into sessionState.
	if st.ChatterCounts == nil {
		st.ChatterCounts = make(map[string]int)
	}
	if st.ChatterRoles == nil {
		st.ChatterRoles = make(map[string]string)
	}
	var maxEventTs int64
	for _, ev := range events {
		if ev.TimestampMs > maxEventTs {
			maxEventTs = ev.TimestampMs
		}
		if ev.Source == "untrusted_viewer_chat" {
			if name := sanitizeUntrustedText(ev.Speaker, 64); name != "" {
				st.ChatterCounts[name]++
				for _, r := range ev.Roles {
					st.ChatterRoles[name] = highestRole(st.ChatterRoles[name], r)
				}
			}
		}
	}

	elStart := max(time.Duration(winStartMs-st.SessionStartMs)*time.Millisecond, 0)
	elEnd := max(time.Duration(winEndMs-st.SessionStartMs)*time.Millisecond, elStart+time.Duration(winMinutes)*time.Minute)
	elapsedStartStr := formatElapsed(elStart)
	elapsedRange := fmt.Sprintf("%s-%s", elapsedStartStr, formatElapsed(elEnd))

	jsonl, sttCnt, chatCnt, alertCnt := formatTranscriptJSONL(events, st.StreamerName)
	var sw StoredWindow
	sw.Index = st.NextWindowIndex
	st.NextWindowIndex++
	sw.StartUnixMs = winStartMs
	sw.EndUnixMs = winEndMs
	sw.ElapsedStart = elapsedStartStr
	sw.ElapsedRange = elapsedRange
	sw.STTCount = sttCnt
	sw.ChatCount = chatCnt
	sw.AlertCount = alertCnt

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
			if !st.Windows[i].Idle {
				history = append(history, st.Windows[i])
			}
		}
		slices.Reverse(history)

		msgs := buildWindowMessages(elapsedRange, sttCnt, chatCnt, alertCnt, jsonl, st.RunningSummary, history, st.StreamerName, styleGuidance)
		resp, err := p.callLLM(h, settings, msgs, true, windowSummarySchemaJSON)
		if err != nil {
			return StoredWindow{}, st, fmt.Errorf("llm window summary: %w", err)
		}
		var ws WindowSummary
		if err := json.Unmarshal([]byte(stripCodeFences(resp.GetContent())), &ws); err != nil {
			return StoredWindow{}, st, fmt.Errorf("parse window summary json: %w", err)
		}
		SanitizeWindowSummary(&ws)
		sw.Result = ws
	}

	st.Windows = append(st.Windows, sw)
	if maxEventTs > st.LastSummarizedUnixMs {
		st.LastSummarizedUnixMs = maxEventTs
	}
	p.maybeCompressRunningSummary(h, settings, &st)
	maxStored := max(int(pluginsdk.GetSettingNumber(settings, "max_stored_windows", 60)), 5)
	if len(st.Windows) > maxStored {
		st.Windows = st.Windows[len(st.Windows)-maxStored:]
	}
	p.saveSessionState(h, st)
	if st.SessionID > 0 {
		_ = h.KVDelete(pendingKVKey(st.SessionID))
	}
	return sw, st, nil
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
		st.RunningSummary = clean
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

	bestStart := st.SessionStartMs
	if bestStart <= 0 {
		bestStart = pend.SessionStartMs
	}
	if bestStart <= 0 {
		bestStart = knownStartMs
	}
	if bestStart > 0 && (p.liveStartMs == 0 || bestStart < p.liveStartMs) {
		p.liveStartMs = bestStart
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

func (p *sessionSummaryPlugin) collectWindowEvents(
	h *pluginsdk.Host,
	settings *pluginv1.SettingsMap,
	st sessionState,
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

	fresh := p.loadSessionState(h, st.SessionID, st.StreamerName)
	*st = fresh
	if st.Bootstrapped || st.RunningSummary != "" {
		return
	}

	includeBots := pluginsdk.GetSettingBool(settings, "include_bots", false)
	req := &pluginv1.QueryEventLogsRequest{
		SessionId: st.SessionID,
		HideBots:  !includeBots,
		ShowStt:   true,
		Limit:     1000,
	}
	hasWindow0 := len(st.Windows) > 0 && st.Windows[0].StartUnixMs > 0
	if hasWindow0 {
		req.ToUnixMs = st.Windows[0].StartUnixMs - 1
	}

	resp, err := h.QueryEventLogs(req)
	if err != nil || resp == nil || len(resp.GetEntries()) == 0 {
		return
	}
	all := convertEventLogEntries(resp.GetEntries(), includeBots)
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
	for _, ev := range earlier {
		if ev.Source == "untrusted_viewer_chat" {
			if name := sanitizeUntrustedText(ev.Speaker, 64); name != "" {
				st.ChatterCounts[name]++
				for _, r := range ev.Roles {
					st.ChatterRoles[name] = highestRole(st.ChatterRoles[name], r)
				}
			}
		}
	}

	sampled := sampleEventsForBootstrap(earlier, maxBootstrapEvents)
	jsonl, _, _, _ := formatTranscriptJSONL(sampled, st.StreamerName)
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
		st.RunningSummary = clean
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

func (p *sessionSummaryPlugin) resolveSessionAndStreamer(h *pluginsdk.Host, settings *pluginv1.SettingsMap, reqSessID int64) (int64, string, int64) {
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
	if sessID <= 0 || streamer == "" || knownStartMs == 0 {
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
			if target.GetStartedAtUnixMs() > 0 && (knownStartMs == 0 || target.GetStartedAtUnixMs() < knownStartMs) {
				knownStartMs = target.GetStartedAtUnixMs()
			}
		}
	}
	if streamer == "" {
		streamer = "the streamer"
	}
	return sessID, streamer, knownStartMs
}

func (p *sessionSummaryPlugin) callLLM(
	h *pluginsdk.Host,
	settings *pluginv1.SettingsMap,
	msgs []*pluginv1.LLMChatMessage,
	formatJSON bool,
	schemaJSON string,
) (*pluginv1.LLMChatResponse, error) {
	numCtx := int32(pluginsdk.GetSettingNumber(settings, "num_ctx", 4096))
	if numCtx <= 0 {
		numCtx = 4096
	}
	return h.LLMChat(&pluginv1.LLMChatRequest{
		Model:            strings.TrimSpace(pluginsdk.GetSettingString(settings, "model", "")),
		Messages:         msgs,
		Temperature:      0.35,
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

func (p *sessionSummaryPlugin) loadSessionState(h *pluginsdk.Host, sessionID int64, streamerName string) sessionState {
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
		st.StreamerName = streamerName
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

func firstNonEmptyArg(args *pluginv1.ActionArgs, keys ...string) string {
	for _, k := range keys {
		if v := strings.TrimSpace(pluginsdk.GetArgString(args, k, "")); v != "" {
			return v
		}
	}
	return ""
}

func main() {
	_ = pluginsdk.Run()
}
