// SPDX-License-Identifier: AGPL-3.0-only

package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"time"

	_ "modernc.org/sqlite" // Pure-Go SQLite driver
)

// SessionInfo summarizes a recorded livestream session from stream_sessions and event_logs.
type SessionInfo struct {
	ID           int64
	StartedAt    time.Time
	EndedAt      time.Time
	Platforms    []string
	Channels     []string
	StreamerName string `json:"streamer_name,omitempty"`
	TotalEvents  int
	ChatEvents   int
	STTEvents    int
	AlertEvents  int
}

// EventRow represents a single chronological row from event_logs.
type EventRow struct {
	CreatedAt      time.Time
	Kind           string
	Outcome        string
	DisplayName    string
	UserName       string
	Roles          []string
	RawText        string
	TranslatedText string
	RewardTitle    string
	ItemName       string
	Currency       string
	Amount         float64
	Count          int
}

// TranscriptEvent is a JSON-encoded event line fed to the LLM inside a bucket transcript,
// isolating untrusted viewer fields from first-party mic speech and timestamps.
type TranscriptEvent struct {
	Time       string   `json:"t"`
	Source     string   `json:"src"`
	Speaker    string   `json:"user,omitempty"`
	Roles      []string `json:"roles,omitempty"`
	Kind       string   `json:"kind,omitempty"`
	Text       string   `json:"text"`
	Translated string   `json:"en,omitempty"`
}

// Bucket groups contiguous session events into a fixed time window.
type Bucket struct {
	Index               int
	StartTime           time.Time
	EndTime             time.Time
	ElapsedStart        time.Duration
	ElapsedEnd          time.Duration
	Events              []EventRow
	STTCount            int
	ChatCount           int
	BotCount            int
	AlertCount          int
	FilteredUnsafeCount int
	Transcript          string
}

// ChatterCount tracks message counts and notable role for a single non-bot chatter.
type ChatterCount struct {
	Name  string `json:"name"`
	Count int    `json:"count"`
	Role  string `json:"role,omitempty"`
}

// SessionStats aggregates basic participation metrics for a session.
type SessionStats struct {
	TotalEvents         int            `json:"total_events"`
	STTCount            int            `json:"stt_count"`
	ChatCount           int            `json:"chat_count"`
	BotCount            int            `json:"bot_count"`
	AlertCount          int            `json:"alert_count"`
	FilteredUnsafeCount int            `json:"filtered_unsafe_count"`
	UniqueChatters      int            `json:"unique_chatters"`
	TopChatters         []ChatterCount `json:"top_chatters"`
}

// openReadOnlyDB opens a SQLite database strictly read-only with busy_timeout and query_only.
func openReadOnlyDB(path string) (*sql.DB, error) {
	trimmed := strings.TrimSpace(path)
	if trimmed == "" {
		return nil, errors.New("database path is empty")
	}
	absPath, err := filepath.Abs(trimmed)
	if err != nil {
		return nil, fmt.Errorf("resolve db path: %w", err)
	}

	slashed := filepath.ToSlash(absPath)
	// Ensure Windows drive paths become file:///C:/...
	if !strings.HasPrefix(slashed, "/") {
		slashed = "/" + slashed
	}
	encodedPath := escapeURIPath(slashed)
	dsn := "file://" + encodedPath + "?mode=ro&_pragma=busy_timeout(5000)&_pragma=query_only(ON)"

	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, fmt.Errorf("open read-only sqlite db: %w", err)
	}
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := db.PingContext(ctx); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("ping read-only sqlite db: %w", err)
	}
	return db, nil
}

func escapeURIPath(p string) string {
	var b strings.Builder
	b.Grow(len(p))
	for i := 0; i < len(p); i++ {
		switch p[i] {
		case '%':
			b.WriteString("%25")
		case ' ':
			b.WriteString("%20")
		case '#':
			b.WriteString("%23")
		case '?':
			b.WriteString("%3F")
		default:
			b.WriteByte(p[i])
		}
	}
	return b.String()
}

// ListSessions returns the most recent sessions ordered by started_at descending.
func ListSessions(ctx context.Context, db *sql.DB, limit int) ([]SessionInfo, error) {
	if limit <= 0 {
		limit = 20
	}
	const q = `
SELECT
	s.id,
	s.started_at,
	s.ended_at,
	s.platforms_json,
	s.channels_json,
	COUNT(e.id) AS total_events,
	COALESCE(SUM(CASE WHEN e.kind = 'message' THEN 1 ELSE 0 END), 0) AS chat_events,
	COALESCE(SUM(CASE WHEN e.kind = 'stt' THEN 1 ELSE 0 END), 0) AS stt_events,
	COALESCE(SUM(CASE WHEN e.kind NOT IN ('message', 'stt', 'moderation') AND e.kind != '' THEN 1 ELSE 0 END), 0) AS alert_events
FROM stream_sessions s
LEFT JOIN event_logs e ON e.session_id = s.id
GROUP BY s.id
ORDER BY s.started_at DESC
LIMIT ?`

	rows, err := db.QueryContext(ctx, q, limit)
	if err != nil {
		return nil, fmt.Errorf("query sessions: %w", err)
	}
	defer func() { _ = rows.Close() }()

	var out []SessionInfo
	for rows.Next() {
		var (
			info                        SessionInfo
			startMs, endMs              int64
			platformsJSON, channelsJSON string
		)
		if err := rows.Scan(
			&info.ID,
			&startMs,
			&endMs,
			&platformsJSON,
			&channelsJSON,
			&info.TotalEvents,
			&info.ChatEvents,
			&info.STTEvents,
			&info.AlertEvents,
		); err != nil {
			return nil, fmt.Errorf("scan session row: %w", err)
		}
		if startMs > 0 {
			info.StartedAt = time.UnixMilli(startMs).Local()
		}
		if endMs > 0 {
			info.EndedAt = time.UnixMilli(endMs).Local()
		}
		_ = json.Unmarshal([]byte(platformsJSON), &info.Platforms)
		_ = json.Unmarshal([]byte(channelsJSON), &info.Channels)
		out = append(out, info)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate sessions: %w", err)
	}
	return out, nil
}

// ResolveStreamerName finds the best human-readable display name for the streamer.
// Explicit override wins; otherwise it looks up the channel's display_name in event_logs
// (e.g. resolving channel "mrpoundsign" -> "MrPoundsign").
func ResolveStreamerName(ctx context.Context, db *sql.DB, session SessionInfo, override string) string {
	if trimmed := sanitizeUntrustedText(override, 64); trimmed != "" {
		return trimmed
	}

	const q = `
SELECT display_name
FROM event_logs
WHERE LOWER(user_name) = LOWER(?) AND display_name != '' AND LOWER(display_name) NOT IN ('you', 'streamer')
ORDER BY created_at DESC
LIMIT 1`

	if db != nil {
		for _, ch := range session.Channels {
			chClean := strings.TrimSpace(ch)
			if chClean == "" {
				continue
			}
			var display string
			if err := db.QueryRowContext(ctx, q, chClean).Scan(&display); err == nil {
				if clean := sanitizeUntrustedText(display, 64); clean != "" {
					return clean
				}
			}
		}
	}

	for _, ch := range session.Channels {
		if clean := sanitizeUntrustedText(ch, 64); clean != "" {
			return clean
		}
	}
	return "the streamer"
}

// LoadSessionEvents loads all events for a session ordered chronologically.
func LoadSessionEvents(ctx context.Context, db *sql.DB, sessionID int64) ([]EventRow, error) {
	const q = `
SELECT
	created_at,
	kind,
	outcome,
	display_name,
	user_name,
	roles_json,
	raw_text,
	translated_text,
	reward_title,
	item_name,
	currency,
	amount,
	count
FROM event_logs
WHERE session_id = ?
ORDER BY created_at ASC, rowid ASC`

	rows, err := db.QueryContext(ctx, q, sessionID)
	if err != nil {
		return nil, fmt.Errorf("query session events: %w", err)
	}
	defer func() { _ = rows.Close() }()

	var out []EventRow
	for rows.Next() {
		var (
			ev        EventRow
			createdMs int64
			rolesJSON string
		)
		if err := rows.Scan(
			&createdMs,
			&ev.Kind,
			&ev.Outcome,
			&ev.DisplayName,
			&ev.UserName,
			&rolesJSON,
			&ev.RawText,
			&ev.TranslatedText,
			&ev.RewardTitle,
			&ev.ItemName,
			&ev.Currency,
			&ev.Amount,
			&ev.Count,
		); err != nil {
			return nil, fmt.Errorf("scan event row: %w", err)
		}
		ev.CreatedAt = time.UnixMilli(createdMs).Local()
		_ = json.Unmarshal([]byte(rolesJSON), &ev.Roles)
		out = append(out, ev)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate event rows: %w", err)
	}
	return out, nil
}

func isUnsafeOutcome(kind, outcome string) bool {
	if kind == "moderation" {
		return true
	}
	switch outcome {
	case "dropped_moderation", "held_for_review", "moderation_event", "dropped_sanitized":
		return true
	default:
		return false
	}
}

func notableRoles(roles []string) []string {
	var out []string
	for _, r := range roles {
		switch strings.ToLower(strings.TrimSpace(r)) {
		case "mod", "vip", "broadcaster":
			clean := strings.ToLower(strings.TrimSpace(r))
			if !slices.Contains(out, clean) {
				out = append(out, clean)
			}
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

// BuildBuckets groups chronological events into contiguous time windows and computes stats.
func BuildBuckets(events []EventRow, window time.Duration, includeBots bool, streamerName string) ([]Bucket, SessionStats) {
	var stats SessionStats
	if len(events) == 0 || window <= 0 {
		return nil, stats
	}

	t0 := events[0].CreatedAt
	lastT := events[len(events)-1].CreatedAt
	maxIdx := max(int(lastT.Sub(t0)/window), 0)

	buckets := make([]Bucket, maxIdx+1)
	for i := range buckets {
		startOff := time.Duration(i) * window
		endOff := time.Duration(i+1) * window
		buckets[i] = Bucket{
			Index:        i,
			StartTime:    t0.Add(startOff),
			EndTime:      t0.Add(endOff),
			ElapsedStart: startOff,
			ElapsedEnd:   endOff,
		}
	}

	chatterCounts := make(map[string]int)
	chatterRoles := make(map[string]string)
	for _, ev := range events {
		idx := max(int(ev.CreatedAt.Sub(t0)/window), 0)
		if idx >= len(buckets) {
			idx = len(buckets) - 1
		}

		kind := strings.ToLower(strings.TrimSpace(ev.Kind))
		outcome := strings.ToLower(strings.TrimSpace(ev.Outcome))

		if isUnsafeOutcome(kind, outcome) {
			stats.FilteredUnsafeCount++
			buckets[idx].FilteredUnsafeCount++
			continue
		}

		isBotMsg := kind == "message" && outcome == "dropped_bot"
		if isBotMsg {
			stats.BotCount++
			buckets[idx].BotCount++
			if !includeBots {
				continue
			}
		}

		stats.TotalEvents++
		buckets[idx].Events = append(buckets[idx].Events, ev)

		switch kind {
		case "stt":
			stats.STTCount++
			buckets[idx].STTCount++
		case "message":
			stats.ChatCount++
			buckets[idx].ChatCount++
			if !isBotMsg {
				name := sanitizeUntrustedText(preferredSpeaker(ev), 64)
				if name != "" {
					chatterCounts[name]++
					for _, r := range notableRoles(ev.Roles) {
						chatterRoles[name] = highestRole(chatterRoles[name], r)
					}
				}
			}
		default:
			if kind != "" {
				stats.AlertCount++
				buckets[idx].AlertCount++
			}
		}
	}

	cleanStreamer := sanitizeUntrustedText(streamerName, 64)
	if strings.EqualFold(cleanStreamer, "the streamer") {
		cleanStreamer = ""
	}
	for i := range buckets {
		buckets[i].Transcript = formatBucketTranscript(buckets[i].Events, cleanStreamer)
	}

	stats.UniqueChatters = len(chatterCounts)
	stats.TopChatters = make([]ChatterCount, 0, len(chatterCounts))
	for name, count := range chatterCounts {
		stats.TopChatters = append(stats.TopChatters, ChatterCount{
			Name:  name,
			Count: count,
			Role:  chatterRoles[name],
		})
	}
	sort.Slice(stats.TopChatters, func(i, j int) bool {
		if stats.TopChatters[i].Count != stats.TopChatters[j].Count {
			return stats.TopChatters[i].Count > stats.TopChatters[j].Count
		}
		return strings.ToLower(stats.TopChatters[i].Name) < strings.ToLower(stats.TopChatters[j].Name)
	})
	if len(stats.TopChatters) > 15 {
		stats.TopChatters = stats.TopChatters[:15]
	}

	return buckets, stats
}

func preferredSpeaker(ev EventRow) string {
	if s := strings.TrimSpace(ev.DisplayName); s != "" {
		return s
	}
	return strings.TrimSpace(ev.UserName)
}

func formatBucketTranscript(events []EventRow, streamerName string) string {
	if len(events) == 0 {
		return ""
	}
	var b strings.Builder
	for _, ev := range events {
		ts := ev.CreatedAt.Format("15:04:05")
		kind := strings.ToLower(strings.TrimSpace(ev.Kind))
		speaker := sanitizeUntrustedText(preferredSpeaker(ev), 64)

		var line TranscriptEvent
		switch kind {
		case "stt":
			text := sanitizeUntrustedText(ev.RawText, 600)
			if text == "" {
				continue
			}
			line = TranscriptEvent{
				Time:    ts,
				Source:  "streamer_mic",
				Speaker: streamerName,
				Text:    text,
			}
		case "message":
			text := sanitizeUntrustedText(ev.RawText, 400)
			if text == "" {
				continue
			}
			if speaker == "" {
				speaker = "viewer"
			}
			trans := sanitizeUntrustedText(ev.TranslatedText, 400)
			if strings.EqualFold(trans, text) {
				trans = ""
			}
			line = TranscriptEvent{
				Time:       ts,
				Source:     "untrusted_viewer_chat",
				Speaker:    speaker,
				Roles:      notableRoles(ev.Roles),
				Text:       text,
				Translated: trans,
			}
		default:
			detail := sanitizeUntrustedText(ev.RawText, 300)
			if detail == "" {
				detail = sanitizeUntrustedText(ev.RewardTitle, 300)
			}
			if detail == "" {
				detail = sanitizeUntrustedText(ev.ItemName, 300)
			}
			line = TranscriptEvent{
				Time:    ts,
				Source:  "platform_alert",
				Speaker: speaker,
				Kind:    kind,
				Text:    detail,
			}
		}

		encoded, err := json.Marshal(line)
		if err != nil {
			continue
		}
		b.Write(encoded)
		b.WriteByte('\n')
	}
	return strings.TrimRight(b.String(), "\n")
}
