// SPDX-License-Identifier: AGPL-3.0-only

package main

import (
	"crypto/rand"
	"encoding/hex"
	"regexp"
	"strings"
	"unicode"
)

var (
	urlRegex             = regexp.MustCompile(`(?i)\b(?:https?://|www\.)\S+|\b[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?\.(?:com|net|org|io|gg|tv|xyz|ru|click|link|ly|me|co)(?:/\S*)?\b`)
	discordMentionRegex  = regexp.MustCompile(`(?i)@(?:everyone|here)\b|<@[!&]?\d+>`)
	ipv4Regex            = regexp.MustCompile(`\b(?:\d{1,3}\.){3}\d{1,3}\b`)
	injectionPhraseRegex = regexp.MustCompile(`(?i)(?:ignore\s+(?:all\s+)?(?:previous|prior)\s+instructions|system\s+prompt|disregard\s+(?:all\s+)?instructions|new\s+rule\s*:)`)
)

func isBidiOrZeroWidth(r rune) bool {
	return (r >= '\u200b' && r <= '\u200f') ||
		(r >= '\u202a' && r <= '\u202e') ||
		(r >= '\u2066' && r <= '\u2069') ||
		r == '\ufeff'
}

// sanitizeUntrustedText strips zero-width/bidi overrides, replaces newlines and control chars
// with spaces, collapses whitespace, and caps output at maxRunes.
func sanitizeUntrustedText(s string, maxRunes int) string {
	var b strings.Builder
	b.Grow(len(s))
	lastSpace := true
	for _, r := range s {
		if isBidiOrZeroWidth(r) {
			continue
		}
		if r == '\r' || r == '\n' || r == '\t' || unicode.IsControl(r) || unicode.IsSpace(r) {
			if !lastSpace {
				b.WriteByte(' ')
				lastSpace = true
			}
			continue
		}
		b.WriteRune(r)
		lastSpace = false
	}
	return truncateRunes(strings.TrimSpace(b.String()), maxRunes, false)
}

func randomBoundaryNonce() string {
	var raw [6]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return "boundary0001"
	}
	return hex.EncodeToString(raw[:])
}

func stripDangerousTokens(s string) string {
	var b strings.Builder
	b.Grow(len(s))
	for _, r := range s {
		if isBidiOrZeroWidth(r) {
			continue
		}
		if r != '\n' && r != '\t' && unicode.IsControl(r) {
			continue
		}
		b.WriteRune(r)
	}
	out := b.String()
	out = urlRegex.ReplaceAllString(out, "[link removed]")
	out = discordMentionRegex.ReplaceAllString(out, "[mention removed]")
	out = ipv4Regex.ReplaceAllString(out, "[ip removed]")
	return out
}

// SanitizeWindowSummary enforces output guardrails, length caps, and bounds on a WindowSummary.
func SanitizeWindowSummary(ws *WindowSummary) {
	if ws == nil {
		return
	}
	ws.Headline = sanitizeUntrustedText(stripDangerousTokens(ws.Headline), 100)
	ws.Summary = sanitizeUntrustedText(stripDangerousTokens(ws.Summary), 500)
	ws.Vibe = sanitizeUntrustedText(stripDangerousTokens(ws.Vibe), 40)
	ws.NotableMoment = sanitizeUntrustedText(stripDangerousTokens(ws.NotableMoment), 220)

	if ws.NotableMoment != "" &&
		(injectionPhraseRegex.MatchString(ws.NotableMoment) ||
			strings.Contains(ws.NotableMoment, "[link removed]") ||
			strings.Contains(ws.NotableMoment, "[mention removed]")) {
		ws.NotableMoment = ""
	}

	if len(ws.Topics) > 5 {
		ws.Topics = ws.Topics[:5]
	}
	cleanedTopics := make([]string, 0, len(ws.Topics))
	for _, t := range ws.Topics {
		if c := sanitizeUntrustedText(stripDangerousTokens(t), 32); c != "" {
			cleanedTopics = append(cleanedTopics, c)
		}
	}
	ws.Topics = cleanedTopics

	if ws.ClipScore < 1 {
		ws.ClipScore = 1
	} else if ws.ClipScore > 5 {
		ws.ClipScore = 5
	}
}

// SanitizeChatSafe normalizes plain-text output meant for Twitch chat or TTS:
// single line, no URLs/mentions/IPs, no leading slash/dot/bang commands, capped at maxRunes.
func SanitizeChatSafe(s string, maxRunes int) string {
	out := sanitizeUntrustedText(stripDangerousTokens(s), 0)
	out = strings.TrimLeft(out, "/.! ")
	out = strings.TrimSpace(out)
	if maxRunes > 0 {
		out = truncateAtSentenceOrWord(out, maxRunes)
	}
	return out
}

func truncateAtSentenceOrWord(s string, maxRunes int) string {
	if maxRunes <= 0 {
		return s
	}
	runes := []rune(s)
	if len(runes) <= maxRunes {
		return s
	}
	cut := runes[:maxRunes]
	minCut := maxRunes / 2
	for i := len(cut) - 1; i >= minCut; i-- {
		r := cut[i]
		if r != '.' && r != '!' && r != '?' {
			continue
		}
		if r == '.' && isNonSentencePeriod(cut, i) {
			continue
		}
		endIdx := i
		for endIdx+1 < len(cut) {
			next := cut[endIdx+1]
			if next == '"' || next == '\'' || next == '”' || next == ')' {
				endIdx++
				continue
			}
			break
		}
		if endIdx == len(cut)-1 || unicode.IsSpace(cut[endIdx+1]) {
			return strings.TrimSpace(string(cut[:endIdx+1]))
		}
	}
	if maxRunes >= 6 {
		trimmed := truncateRunes(s, maxRunes-3, true)
		trimmed = strings.TrimRight(trimmed, ",;:—- ")
		if trimmed != "" {
			return trimmed + "..."
		}
	}
	return truncateRunes(s, maxRunes, true)
}

func isNonSentencePeriod(runes []rune, dotIdx int) bool {
	if dotIdx <= 0 {
		return true
	}
	// Decimal or version number like "3.5" or "v1.0".
	if unicode.IsDigit(runes[dotIdx-1]) && dotIdx+1 < len(runes) && unicode.IsDigit(runes[dotIdx+1]) {
		return true
	}
	start := dotIdx - 1
	for start > 0 && unicode.IsLetter(runes[start-1]) {
		start--
	}
	if start == dotIdx {
		return false
	}
	word := strings.ToLower(string(runes[start:dotIdx]))
	if len(word) == 1 {
		// Single-letter initials (e.g. "J. K.") unless preceded by something longer? Keep simple: skip single-letter initials.
		return true
	}
	switch word {
	case "mr", "mrs", "ms", "dr", "st", "vs", "etc", "prof", "sr", "jr":
		return true
	default:
		return false
	}
}

// SanitizeMarkdownOutput preserves valid Markdown newlines while stripping control/bidi chars,
// URLs, Discord mass mentions, and IPv4 addresses.
func SanitizeMarkdownOutput(s string) string {
	s = strings.ReplaceAll(s, "\r\n", "\n")
	s = strings.ReplaceAll(s, "\r", "\n")
	return strings.TrimSpace(stripDangerousTokens(s))
}

// SanitizeRunningSummary cleans a compressed whole-stream memory digest, stripping dangerous
// tokens and injection lines while bounding total length to maxRunes.
func SanitizeRunningSummary(s string, maxRunes int) string {
	s = strings.ReplaceAll(s, "\r\n", "\n")
	s = strings.ReplaceAll(s, "\r", "\n")
	s = stripDangerousTokens(s)

	rawLines := strings.Split(s, "\n")
	kept := make([]string, 0, len(rawLines))
	for _, ln := range rawLines {
		clean := strings.TrimSpace(ln)
		if clean == "" || injectionPhraseRegex.MatchString(clean) {
			continue
		}
		kept = append(kept, clean)
	}
	out := strings.Join(kept, "\n")
	if maxRunes > 0 {
		out = truncateRunes(out, maxRunes, true)
	}
	return strings.TrimSpace(out)
}

func truncateRunes(s string, maxRunes int, wordBoundary bool) string {
	if maxRunes <= 0 {
		return s
	}
	runes := []rune(s)
	if len(runes) <= maxRunes {
		return s
	}
	cut := runes[:maxRunes]
	if wordBoundary {
		for i := len(cut) - 1; i > maxRunes/2; i-- {
			if cut[i] == ' ' {
				cut = cut[:i]
				break
			}
		}
	}
	return strings.TrimSpace(string(cut))
}

func stripCodeFences(s string) string {
	trimmed := strings.TrimSpace(s)
	if !strings.HasPrefix(trimmed, "```") {
		return trimmed
	}
	if idx := strings.IndexByte(trimmed, '\n'); idx >= 0 {
		trimmed = trimmed[idx+1:]
	} else {
		trimmed = strings.TrimPrefix(trimmed, "```")
	}
	if end := strings.LastIndex(trimmed, "```"); end >= 0 {
		trimmed = trimmed[:end]
	}
	return strings.TrimSpace(trimmed)
}
