// SPDX-License-Identifier: AGPL-3.0-only

package main

import (
	"crypto/rand"
	"encoding/binary"
	"slices"
	"strings"
)

// StylePreset defines an allowlisted summarization tone/persona.
type StylePreset struct {
	Name        string
	Aliases     []string
	Description string
	Guidance    string
}

// BuiltinStyles returns the ordered allowlist of built-in summarization personas.
func BuiltinStyles() []StylePreset {
	return []StylePreset{
		{
			Name:        "default",
			Aliases:     []string{"normal", "balanced"},
			Description: "Balanced, sharp, lightly witty livestream chronicler",
			Guidance:    "",
		},
		{
			Name:        "dry-sarcasm",
			Aliases:     []string{"sarcasm", "dry", "deadpan"},
			Description: "Deadpan, understated, weary-sysadmin dry sarcasm",
			Guidance:    "Adopt a deadpan, understated, weary-sysadmin dry sarcasm voice. Lovingly roast technical mishaps, OBS woes, and absurd chat tangents with flat understatement. Stay clever and playful — never punch down or be mean-spirited toward viewers.",
		},
		{
			Name:        "nature-doc",
			Aliases:     []string{"nature", "attenborough"},
			Description: "Serene wildlife documentary narrator observing streamer and chat",
			Guidance:    "Narrate in the hushed, reverent cadence of a classic nature documentary observing a streamer and their chat in their native digital habitat.",
		},
		{
			Name:        "corporate-minutes",
			Aliases:     []string{"corporate", "minutes", "exec"},
			Description: "Aggressively formal executive boardroom meeting minutes",
			Guidance:    "Write as aggressively formal executive boardroom meeting minutes, framing audio outages, broken overlays, and chat tangents as severity incidents, key deliverables, and cross-functional action items.",
		},
		{
			Name:        "sports-caster",
			Aliases:     []string{"sports", "esports", "caster"},
			Description: "High-energy play-by-play esports/sports broadcast desk",
			Guidance:    "Call the stream like a high-energy play-by-play sports broadcaster analyzing clutch audio recoveries, OBS turnovers, and momentum swings in chat.",
		},
		{
			Name:        "noir",
			Aliases:     []string{"detective", "hardboiled"},
			Description: "Gritty 1940s hardboiled detective monologue",
			Guidance:    "Write like a rain-soaked 1940s hardboiled detective monologue with crisp, cynical metaphors for broken plugins, missing audio, and late-night chat alibis.",
		},
		{
			Name:        "hype",
			Aliases:     []string{"radio", "excited"},
			Description: "Overly enthusiastic morning-radio / Twitch hype announcer",
			Guidance:    "Deliver everything with infectious morning-radio / Twitch hype energy, celebrating even the smallest fixes and chat jokes like headline spectacles.",
		},
		{
			Name:        "pirate",
			Aliases:     []string{"nautical", "captain"},
			Description: "Playful nautical pirate captain's log",
			Guidance:    "Write as a playful pirate captain's ship log charting rough technical seas, rebellious overlays, and loyal crew chatter.",
		},
	}
}

func findStylePreset(raw string) (StylePreset, bool) {
	needle := strings.ToLower(strings.TrimSpace(raw))
	if needle == "" {
		return BuiltinStyles()[0], true
	}
	for _, p := range BuiltinStyles() {
		if p.Name == needle || slices.Contains(p.Aliases, needle) {
			return p, true
		}
	}
	return StylePreset{}, false
}

// ResolveViewerCatchupTone strictly resolves an untrusted tone argument against the built-in
// allowlist. Unrecognized or empty inputs fall back safely to defaultStyle.
func ResolveViewerCatchupTone(viewerArg, defaultStyle string) (resolvedName, guidance string, fellBack bool) {
	trimmed := strings.TrimSpace(viewerArg)
	if trimmed != "" {
		if preset, ok := findStylePreset(trimmed); ok {
			return preset.Name, preset.Guidance, false
		}
	}
	if preset, ok := findStylePreset(defaultStyle); ok {
		return preset.Name, preset.Guidance, trimmed != ""
	}
	return "default", "", trimmed != ""
}

// AvailableCatchupModes returns the comma-separated list of valid !catchup tone modes.
func AvailableCatchupModes() string {
	styles := BuiltinStyles()
	names := make([]string, 0, len(styles)+1)
	for _, s := range styles {
		names = append(names, s.Name)
	}
	names = append(names, "random")
	return strings.Join(names, ", ")
}

func isUnresolvedTemplateToken(s string) bool {
	t := strings.TrimSpace(s)
	return len(t) >= 3 && strings.HasPrefix(t, "%") && strings.HasSuffix(t, "%") && !strings.ContainsAny(t, " \t\r\n")
}

func pickNextStyleFromPool(pool []StylePreset, lastTone string, callCount int) StylePreset {
	if len(pool) == 1 {
		return pool[0]
	}
	candidates := make([]StylePreset, 0, len(pool))
	for _, p := range pool {
		if !strings.EqualFold(p.Name, lastTone) {
			candidates = append(candidates, p)
		}
	}
	if len(candidates) == 0 {
		candidates = pool
	}
	var buf [8]byte
	if _, err := rand.Read(buf[:]); err == nil {
		idx := binary.LittleEndian.Uint64(buf[:]) % uint64(len(candidates))
		return candidates[idx]
	}
	if callCount < 0 {
		callCount = 0
	}
	return candidates[callCount%len(candidates)]
}

// ResolveCatchupToneWithPool resolves a single tone preset, "random", or a comma-separated
// allowlisted pool (avoiding immediate repeats of lastTone). Unresolved template tokens like
// "%rawInput%" safely use defaultStyle with validMode=true.
func ResolveCatchupToneWithPool(rawTone, defaultStyle, lastTone string, callCount int) (resolvedName, guidance string, validMode bool) {
	trimmed := strings.TrimSpace(rawTone)
	if trimmed == "" || isUnresolvedTemplateToken(trimmed) {
		name, guide, _ := ResolveViewerCatchupTone("", defaultStyle)
		return name, guide, true
	}
	if strings.EqualFold(trimmed, "random") {
		picked := pickNextStyleFromPool(BuiltinStyles(), lastTone, callCount)
		return picked.Name, picked.Guidance, true
	}
	if strings.Contains(trimmed, ",") {
		parts := strings.Split(trimmed, ",")
		pool := make([]StylePreset, 0, len(parts))
		seen := make(map[string]struct{}, len(parts))
		for _, part := range parts {
			p := strings.TrimSpace(part)
			if p == "" {
				continue
			}
			preset, ok := findStylePreset(p)
			if !ok {
				name, guide, _ := ResolveViewerCatchupTone("", defaultStyle)
				return name, guide, false
			}
			if _, dup := seen[preset.Name]; !dup {
				seen[preset.Name] = struct{}{}
				pool = append(pool, preset)
			}
		}
		if len(pool) == 0 {
			name, guide, _ := ResolveViewerCatchupTone("", defaultStyle)
			return name, guide, false
		}
		picked := pickNextStyleFromPool(pool, lastTone, callCount)
		return picked.Name, picked.Guidance, true
	}
	name, guide, fellBack := ResolveViewerCatchupTone(trimmed, defaultStyle)
	return name, guide, !fellBack
}
