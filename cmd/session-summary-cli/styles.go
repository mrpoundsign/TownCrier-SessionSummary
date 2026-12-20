// SPDX-License-Identifier: AGPL-3.0-only

package main

import (
	"fmt"
	"slices"
	"strings"
)

// StylePreset defines a built-in summarization tone/persona.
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

// ResolveStyle resolves a streamer-supplied -style preset or -style-prompt custom instruction.
func ResolveStyle(name, customPrompt string) (resolvedName, guidance string, err error) {
	if trimmed := strings.TrimSpace(customPrompt); trimmed != "" {
		return "custom", sanitizeUntrustedText(trimmed, 400), nil
	}
	if strings.TrimSpace(name) == "" {
		return "default", "", nil
	}
	preset, ok := findStylePreset(name)
	if !ok {
		names := make([]string, 0, len(BuiltinStyles()))
		for _, p := range BuiltinStyles() {
			names = append(names, p.Name)
		}
		return "", "", fmt.Errorf("unknown style %q (available: %s)", name, strings.Join(names, ", "))
	}
	return preset.Name, preset.Guidance, nil
}

// ResolveViewerCatchupTone strictly resolves an untrusted viewer "!catchup <tone>" argument
// against the built-in allowlist. Unrecognized or empty inputs fall back safely to defaultStyle.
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
