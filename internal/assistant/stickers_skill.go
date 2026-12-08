package assistant

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
)

const (
	StickerSearchSkillName = "sticker_search"
	StickerGenConsumerName = "consumer.sticker_gen"
	maxStickerSkillBytes   = 3200
)

// StickerGenSpec is the optional Lane 1 request to asynchronously generate and store a new sticker
// alongside an immediate fast_reply.
type StickerGenSpec struct {
	Prompt    string   `json:"prompt"`
	Tags      []string `json:"tags,omitempty"`
	ShortDesc string   `json:"short_desc,omitempty"`
	Pack      string   `json:"pack,omitempty"`
}

// StickerSearchSkill exposes read-only search over the owner's enabled sticker library to Lane 1.
type StickerSearchSkill struct {
	store   *StickerStore
	ownerID string
}

// NewStickerSearchSkill constructs a bounded Lane 1 ReadOnlySkill for searching stickers.
func NewStickerSearchSkill(store *StickerStore, ownerID string) *StickerSearchSkill {
	return &StickerSearchSkill{
		store:   store,
		ownerID: strings.TrimSpace(ownerID),
	}
}

func (s *StickerSearchSkill) Spec() CapabilitySpec {
	return CapabilitySpec{
		Name:        StickerSearchSkillName,
		Kind:        "skill",
		Description: `Search or browse the owner's personal sticker library by mood/keywords/tags/pack. Pass {} to browse available packs and stickers, or {"query":"无语","tags":["speechless"],"pack":"","limit":8}.`,
	}
}

func (s *StickerSearchSkill) Execute(ctx context.Context, input json.RawMessage) (string, error) {
	if s == nil || s.store == nil || s.ownerID == "" {
		return "", errors.New("sticker library is not configured")
	}
	cfg, err := s.store.GetSettings(ctx, s.ownerID)
	if err != nil {
		return "", err
	}
	if !cfg.Enabled {
		return "", errors.New("sticker library is disabled")
	}

	var q StickerSearchQuery
	if len(bytesTrimSpace(input)) > 0 {
		if err := json.Unmarshal(input, &q); err != nil {
			return "", errors.New("invalid sticker_search input JSON")
		}
	}
	res, err := s.store.SearchWithMeta(ctx, s.ownerID, q)
	if err != nil {
		return "", err
	}
	type item struct {
		ID        string   `json:"id"`
		Pack      string   `json:"pack"`
		Tags      []string `json:"tags"`
		ShortDesc string   `json:"short_desc"`
	}
	toItems := func(list []Sticker) []item {
		items := make([]item, 0, len(list))
		for _, st := range list {
			items = append(items, item{
				ID:        st.ID,
				Pack:      st.Pack,
				Tags:      nonNilStrings(st.Tags),
				ShortDesc: truncateRunes(st.ShortDesc, 90),
			})
		}
		return items
	}
	outItems := toItems(res.Matches)
	packCounts := res.PackCounts
	if packCounts == nil {
		packCounts = map[string]int{}
	}
	payload := map[string]any{
		"count":         len(outItems),
		"library_total": res.LibraryTotal,
		"packs":         packCounts,
		"matches":       outItems,
	}
	if len(res.Samples) > 0 {
		payload["samples"] = toItems(res.Samples)
	}
	switch {
	case res.LibraryTotal == 0:
		payload["note"] = "Sticker library is currently empty (0 enabled stickers)."
	case len(outItems) == 0:
		payload["note"] = fmt.Sprintf(
			"No exact match for query, but library has %d enabled stickers across %d pack(s). You may pick a suitable sticker_id from samples or tell the user the available packs.",
			res.LibraryTotal,
			len(res.Packs),
		)
	case res.BrowseMode:
		payload["note"] = fmt.Sprintf(
			"Showing %d sample stickers from %d enabled stickers across %d pack(s).",
			len(outItems),
			res.LibraryTotal,
			len(res.Packs),
		)
	}

	raw, err := json.Marshal(payload)
	if err != nil {
		return "", err
	}
	// If payload still exceeds maxStickerSkillBytes, shrink item slices cleanly rather than truncating mid-JSON.
	if len(raw) > maxStickerSkillBytes {
		for _, listName := range []string{"samples", "matches"} {
			list, ok := payload[listName].([]item)
			for ok && len(list) > 1 && len(raw) > maxStickerSkillBytes {
				list = list[:len(list)-1]
				payload[listName] = list
				if listName == "matches" {
					payload["count"] = len(list)
				}
				if trimmed, merr := json.Marshal(payload); merr == nil {
					raw = trimmed
				} else {
					break
				}
			}
		}
	}
	return truncateSkillUTF8(string(raw), maxStickerSkillBytes), nil
}

func bytesTrimSpace(b []byte) []byte {
	return []byte(strings.TrimSpace(string(b)))
}

// StickerProtocolPrompt returns the concise Lane 1 prompt addition enabled ONLY when stickers are on.
func StickerProtocolPrompt(selfGenEnabled bool) string {
	base := `
Sticker library (opt-in, zero idle bloat):
- When a casual reply, joke, or emotional reaction would genuinely feel better with a sticker — or when the user asks about your sticker library/packs — call tool_call {"name":"sticker_search","input":{"query":"...","tags":["..."],"limit":6}}, or pass {} to browse available packs and sample stickers (at most once per turn). Use stickers sparingly—skip them on dry operational, error, or code-heavy turns.
- NEVER tell the owner the sticker library is empty when sticker_search reports library_total > 0.
- After receiving sticker_search results, you may attach a suitable sticker by returning "sticker_id":"stk_..." from matches or samples on your fast_reply. NEVER invent a sticker_id that was not returned by sticker_search.`
	if selfGenEnabled {
		base += `
- Self-generation is enabled: if the user explicitly asks you to create/generate a sticker, delegate to consumer "consumer.sticker_gen" operation "generate_sticker" with {"prompt":"...","tags":["..."],"short_desc":"...","pack":"generated"}. If sticker_search returns no good match for a memorable moment, you may also include optional "sticker_gen":{"prompt":"...","tags":["..."],"short_desc":"..."} on your fast_reply to generate one asynchronously in the background.`
	}
	return base
}
