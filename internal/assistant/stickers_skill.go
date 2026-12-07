package assistant

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
)

const (
	StickerSearchSkillName = "sticker_search"
	StickerGenConsumerName = "consumer.sticker_gen"
	maxStickerSkillBytes   = 2000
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
		Description: `Search the owner's personal sticker library by mood/keywords/tags/pack. Input JSON: {"query":"无语","tags":["speechless"],"pack":"","limit":8}`,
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
	matches, err := s.store.Search(ctx, s.ownerID, q)
	if err != nil {
		return "", err
	}
	type item struct {
		ID        string   `json:"id"`
		Pack      string   `json:"pack"`
		Tags      []string `json:"tags"`
		ShortDesc string   `json:"short_desc"`
	}
	outItems := make([]item, 0, len(matches))
	for _, st := range matches {
		outItems = append(outItems, item{
			ID:        st.ID,
			Pack:      st.Pack,
			Tags:      nonNilStrings(st.Tags),
			ShortDesc: st.ShortDesc,
		})
	}
	payload := map[string]any{
		"count":   len(outItems),
		"matches": outItems,
	}
	if len(outItems) == 0 {
		payload["note"] = "No matching stickers found in library."
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		return "", err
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
- When a casual reply, joke, or emotional reaction would genuinely feel better with a sticker, call tool_call {"name":"sticker_search","input":{"query":"...","tags":["..."],"limit":6}} to search the owner's library (at most once per turn). Use stickers sparingly—skip them on dry operational, error, or code-heavy turns.
- After receiving sticker_search results, attach a chosen sticker by returning "sticker_id":"stk_..." on your fast_reply. NEVER invent a sticker_id that was not returned by sticker_search.`
	if selfGenEnabled {
		base += `
- Self-generation is enabled: if the user explicitly asks you to create/generate a sticker, delegate to consumer "consumer.sticker_gen" operation "generate_sticker" with {"prompt":"...","tags":["..."],"short_desc":"...","pack":"generated"}. If sticker_search returns no good match for a memorable moment, you may also include optional "sticker_gen":{"prompt":"...","tags":["..."],"short_desc":"..."} on your fast_reply to generate one asynchronously in the background.`
	}
	return base
}
