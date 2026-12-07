package assistant

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strconv"
	"strings"

	"github.com/phillui-37/personal-mesh/pkg/contracts"
)

// StickerGenRequest represents a manual or assistant-initiated sticker generation request.
type StickerGenRequest struct {
	OwnerID   string   `json:"owner_id,omitempty"`
	Prompt    string   `json:"prompt"`
	Pack      string   `json:"pack,omitempty"`
	Tags      []string `json:"tags,omitempty"`
	ShortDesc string   `json:"short_desc,omitempty"`
	Manual    bool     `json:"manual,omitempty"`
}

// StickerGenEnqueuer submits an async sticker generation job to Lane 2 and returns its task_id.
type StickerGenEnqueuer func(ctx context.Context, req StickerGenRequest) (taskID string, err error)

// SetStickerStore binds the owner's sticker store and optional Lane 2 generation enqueuer to Server.
func (s *Server) SetStickerStore(store *StickerStore, ownerID string, enqueuer StickerGenEnqueuer) {
	s.personaMu.Lock()
	s.stickerStore = store
	s.stickerOwnerID = strings.TrimSpace(ownerID)
	s.stickerGenEnq = enqueuer
	s.personaMu.Unlock()
}

func (s *Server) getStickerStore() (*StickerStore, string, StickerGenEnqueuer) {
	s.personaMu.Lock()
	defer s.personaMu.Unlock()
	return s.stickerStore, s.stickerOwnerID, s.stickerGenEnq
}

func (s *Server) handleListStickers(w http.ResponseWriter, r *http.Request) {
	st, owner, _ := s.getStickerStore()
	if !s.authorizePersonaOwner(w, r, owner) {
		return
	}
	if st == nil || owner == "" {
		writeJSON(w, http.StatusNotImplemented, map[string]string{"code": "stickers_disabled", "error": "sticker store is not configured"})
		return
	}
	q := r.URL.Query()
	filter := StickerListFilter{
		Query:  strings.TrimSpace(q.Get("q")),
		Pack:   strings.TrimSpace(q.Get("pack")),
		Tag:    strings.TrimSpace(q.Get("tag")),
		Source: strings.TrimSpace(q.Get("source")),
	}
	if rawEn := strings.TrimSpace(q.Get("enabled")); rawEn != "" {
		if parsed, err := strconv.ParseBool(rawEn); err == nil {
			filter.Enabled = &parsed
		}
	}
	if rawLimit := strings.TrimSpace(q.Get("limit")); rawLimit != "" {
		if n, err := strconv.Atoi(rawLimit); err == nil && n > 0 {
			filter.Limit = n
		}
	}
	if rawOff := strings.TrimSpace(q.Get("offset")); rawOff != "" {
		if n, err := strconv.Atoi(rawOff); err == nil && n >= 0 {
			filter.Offset = n
		}
	}

	settings, err := st.GetSettings(r.Context(), owner)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	items, packs, total, err := st.List(r.Context(), owner, filter)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	if items == nil {
		items = []Sticker{}
	}
	if packs == nil {
		packs = []string{}
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"settings": settings,
		"stickers": items,
		"packs":    packs,
		"total":    total,
	})
}

func (s *Server) handlePutStickerSettings(w http.ResponseWriter, r *http.Request) {
	st, owner, _ := s.getStickerStore()
	if !s.authorizePersonaOwner(w, r, owner) {
		return
	}
	if st == nil || owner == "" {
		writeJSON(w, http.StatusNotImplemented, map[string]string{"code": "stickers_disabled", "error": "sticker store is not configured"})
		return
	}
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 4096))
	if err != nil {
		var maxErr *http.MaxBytesError
		if errors.As(err, &maxErr) {
			writeJSON(w, http.StatusRequestEntityTooLarge, map[string]string{"error": "sticker settings payload exceeds size limit"})
			return
		}
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "failed to read sticker settings payload"})
		return
	}
	var req struct {
		Enabled                *bool `json:"enabled"`
		SelfGenEnabled         *bool `json:"self_gen_enabled"`
		AutoTagVision          *bool `json:"auto_tag_vision"`
		TargetSize             *int  `json:"target_size"`
		SelfGenDailyLimit      *int  `json:"self_gen_daily_limit"`
		SelfGenCooldownMinutes *int  `json:"self_gen_cooldown_minutes"`
	}
	dec := json.NewDecoder(strings.NewReader(string(body)))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid sticker settings payload"})
		return
	}
	cur, err := st.GetSettings(r.Context(), owner)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	if req.Enabled != nil {
		cur.Enabled = *req.Enabled
	}
	if req.SelfGenEnabled != nil {
		cur.SelfGenEnabled = *req.SelfGenEnabled
	}
	if req.AutoTagVision != nil {
		cur.AutoTagVision = *req.AutoTagVision
	}
	if req.TargetSize != nil {
		cur.TargetSize = *req.TargetSize
	}
	if req.SelfGenDailyLimit != nil {
		cur.SelfGenDailyLimit = *req.SelfGenDailyLimit
	}
	if req.SelfGenCooldownMinutes != nil {
		cur.SelfGenCooldownMinutes = *req.SelfGenCooldownMinutes
	}
	saved, err := st.SaveSettings(r.Context(), cur)
	if err != nil {
		status := http.StatusInternalServerError
		if errors.Is(err, ErrStickerInvalid) {
			status = http.StatusBadRequest
		}
		writeJSON(w, status, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, saved)
}

func (s *Server) handleImportSticker(w http.ResponseWriter, r *http.Request) {
	st, owner, _ := s.getStickerStore()
	if !s.authorizePersonaOwner(w, r, owner) {
		return
	}
	if st == nil || owner == "" {
		writeJSON(w, http.StatusNotImplemented, map[string]string{"code": "stickers_disabled", "error": "sticker store is not configured"})
		return
	}
	r.Body = http.MaxBytesReader(w, r.Body, MaxStickerUploadBytes+(1<<20))
	if err := r.ParseMultipartForm(MaxStickerUploadBytes); err != nil {
		var maxErr *http.MaxBytesError
		if errors.As(err, &maxErr) {
			writeJSON(w, http.StatusRequestEntityTooLarge, map[string]string{"error": "sticker upload exceeds 10 MiB limit"})
			return
		}
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid multipart form"})
		return
	}
	file, header, err := r.FormFile("file")
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "multipart field 'file' is required"})
		return
	}
	defer file.Close()
	raw, err := io.ReadAll(io.LimitReader(file, MaxStickerUploadBytes+1))
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "failed to read uploaded file"})
		return
	}
	if len(raw) > MaxStickerUploadBytes {
		writeJSON(w, http.StatusRequestEntityTooLarge, map[string]string{"error": "sticker file exceeds 10 MiB limit"})
		return
	}
	var autoTag *bool
	if rawAT := strings.TrimSpace(r.FormValue("auto_tag")); rawAT != "" {
		if parsed, perr := strconv.ParseBool(rawAT); perr == nil {
			autoTag = &parsed
		}
	}
	var tags []string
	if rawTags := strings.TrimSpace(r.FormValue("tags")); rawTags != "" {
		tags = []string{rawTags}
	}
	res, err := st.ImportImage(r.Context(), owner, StickerImportRequest{
		RawBytes:  raw,
		Filename:  header.Filename,
		Pack:      r.FormValue("pack"),
		Source:    StickerSourceImported,
		Tags:      tags,
		ShortDesc: r.FormValue("short_desc"),
		AutoTag:   autoTag,
	})
	if err != nil {
		status := http.StatusInternalServerError
		if errors.Is(err, ErrStickerImageTooLarge) {
			status = http.StatusRequestEntityTooLarge
		} else if errors.Is(err, ErrStickerImageInvalid) || errors.Is(err, ErrStickerInvalid) || errors.Is(err, ErrStickerOutputTooBig) {
			status = http.StatusBadRequest
		}
		writeJSON(w, status, map[string]string{"error": err.Error()})
		return
	}
	status := http.StatusCreated
	if res.Duplicate {
		status = http.StatusOK
	}
	writeJSON(w, status, res)
}

func (s *Server) handleImportStickerZIP(w http.ResponseWriter, r *http.Request) {
	st, owner, _ := s.getStickerStore()
	if !s.authorizePersonaOwner(w, r, owner) {
		return
	}
	if st == nil || owner == "" {
		writeJSON(w, http.StatusNotImplemented, map[string]string{"code": "stickers_disabled", "error": "sticker store is not configured"})
		return
	}
	r.Body = http.MaxBytesReader(w, r.Body, MaxStickerZIPBytes+(2<<20))
	if err := r.ParseMultipartForm(16 << 20); err != nil {
		var maxErr *http.MaxBytesError
		if errors.As(err, &maxErr) {
			writeJSON(w, http.StatusRequestEntityTooLarge, map[string]string{"error": "sticker ZIP upload exceeds 60 MiB limit"})
			return
		}
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid multipart form"})
		return
	}
	file, header, err := r.FormFile("file")
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "multipart field 'file' is required"})
		return
	}
	defer file.Close()
	raw, err := io.ReadAll(io.LimitReader(file, MaxStickerZIPBytes+1))
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "failed to read uploaded ZIP"})
		return
	}
	if len(raw) > MaxStickerZIPBytes {
		writeJSON(w, http.StatusRequestEntityTooLarge, map[string]string{"error": "sticker ZIP exceeds 60 MiB limit"})
		return
	}
	var autoTag *bool
	if rawAT := strings.TrimSpace(r.FormValue("auto_tag")); rawAT != "" {
		if parsed, perr := strconv.ParseBool(rawAT); perr == nil {
			autoTag = &parsed
		}
	}
	skipRef := true
	if rawSkip := strings.TrimSpace(r.FormValue("skip_reference")); rawSkip != "" {
		if parsed, perr := strconv.ParseBool(rawSkip); perr == nil {
			skipRef = parsed
		}
	}
	rep, err := st.ImportZIP(r.Context(), owner, raw, StickerZIPImportOptions{
		Pack:          r.FormValue("pack"),
		ZipFilename:   header.Filename,
		AutoTag:       autoTag,
		SkipReference: skipRef,
	})
	if err != nil {
		status := http.StatusInternalServerError
		if errors.Is(err, ErrStickerImageTooLarge) {
			status = http.StatusRequestEntityTooLarge
		} else if errors.Is(err, ErrStickerImageInvalid) || errors.Is(err, ErrStickerInvalid) {
			status = http.StatusBadRequest
		}
		writeJSON(w, status, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, rep)
}

func (s *Server) handlePatchSticker(w http.ResponseWriter, r *http.Request) {
	st, owner, _ := s.getStickerStore()
	if !s.authorizePersonaOwner(w, r, owner) {
		return
	}
	if st == nil || owner == "" {
		writeJSON(w, http.StatusNotImplemented, map[string]string{"code": "stickers_disabled", "error": "sticker store is not configured"})
		return
	}
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 8192))
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "failed to read sticker patch payload"})
		return
	}
	var req StickerUpdateRequest
	dec := json.NewDecoder(strings.NewReader(string(body)))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid sticker patch payload"})
		return
	}
	updated, err := st.Update(r.Context(), owner, r.PathValue("id"), req)
	if err != nil {
		status := http.StatusInternalServerError
		if errors.Is(err, ErrStickerNotFound) {
			status = http.StatusNotFound
		} else if errors.Is(err, ErrStickerInvalid) {
			status = http.StatusBadRequest
		}
		writeJSON(w, status, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, updated)
}

func (s *Server) handleDeleteSticker(w http.ResponseWriter, r *http.Request) {
	st, owner, _ := s.getStickerStore()
	if !s.authorizePersonaOwner(w, r, owner) {
		return
	}
	if st == nil || owner == "" {
		writeJSON(w, http.StatusNotImplemented, map[string]string{"code": "stickers_disabled", "error": "sticker store is not configured"})
		return
	}
	if err := st.Delete(r.Context(), owner, r.PathValue("id")); err != nil {
		status := http.StatusInternalServerError
		if errors.Is(err, ErrStickerNotFound) {
			status = http.StatusNotFound
		}
		writeJSON(w, status, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"deleted": true, "id": r.PathValue("id")})
}

func (s *Server) handleDeleteStickerPack(w http.ResponseWriter, r *http.Request) {
	st, owner, _ := s.getStickerStore()
	if !s.authorizePersonaOwner(w, r, owner) {
		return
	}
	if st == nil || owner == "" {
		writeJSON(w, http.StatusNotImplemented, map[string]string{"code": "stickers_disabled", "error": "sticker store is not configured"})
		return
	}
	pack := r.PathValue("pack")
	n, err := st.DeletePack(r.Context(), owner, pack)
	if err != nil {
		status := http.StatusInternalServerError
		if errors.Is(err, ErrStickerNotFound) {
			status = http.StatusNotFound
		} else if errors.Is(err, ErrStickerInvalid) {
			status = http.StatusBadRequest
		}
		writeJSON(w, status, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"deleted": n, "pack": SanitizeStickerPack(pack)})
}

func (s *Server) handleGetStickerImage(w http.ResponseWriter, r *http.Request) {
	st, owner, _ := s.getStickerStore()
	if !s.authorizePersonaOwner(w, r, owner) {
		return
	}
	if st == nil || owner == "" {
		writeJSON(w, http.StatusNotImplemented, map[string]string{"code": "stickers_disabled", "error": "sticker store is not configured"})
		return
	}
	data, _, err := st.ReadImage(r.Context(), owner, r.PathValue("id"))
	if err != nil {
		status := http.StatusInternalServerError
		if errors.Is(err, ErrStickerNotFound) {
			status = http.StatusNotFound
		}
		writeJSON(w, status, map[string]string{"error": err.Error()})
		return
	}
	w.Header().Set("Content-Type", "image/png")
	w.Header().Set("Cache-Control", "private, max-age=86400")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(data)
}

func (s *Server) handleGenerateSticker(w http.ResponseWriter, r *http.Request) {
	st, owner, enq := s.getStickerStore()
	if !s.authorizePersonaOwner(w, r, owner) {
		return
	}
	if st == nil || owner == "" {
		writeJSON(w, http.StatusNotImplemented, map[string]string{"code": "stickers_disabled", "error": "sticker store is not configured"})
		return
	}
	if enq == nil {
		writeJSON(w, http.StatusNotImplemented, map[string]string{"code": "sticker_gen_unavailable", "error": "sticker generation pipeline is not configured"})
		return
	}
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 8192))
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "failed to read sticker generate payload"})
		return
	}
	var req StickerGenRequest
	dec := json.NewDecoder(strings.NewReader(string(body)))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid sticker generate payload"})
		return
	}
	req.Prompt = strings.TrimSpace(req.Prompt)
	if req.Prompt == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "prompt is required"})
		return
	}
	ok, reason, err := st.CheckGenQuota(r.Context(), owner, false)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	if !ok {
		writeJSON(w, http.StatusTooManyRequests, map[string]string{"code": "sticker_gen_blocked", "error": reason})
		return
	}
	req.OwnerID = owner
	req.Manual = true
	req.Pack = SanitizeStickerPack(nonEmptyOr(req.Pack, "generated"))
	req.Tags = NormalizeStickerTags(req.Tags)
	req.ShortDesc = sanitizeStickerDesc(req.ShortDesc)

	taskID, err := enq(r.Context(), req)
	if err != nil {
		writeJSON(w, http.StatusBadGateway, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusAccepted, map[string]any{
		"queued":  true,
		"task_id": taskID,
		"pack":    req.Pack,
	})
}

func handleStickerOwnerCommand(ctx context.Context, sig contracts.Signal, note string, opts ReceptionistOptions) TriageOutcome {
	if !canReadOwnerMemory(sig, opts) {
		return TriageOutcome{
			Reply: &ReplyPayload{Text: "Unauthorized: /sticker is restricted to the owning principal."},
		}
	}
	owner := strings.TrimSpace(opts.StickerOwnerID)
	if owner == "" {
		owner = strings.TrimSpace(opts.AuthorizedOwnerID)
	}
	if opts.StickerStore == nil || owner == "" {
		return TriageOutcome{
			Reply: &ReplyPayload{Text: "Sticker library is not configured on this assistant instance."},
		}
	}
	fields := strings.Fields(strings.TrimSpace(note))
	if len(fields) == 0 || !strings.EqualFold(fields[0], "save") {
		items, packs, total, err := opts.StickerStore.List(ctx, owner, StickerListFilter{Limit: 1})
		_ = items
		if err != nil {
			return TriageOutcome{Reply: &ReplyPayload{Text: "讀取表情包庫失敗：" + err.Error()}}
		}
		return TriageOutcome{
			Reply: &ReplyPayload{Text: "表情包庫現有 " + strconv.Itoa(total) + " 張（packs: " + nonEmptyOr(strings.Join(packs, ", "), "none") + "）。回覆一張 Telegram 貼圖或圖片並輸入 `/sticker save [pack] [tags...]` 即可收藏。"},
		}
	}
	media := ExtractInboundMedia(sig)
	if media == nil {
		media = ExtractQuotedInboundMedia(sig)
	}
	if media == nil {
		return TriageOutcome{
			Reply: &ReplyPayload{Text: "請直接附圖或回覆一張貼圖／圖片再輸入 `/sticker save [pack] [tags...]`。"},
		}
	}
	if media.IsAnimated || media.IsVideo || media.Kind == "animation" {
		return TriageOutcome{
			Reply: &ReplyPayload{Text: "目前只支援靜態貼圖／圖片（動態貼圖及 GIF 暫不支援）。"},
		}
	}
	fileID := media.DownloadFileID()
	if fileID == "" {
		return TriageOutcome{Reply: &ReplyPayload{Text: "找不到可下載嘅貼圖檔案 ID。"}}
	}
	if opts.StickerMediaFetcher == nil {
		return TriageOutcome{Reply: &ReplyPayload{Text: "Telegram 媒體下載器未設定，無法匯入貼圖。"}}
	}
	raw, _, err := opts.StickerMediaFetcher(ctx, fileID, MaxStickerUploadBytes)
	if err != nil {
		return TriageOutcome{Reply: &ReplyPayload{Text: "下載貼圖失敗：" + err.Error()}}
	}
	pack := strings.TrimSpace(media.SetName)
	var tags []string
	if len(fields) >= 2 {
		pack = fields[1]
	}
	if len(fields) >= 3 {
		tags = fields[2:]
	}
	if pack == "" {
		pack = "telegram"
	}
	hint := strings.TrimSpace(media.Emoji)
	if hint != "" && len(tags) == 0 {
		tags = []string{hint}
	}
	res, err := opts.StickerStore.ImportImage(ctx, owner, StickerImportRequest{
		RawBytes:  raw,
		Filename:  "telegram_sticker.png",
		Pack:      pack,
		Source:    StickerSourceTelegram,
		Tags:      tags,
		ShortDesc: "",
	})
	if err != nil {
		return TriageOutcome{Reply: &ReplyPayload{Text: "匯入表情包失敗：" + err.Error()}}
	}
	if res.Duplicate {
		return TriageOutcome{Reply: &ReplyPayload{Text: "呢張表情包已經喺庫入面（id: `" + res.Sticker.ID + "`, pack: `" + res.Sticker.Pack + "`）。"}}
	}
	return TriageOutcome{
		Reply: &ReplyPayload{
			Text: "已收藏表情包 `" + res.Sticker.ID + "`（pack: `" + res.Sticker.Pack + "`，" + strconv.Itoa(res.Sticker.Width) + "x" + strconv.Itoa(res.Sticker.Height) + "，tags: " + nonEmptyOr(strings.Join(res.Sticker.Tags, ", "), "無") + "）。",
		},
	}
}
