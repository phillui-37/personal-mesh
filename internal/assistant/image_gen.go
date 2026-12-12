package assistant

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"
	"unicode"
	"unicode/utf8"
)

const (
	ImageGenConsumerName   = "consumer.image_gen"
	defaultImageGenTimeout = 120
	maxImageGenTimeout     = 360
	maxImageGenPromptBytes = 2000
	maxGeneratedImageBytes = 15 << 20
	comfyPollInterval      = 500 * time.Millisecond
)

// ImageGenRequest describes one image generation job routed through Lane 2.
type ImageGenRequest struct {
	TaskID string `json:"task_id"`
	Prompt string `json:"prompt"`
	Size   string `json:"size,omitempty"`
}

// ImageGenResult reports the saved generated image path and which backend succeeded.
type ImageGenResult struct {
	PhotoPath      string `json:"photo_path"`
	PhotoFilename  string `json:"photo_filename"`
	Backend        string `json:"backend"` // "comfyui" | "magpie"
	FallbackReason string `json:"fallback_reason,omitempty"`
}

// ImageGenerator generates an image using primary B (Windows ComfyUI + guard) with fallback A (Magpie).
type ImageGenerator interface {
	Generate(ctx context.Context, req ImageGenRequest) (ImageGenResult, error)
}

// ChainedImageGenerator tries local/remote ComfyUI (guarded) first and falls back to Magpie CLI.
type ChainedImageGenerator struct {
	modelsMu     sync.RWMutex
	cfg          ImageGenConfig
	comfyToken   string
	mediaDir     string
	gatewayURL   string
	httpClient   *http.Client
	pollInterval time.Duration
	runCmd       func(ctx context.Context, bin string, args, env []string) (stdout, stderr []byte, err error)
}

// NewChainedImageGenerator constructs a B-then-A image generator writing artifacts under mediaDir.
func NewChainedImageGenerator(cfg ImageGenConfig, comfyToken, mediaDir, defaultGatewayURL string) *ChainedImageGenerator {
	gw := strings.TrimRight(strings.TrimSpace(cfg.MagpieGatewayURL), "/")
	if gw == "" {
		gw = strings.TrimRight(strings.TrimSpace(defaultGatewayURL), "/")
	}
	gw = strings.TrimSuffix(gw, "/v1")
	timeoutSec := cfg.TimeoutSeconds
	if timeoutSec <= 0 {
		timeoutSec = defaultImageGenTimeout
	}
	if timeoutSec > maxImageGenTimeout {
		timeoutSec = maxImageGenTimeout
	}
	cfg.TimeoutSeconds = timeoutSec
	if strings.TrimSpace(cfg.MagpieBin) == "" {
		cfg.MagpieBin = "magpie"
	}
	return &ChainedImageGenerator{
		cfg:          cfg,
		comfyToken:   strings.TrimSpace(comfyToken),
		mediaDir:     strings.TrimSpace(mediaDir),
		gatewayURL:   gw,
		httpClient:   &http.Client{Timeout: time.Duration(timeoutSec) * time.Second},
		pollInterval: comfyPollInterval,
		runCmd:       runBoundedCommand,
	}
}

// SetModels updates the pair used by subsequent Magpie attempts.
func (g *ChainedImageGenerator) SetModels(primary, fallback string) {
	g.modelsMu.Lock()
	defer g.modelsMu.Unlock()
	g.cfg.MagpieModel, g.cfg.MagpieFallbackModel = primary, fallback
}

// Generate attempts ComfyUI (primary B) if configured, falling back to Magpie (fallback A) on guard-block or error.
func (g *ChainedImageGenerator) Generate(ctx context.Context, req ImageGenRequest) (ImageGenResult, error) {
	prompt := strings.TrimSpace(req.Prompt)
	if prompt == "" {
		return ImageGenResult{}, errors.New("image prompt is required")
	}
	if len(prompt) > maxImageGenPromptBytes {
		return ImageGenResult{}, fmt.Errorf("image prompt exceeds %d byte limit", maxImageGenPromptBytes)
	}
	if !utf8.ValidString(prompt) || strings.ContainsFunc(prompt, func(r rune) bool {
		return unicode.IsControl(r) && r != ' ' && r != '\n' && r != '\t'
	}) {
		return ImageGenResult{}, errors.New("image prompt contains unsupported control characters")
	}
	if g.mediaDir == "" {
		return ImageGenResult{}, errors.New("media directory is required for image generation")
	}
	if err := os.MkdirAll(g.mediaDir, 0o700); err != nil {
		return ImageGenResult{}, fmt.Errorf("create media dir: %w", err)
	}

	safeName := sanitizeArtifactID(req.TaskID)
	if safeName == "" {
		safeName = fmt.Sprintf("img-%d", time.Now().UTC().UnixNano())
	}
	filename := safeName + ".png"
	outPath := filepath.Join(g.mediaDir, filename)

	runCtx, cancel := context.WithTimeout(ctx, time.Duration(g.cfg.TimeoutSeconds)*time.Second)
	defer cancel()

	var primaryReason string
	if strings.TrimSpace(g.cfg.ComfyUIGatewayURL) != "" {
		res, err := g.generateViaComfyGateway(runCtx, prompt, outPath, filename)
		if err == nil {
			return res, nil
		}
		primaryReason = err.Error()
		if !g.cfg.MagpieFallback {
			return ImageGenResult{}, fmt.Errorf("comfyui failed (fallback disabled): %s", primaryReason)
		}
	} else if strings.TrimSpace(g.cfg.ComfyUIURL) != "" {
		res, err := g.generateViaComfyUI(runCtx, prompt, outPath, filename)
		if err == nil {
			return res, nil
		}
		primaryReason = err.Error()
		if !g.cfg.MagpieFallback {
			return ImageGenResult{}, fmt.Errorf("comfyui failed (fallback disabled): %s", primaryReason)
		}
	}

	if g.cfg.MagpieFallback {
		g.modelsMu.RLock()
		primary, fallback := strings.TrimSpace(g.cfg.MagpieModel), strings.TrimSpace(g.cfg.MagpieFallbackModel)
		g.modelsMu.RUnlock()
		size := strings.TrimSpace(req.Size)
		res, err := g.generateViaMagpie(runCtx, prompt, size, outPath, filename, primary)
		if err != nil && fallback != "" && fallback != primary && runCtx.Err() == nil {
			if primaryReason != "" {
				primaryReason += "; "
			}
			primaryReason += "primary Magpie model failed"
			res, err = g.generateViaMagpie(runCtx, prompt, size, outPath, filename, fallback)
		}
		if err == nil {
			res.FallbackReason = primaryReason
			return res, nil
		}
		if primaryReason != "" {
			return ImageGenResult{}, fmt.Errorf("image generation failed (%s); magpie fallback failed (%s)", primaryReason, err.Error())
		}
		return ImageGenResult{}, err
	}

	return ImageGenResult{}, errors.New("no image generation backend is configured")
}

func (g *ChainedImageGenerator) checkComfyGatewayHealth(ctx context.Context, base string) error {
	hCtx, cancel := context.WithTimeout(ctx, 4*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(hCtx, http.MethodGet, base+"/health", nil)
	if err != nil {
		return errors.New("invalid comfyui gateway URL")
	}
	if g.comfyToken != "" {
		req.Header.Set("Authorization", "Bearer "+g.comfyToken)
	}
	resp, err := g.httpClient.Do(req)
	if err != nil {
		return errors.New("windows comfyui gateway unreachable")
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 64<<10))
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("windows comfyui gateway health HTTP %d", resp.StatusCode)
	}
	var parsed struct {
		Status string `json:"status"`
		Reason string `json:"reason"`
	}
	if err := json.Unmarshal(body, &parsed); err != nil {
		return errors.New("invalid windows comfyui gateway health payload")
	}
	st := strings.ToLower(strings.TrimSpace(parsed.Status))
	if st != "ready" {
		if st == "" {
			st = "unavailable"
		}
		if reason := strings.TrimSpace(parsed.Reason); reason != "" {
			return fmt.Errorf("windows comfyui %s (%s)", st, reason)
		}
		return fmt.Errorf("windows comfyui %s", st)
	}
	return nil
}

func (g *ChainedImageGenerator) generateViaComfyGateway(ctx context.Context, prompt, outPath, filename string) (ImageGenResult, error) {
	base := strings.TrimRight(strings.TrimSpace(g.cfg.ComfyUIGatewayURL), "/")
	if err := g.checkComfyGatewayHealth(ctx, base); err != nil {
		return ImageGenResult{}, err
	}
	reqBody, err := json.Marshal(struct {
		Prompt string `json:"prompt"`
	}{Prompt: prompt})
	if err != nil {
		return ImageGenResult{}, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, base+"/generate", bytes.NewReader(reqBody))
	if err != nil {
		return ImageGenResult{}, errors.New("invalid comfyui gateway generate URL")
	}
	req.ContentLength = int64(len(reqBody))
	req.Header.Set("Content-Type", "application/json")
	if g.comfyToken != "" {
		req.Header.Set("Authorization", "Bearer "+g.comfyToken)
	}
	resp, err := g.httpClient.Do(req)
	if err != nil {
		if errors.Is(ctx.Err(), context.DeadlineExceeded) {
			return ImageGenResult{}, errors.New("windows comfyui generation timed out")
		}
		return ImageGenResult{}, errors.New("windows comfyui gateway unreachable")
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(io.LimitReader(resp.Body, maxGeneratedImageBytes+1))
	if err != nil {
		return ImageGenResult{}, errors.New("read windows comfyui response failed")
	}
	if resp.StatusCode != http.StatusOK {
		var errBody struct {
			Error struct {
				Code string `json:"code"`
			} `json:"error"`
		}
		if json.Unmarshal(data, &errBody) == nil && strings.TrimSpace(errBody.Error.Code) != "" {
			return ImageGenResult{}, fmt.Errorf("windows comfyui rejected (%d: %s)", resp.StatusCode, strings.TrimSpace(errBody.Error.Code))
		}
		return ImageGenResult{}, fmt.Errorf("windows comfyui HTTP %d", resp.StatusCode)
	}
	if len(data) == 0 || len(data) > maxGeneratedImageBytes || detectSupportedImageMIME(data) == "" {
		return ImageGenResult{}, errors.New("windows comfyui output is not a valid image")
	}
	if err := os.WriteFile(outPath, data, 0o600); err != nil {
		return ImageGenResult{}, fmt.Errorf("write comfyui output: %w", err)
	}
	return ImageGenResult{
		PhotoPath:     outPath,
		PhotoFilename: filename,
		Backend:       "comfyui",
	}, nil
}

func (g *ChainedImageGenerator) checkComfyGuard(ctx context.Context) error {
	guardURL := strings.TrimRight(strings.TrimSpace(g.cfg.ComfyUIGuardURL), "/")
	if guardURL == "" {
		return nil
	}
	endpoint := guardURL
	if !strings.HasSuffix(endpoint, "/guard/status") && !strings.HasSuffix(endpoint, "/health") {
		endpoint += "/guard/status"
	}
	gCtx, cancel := context.WithTimeout(ctx, 4*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(gCtx, http.MethodGet, endpoint, nil)
	if err != nil {
		return errors.New("invalid comfyui guard URL")
	}
	if g.comfyToken != "" {
		req.Header.Set("Authorization", "Bearer "+g.comfyToken)
	}
	resp, err := g.httpClient.Do(req)
	if err != nil {
		return errors.New("windows guard unreachable")
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 64<<10))
	if resp.StatusCode == http.StatusServiceUnavailable {
		return errors.New("windows worker busy (503)")
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("windows guard HTTP %d", resp.StatusCode)
	}
	var parsed struct {
		State         string `json:"state"`
		Reason        string `json:"reason"`
		GuardBlocked  *bool  `json:"guard_blocked"`
		GuardReason   string `json:"guard_reason"`
		TunnelRunning *bool  `json:"tunnel_running"`
	}
	if err := json.Unmarshal(body, &parsed); err != nil {
		return errors.New("invalid windows guard payload")
	}
	if parsed.TunnelRunning != nil && !*parsed.TunnelRunning {
		return errors.New("windows tunnel offline")
	}
	if parsed.GuardBlocked != nil {
		if *parsed.GuardBlocked {
			reason := strings.TrimSpace(parsed.GuardReason)
			if reason == "" {
				reason = "busy"
			}
			return fmt.Errorf("windows guard blocked (%s)", reason)
		}
		return nil
	}
	if st := strings.ToLower(strings.TrimSpace(parsed.State)); st != "" && st != "ready" {
		reason := strings.TrimSpace(parsed.Reason)
		if reason == "" {
			reason = st
		}
		return fmt.Errorf("windows guard %s", reason)
	}
	return nil
}

func (g *ChainedImageGenerator) generateViaComfyUI(ctx context.Context, prompt, outPath, filename string) (ImageGenResult, error) {
	if err := g.checkComfyGuard(ctx); err != nil {
		return ImageGenResult{}, err
	}
	workflowJSON, err := g.buildComfyWorkflow(prompt)
	if err != nil {
		return ImageGenResult{}, err
	}

	reqBody, err := json.Marshal(map[string]any{
		"client_id": filename,
		"prompt":    json.RawMessage(workflowJSON),
	})
	if err != nil {
		return ImageGenResult{}, err
	}
	base := strings.TrimRight(strings.TrimSpace(g.cfg.ComfyUIURL), "/")
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, base+"/prompt", bytes.NewReader(reqBody))
	if err != nil {
		return ImageGenResult{}, err
	}
	req.Header.Set("Content-Type", "application/json")
	if g.comfyToken != "" {
		req.Header.Set("Authorization", "Bearer "+g.comfyToken)
	}
	resp, err := g.httpClient.Do(req)
	if err != nil {
		return ImageGenResult{}, errors.New("comfyui unreachable")
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 2<<20))
	if err != nil {
		return ImageGenResult{}, errors.New("read comfyui response failed")
	}
	if resp.StatusCode == http.StatusServiceUnavailable {
		return ImageGenResult{}, errors.New("comfyui busy (503)")
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return ImageGenResult{}, fmt.Errorf("comfyui HTTP %d", resp.StatusCode)
	}

	var submitted struct {
		PromptID string `json:"prompt_id"`
	}
	if err := json.Unmarshal(body, &submitted); err != nil || strings.TrimSpace(submitted.PromptID) == "" {
		return ImageGenResult{}, errors.New("comfyui returned no prompt_id")
	}

	imgBytes, err := g.pollComfyOutput(ctx, base, submitted.PromptID)
	if err != nil {
		return ImageGenResult{}, err
	}
	if detectSupportedImageMIME(imgBytes) == "" {
		return ImageGenResult{}, errors.New("comfyui output is not a valid image")
	}
	if err := os.WriteFile(outPath, imgBytes, 0o600); err != nil {
		return ImageGenResult{}, fmt.Errorf("write comfyui output: %w", err)
	}
	return ImageGenResult{
		PhotoPath:     outPath,
		PhotoFilename: filename,
		Backend:       "comfyui",
	}, nil
}

func (g *ChainedImageGenerator) buildComfyWorkflow(prompt string) ([]byte, error) {
	if wfPath := strings.TrimSpace(g.cfg.ComfyUIWorkflow); wfPath != "" {
		raw, err := os.ReadFile(wfPath)
		if err != nil {
			return nil, fmt.Errorf("read comfyui workflow file: %w", err)
		}
		escapedPrompt, err := json.Marshal(prompt)
		if err != nil {
			return nil, err
		}
		// Strip surrounding quotes because the template places {{PROMPT}} inside a JSON string literal.
		inner := string(escapedPrompt[1 : len(escapedPrompt)-1])
		seed := fmt.Sprintf("%d", rand.Int64N(1<<31))
		rendered := strings.ReplaceAll(string(raw), "{{PROMPT}}", inner)
		rendered = strings.ReplaceAll(rendered, "{{SEED}}", seed)
		if !json.Valid([]byte(rendered)) {
			return nil, errors.New("rendered comfyui workflow is not valid JSON")
		}
		return []byte(rendered), nil
	}
	return json.Marshal(map[string]any{"prompt": prompt})
}

func (g *ChainedImageGenerator) pollComfyOutput(ctx context.Context, base, promptID string) ([]byte, error) {
	poll := g.pollInterval
	if poll <= 0 {
		poll = comfyPollInterval
	}
	histURL := base + "/history/" + url.PathEscape(promptID)
	ticker := time.NewTicker(poll)
	defer ticker.Stop()

	for {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, histURL, nil)
		if err != nil {
			return nil, err
		}
		if g.comfyToken != "" {
			req.Header.Set("Authorization", "Bearer "+g.comfyToken)
		}
		resp, err := g.httpClient.Do(req)
		if err == nil {
			body, rerr := io.ReadAll(io.LimitReader(resp.Body, 2<<20))
			resp.Body.Close()
			if rerr == nil && resp.StatusCode >= 200 && resp.StatusCode < 300 {
				if fname, subfolder, imgType, ok := extractComfyImageRef(body, promptID); ok {
					return g.downloadComfyImage(ctx, base, fname, subfolder, imgType)
				}
			}
		}
		select {
		case <-ctx.Done():
			return nil, errors.New("comfyui generation timed out")
		case <-ticker.C:
		}
	}
}

func extractComfyImageRef(historyJSON []byte, promptID string) (filename, subfolder, imgType string, ok bool) {
	var top map[string]struct {
		Outputs map[string]struct {
			Images []struct {
				Filename  string `json:"filename"`
				Subfolder string `json:"subfolder"`
				Type      string `json:"type"`
			} `json:"images"`
		} `json:"outputs"`
	}
	if err := json.Unmarshal(historyJSON, &top); err != nil {
		return "", "", "", false
	}
	entry, exists := top[promptID]
	if !exists {
		return "", "", "", false
	}
	for _, node := range entry.Outputs {
		for _, img := range node.Images {
			if strings.TrimSpace(img.Filename) != "" {
				t := strings.TrimSpace(img.Type)
				if t == "" {
					t = "output"
				}
				return strings.TrimSpace(img.Filename), strings.TrimSpace(img.Subfolder), t, true
			}
		}
	}
	return "", "", "", false
}

func (g *ChainedImageGenerator) downloadComfyImage(ctx context.Context, base, filename, subfolder, imgType string) ([]byte, error) {
	q := url.Values{}
	q.Set("filename", filename)
	if subfolder != "" {
		q.Set("subfolder", subfolder)
	}
	q.Set("type", imgType)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, base+"/view?"+q.Encode(), nil)
	if err != nil {
		return nil, err
	}
	if g.comfyToken != "" {
		req.Header.Set("Authorization", "Bearer "+g.comfyToken)
	}
	resp, err := g.httpClient.Do(req)
	if err != nil {
		return nil, errors.New("download comfyui image failed")
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, fmt.Errorf("comfyui /view HTTP %d", resp.StatusCode)
	}
	data, err := io.ReadAll(io.LimitReader(resp.Body, maxGeneratedImageBytes+1))
	if err != nil {
		return nil, errors.New("read comfyui image bytes failed")
	}
	if len(data) > maxGeneratedImageBytes || len(data) == 0 {
		return nil, errors.New("comfyui image size invalid")
	}
	return data, nil
}

func (g *ChainedImageGenerator) generateViaMagpie(ctx context.Context, prompt, size, outPath, filename, model string) (ImageGenResult, error) {
	_ = os.Remove(outPath)
	args := []string{
		"tool",
		"generate_image",
		"--prompt=" + prompt,
		"-o", outPath,
	}
	if size != "" && len(size) <= 32 && !strings.ContainsAny(size, " \t\r\n") {
		args = append(args, "--size="+size)
	}
	if model != "" {
		args = append(args, "--model="+model)
	}
	env := filteredSkillEnv(g.gatewayURL)
	runner := g.runCmd
	if runner == nil {
		runner = runBoundedCommand
	}
	stdout, stderr, err := runner(ctx, g.cfg.MagpieBin, args, env)
	if err != nil {
		detail := strings.TrimSpace(string(stderr))
		if detail == "" {
			detail = strings.TrimSpace(string(stdout))
		}
		detail = truncateSkillUTF8(strings.ReplaceAll(detail, "\n", " "), 200)
		if detail != "" {
			return ImageGenResult{}, fmt.Errorf("magpie generate_image failed: %s", detail)
		}
		return ImageGenResult{}, errors.New("magpie generate_image failed")
	}
	info, statErr := os.Stat(outPath)
	if statErr != nil || !info.Mode().IsRegular() || info.Size() == 0 || info.Size() > maxGeneratedImageBytes {
		detail := truncateSkillUTF8(strings.ReplaceAll(strings.TrimSpace(string(stdout)), "\n", " "), 200)
		if detail != "" {
			return ImageGenResult{}, fmt.Errorf("magpie generate_image produced no image file: %s", detail)
		}
		return ImageGenResult{}, errors.New("magpie generate_image produced no image file")
	}
	header := make([]byte, 512)
	f, openErr := os.Open(outPath)
	if openErr != nil {
		return ImageGenResult{}, errors.New("cannot inspect generated image file")
	}
	n, _ := f.Read(header)
	f.Close()
	if detectSupportedImageMIME(header[:n]) == "" {
		_ = os.Remove(outPath)
		return ImageGenResult{}, errors.New("magpie generate_image output is not a valid image")
	}
	return ImageGenResult{
		PhotoPath:     outPath,
		PhotoFilename: filename,
		Backend:       "magpie",
	}, nil
}

func sanitizeArtifactID(id string) string {
	var b strings.Builder
	for _, r := range strings.TrimSpace(id) {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '-' || r == '_' {
			b.WriteRune(r)
		}
		if b.Len() >= 64 {
			break
		}
	}
	return b.String()
}
