package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/open-personal-ai/framework/internal/assistant"
	"github.com/open-personal-ai/framework/pkg/config"
	"github.com/open-personal-ai/framework/pkg/contracts"
)

const defaultCompanionURL = "http://127.0.0.1:18090"

func runCompanion(args []string, stdout, stderr io.Writer) error {
	if len(args) == 1 || args[1] == "-h" || args[1] == "--help" {
		printUsage(stderr)
		if len(args) == 1 {
			return fmt.Errorf("%s subcommand is required", args[0])
		}
		return flag.ErrHelp
	}

	command := args[0] + " " + args[1]
	endpoint := "/local/" + args[0] + "s"
	method := http.MethodGet
	switch command {
	case "handoff list", "handoff get", "routine list":
	case "handoff submit", "routine create":
		method = http.MethodPost
	default:
		return fmt.Errorf("unknown command %q", command)
	}

	fs := flag.NewFlagSet(command, flag.ContinueOnError)
	fs.SetOutput(stderr)
	baseURL := fs.String("companion-url", defaultCompanionURL, "loopback Companion HTTP(S) URL")
	var file *string
	if method == http.MethodPost {
		file = fs.String("file", "", "path to JSON request file")
	}
	if err := fs.Parse(args[2:]); err != nil {
		return err
	}
	if command == "handoff get" {
		if fs.NArg() != 1 || strings.TrimSpace(fs.Arg(0)) == "" {
			return errors.New("handoff get requires one handoff ID")
		}
		id := fs.Arg(0)
		if !contracts.IsSafeHandoffIdentifier(id) {
			return errors.New("invalid handoff ID")
		}
		endpoint += "/" + id
	} else if fs.NArg() != 0 {
		return fmt.Errorf("%s does not accept positional arguments", command)
	}

	base, err := parseCompanionURL(*baseURL)
	if err != nil {
		return err
	}
	var body []byte
	if file != nil {
		if strings.TrimSpace(*file) == "" {
			return errors.New("--file is required")
		}
		input, err := os.Open(*file)
		if err != nil {
			return fmt.Errorf("open request: %w", err)
		}
		defer input.Close()
		const maxRequest = 1 << 20
		body, err = io.ReadAll(io.LimitReader(input, maxRequest+1))
		if err != nil {
			return fmt.Errorf("read request: %w", err)
		}
		if len(body) > maxRequest {
			return fmt.Errorf("%s request exceeds 1 MiB", command)
		}
		if err := validateCompanionRequest(command, body); err != nil {
			return fmt.Errorf("%s request: %w", command, err)
		}
	}

	return callCompanion(stdout, method, base+endpoint, body, command)
}

func validateCompanionRequest(command string, body []byte) error {
	if command == "handoff submit" {
		offer, err := config.DecodeStrictJSON[contracts.HandoffOffer](body)
		if err != nil {
			return err
		}
		// Companion generates an ID on submission when the caller omits it.
		if offer.ClientRequestID == "" {
			offer.ClientRequestID = "validation-placeholder"
		}
		return assistant.ValidateHandoffOffer(offer)
	}
	definition, err := config.DecodeStrictJSON[contracts.RoutineDefinition](body)
	if err != nil {
		return err
	}
	return assistant.ValidateRoutineDefinition(definition)
}

func parseCompanionURL(raw string) (string, error) {
	return parseLoopbackURL(raw, "companion-url")
}

func parseLoopbackURL(raw, flagName string) (string, error) {
	u, err := url.Parse(raw)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Hostname() == "" ||
		u.User != nil || u.ForceQuery || u.RawQuery != "" || strings.Contains(raw, "#") ||
		(u.EscapedPath() != "" && u.EscapedPath() != "/") {
		return "", fmt.Errorf("--%s must be an HTTP(S) origin without credentials, query, or fragment", flagName)
	}
	host := u.Hostname()
	if host != "localhost" && !net.ParseIP(host).IsLoopback() {
		return "", fmt.Errorf("--%s must use a loopback host", flagName)
	}
	return strings.TrimSuffix(u.String(), "/"), nil
}

func callCompanion(stdout io.Writer, method, endpoint string, body []byte, command string) error {
	raw, status, err := callLoopback(method, endpoint, body, "Companion", "", command == "handoff submit", false)
	if err != nil {
		return err
	}
	if !json.Valid(raw) {
		return fmt.Errorf("Companion returned invalid JSON (HTTP %s)", status)
	}
	if !validCompanionResponse(command, raw) {
		return fmt.Errorf("Companion returned unexpected JSON shape for %s (HTTP %s)", command, status)
	}
	_, err = stdout.Write(raw)
	return err
}

func callLoopback(method, endpoint string, body []byte, service, token string, acceptQueued, statusOnly bool) ([]byte, string, error) {
	req, err := http.NewRequest(method, endpoint, bytes.NewReader(body))
	if err != nil {
		return nil, "", err
	}
	req.Header.Set("Accept", "application/json")
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}

	// Use a direct transport with no environment proxy or localhost DNS lookup.
	dialer := &net.Dialer{}
	transport := &http.Transport{
		DialContext: func(ctx context.Context, network, address string) (net.Conn, error) {
			host, port, err := net.SplitHostPort(address)
			if err != nil {
				return nil, err
			}
			if host == "localhost" {
				conn, err := dialer.DialContext(ctx, network, net.JoinHostPort("127.0.0.1", port))
				if err == nil {
					return conn, nil
				}
				address = net.JoinHostPort("::1", port)
			}
			return dialer.DialContext(ctx, network, address)
		},
	}
	defer transport.CloseIdleConnections()
	client := &http.Client{
		Timeout:   30 * time.Second,
		Transport: transport,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
	resp, err := client.Do(req)
	if err != nil {
		if token != "" {
			return nil, "", fmt.Errorf("contact %s: HTTP request failed", service)
		}
		return nil, "", fmt.Errorf("contact %s: %w", service, err)
	}
	defer resp.Body.Close()
	status := strings.TrimSpace(fmt.Sprintf("%d %s", resp.StatusCode, http.StatusText(resp.StatusCode)))
	if statusOnly && (resp.StatusCode < 200 || resp.StatusCode >= 300) {
		return nil, "", fmt.Errorf("%s returned HTTP %s", service, status)
	}
	const maxResponse = 2 << 20
	raw, err := io.ReadAll(io.LimitReader(resp.Body, maxResponse+1))
	if err != nil {
		if token != "" {
			return nil, "", fmt.Errorf("read %s response (HTTP %s) failed", service, status)
		}
		return nil, "", fmt.Errorf("read %s response (HTTP %s): %w", service, status, err)
	}
	if len(raw) > maxResponse {
		return nil, "", fmt.Errorf("%s response (HTTP %s) exceeds %d bytes", service, status, maxResponse)
	}
	if resp.StatusCode >= 300 && resp.StatusCode < 400 {
		return nil, "", fmt.Errorf("%s returned HTTP %s (redirect refused)", service, status)
	}
	success := statusOnly || resp.StatusCode == http.StatusOK ||
		(method == http.MethodPost && resp.StatusCode == http.StatusCreated) ||
		(acceptQueued && resp.StatusCode == http.StatusAccepted)
	if !success {
		// Authenticated servers can echo credentials in arbitrary encodings.
		if token != "" {
			return nil, "", fmt.Errorf("%s returned HTTP %s", service, status)
		}
		snippet := bytes.TrimSpace(raw)
		suffix := ""
		// Each byte can expand to four characters when escaped.
		if len(snippet) > 60 {
			snippet = snippet[:60]
			suffix = "..."
		}
		return nil, "", fmt.Errorf("%s returned HTTP %s: %s%s", service, status, strconv.QuoteToASCII(string(snippet)), suffix)
	}
	return raw, status, nil
}

func validCompanionResponse(command string, raw []byte) bool {
	type receipt struct {
		ClientRequestID string `json:"client_request_id"`
		Status          string `json:"status"`
		HandoffID       string `json:"handoff_id"`
	}
	validReceipt := func(item receipt) bool {
		if strings.TrimSpace(item.ClientRequestID) == "" {
			return false
		}
		switch item.Status {
		case "pending", "rejected":
			return true
		case "accepted":
			return contracts.IsSafeHandoffIdentifier(item.HandoffID)
		default:
			return false
		}
	}
	switch command {
	case "handoff submit":
		var result receipt
		return json.Unmarshal(raw, &result) == nil && validReceipt(result)
	case "handoff list":
		var result struct {
			Handoffs []receipt `json:"handoffs"`
		}
		if json.Unmarshal(raw, &result) != nil || result.Handoffs == nil {
			return false
		}
		for _, item := range result.Handoffs {
			if !validReceipt(item) {
				return false
			}
		}
		return true
	case "handoff get":
		var result struct {
			Record  receipt         `json:"record"`
			Handoff json.RawMessage `json:"handoff"`
			Stale   *bool           `json:"stale"`
		}
		var handoff *struct {
			ID string `json:"handoff_id"`
		}
		return json.Unmarshal(raw, &result) == nil && result.Stale != nil && validReceipt(result.Record) &&
			json.Unmarshal(result.Handoff, &handoff) == nil && (handoff == nil || handoff.ID != "")
	case "routine create":
		var result struct {
			ID      string `json:"routine_id"`
			Version int64  `json:"version"`
		}
		return json.Unmarshal(raw, &result) == nil && result.ID != "" && result.Version > 0
	case "routine list":
		var result struct {
			Routines []struct {
				ID      string `json:"routine_id"`
				Version int64  `json:"version"`
			} `json:"routines"`
			Stale *bool `json:"stale"`
		}
		if json.Unmarshal(raw, &result) != nil || result.Routines == nil || result.Stale == nil {
			return false
		}
		for _, item := range result.Routines {
			if strings.TrimSpace(item.ID) == "" || item.Version <= 0 {
				return false
			}
		}
		return true
	}
	return false
}
