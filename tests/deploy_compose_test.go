package tests

import (
	"bytes"
	"errors"
	"fmt"
	"io/fs"
	"os"
	pathpkg "path"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
	"unicode/utf8"
)

type composeDocument struct {
	Services map[string]composeService
	Secrets  map[string]string
	Volumes  map[string]bool
}

type composeService struct {
	Profiles    []string
	Build       composeBuild
	Image       string
	Restart     string
	DependsOn   map[string]string
	User        string
	ReadOnly    bool
	Privileged  bool
	NetworkMode string
	PID         string
	CapDrop     []string
	CapAdd      []string
	SecurityOpt []string
	Tmpfs       []string
	Command     []string
	Ports       []string
	Environment map[string]string
	Volumes     []string
	Secrets     []string
	Healthcheck map[string]any
}

type composeBuild struct {
	Context    string
	Dockerfile string
}

type composeLine struct {
	number int
	indent int
	text   string
}

func parseComposeYAML(content string) (composeDocument, error) {
	var document composeDocument
	var lines []composeLine
	for index, raw := range strings.Split(strings.ReplaceAll(content, "\r\n", "\n"), "\n") {
		if strings.Contains(raw, "\t") {
			return document, fmt.Errorf("line %d: tabs are not allowed", index+1)
		}
		raw = strings.TrimRight(raw, " \r")
		trimmed := strings.TrimSpace(raw)
		if trimmed == "" || strings.HasPrefix(trimmed, "#") {
			continue
		}
		indent := len(raw) - len(strings.TrimLeft(raw, " "))
		if indent%2 != 0 {
			return document, fmt.Errorf("line %d: indentation must use pairs of spaces", index+1)
		}
		lines = append(lines, composeLine{index + 1, indent, strings.TrimSpace(raw)})
	}
	if len(lines) == 0 || lines[0].indent != 0 {
		return document, errors.New("compose YAML must start with a top-level mapping")
	}
	root, next, err := parseComposeMapping(lines, 0, 0)
	if err != nil {
		return document, err
	}
	if next != len(lines) {
		return document, fmt.Errorf("line %d: unexpected content", lines[next].number)
	}
	return composeFromNode(root)
}

func parseComposeMapping(lines []composeLine, start, indent int) (map[string]any, int, error) {
	result := make(map[string]any)
	index := start
	for index < len(lines) && lines[index].indent == indent {
		line := lines[index]
		if strings.HasPrefix(line.text, "-") {
			return nil, index, fmt.Errorf("line %d: unexpected sequence item", line.number)
		}
		key, value, ok := splitComposeKeyValue(line.text)
		if !ok || key == "" {
			return nil, index, fmt.Errorf("line %d: malformed mapping entry", line.number)
		}
		parsedKey, err := parseComposeScalar(key, line.number)
		if err != nil {
			return nil, index, fmt.Errorf("line %d: malformed mapping key: %w", line.number, err)
		}
		key, ok = parsedKey.(string)
		if !ok || key == "" {
			return nil, index, fmt.Errorf("line %d: mapping key must be a non-empty scalar", line.number)
		}
		if _, duplicate := result[key]; duplicate {
			return nil, index, fmt.Errorf("line %d: duplicate key %q", line.number, key)
		}
		index++
		if value != "" {
			parsed, err := parseComposeScalar(value, line.number)
			if err != nil {
				return nil, index, err
			}
			result[key] = parsed
			continue
		}
		if index >= len(lines) || lines[index].indent <= indent {
			result[key] = nil
			continue
		}
		if lines[index].indent != indent+2 {
			return nil, index, fmt.Errorf("line %d: unexpected indentation", lines[index].number)
		}
		var child any
		if lines[index].text == "-" || strings.HasPrefix(lines[index].text, "- ") {
			child, index, err = parseComposeSequence(lines, index, indent+2)
		} else {
			child, index, err = parseComposeMapping(lines, index, indent+2)
		}
		if err != nil {
			return nil, index, err
		}
		result[key] = child
	}
	if index < len(lines) && lines[index].indent > indent {
		return nil, index, fmt.Errorf("line %d: unexpected indentation", lines[index].number)
	}
	return result, index, nil
}

func parseComposeSequence(lines []composeLine, start, indent int) ([]string, int, error) {
	var result []string
	index := start
	for index < len(lines) && lines[index].indent == indent {
		line := lines[index]
		if line.text != "-" && !strings.HasPrefix(line.text, "- ") {
			return nil, index, fmt.Errorf("line %d: expected sequence item", line.number)
		}
		value := strings.TrimSpace(strings.TrimPrefix(line.text, "-"))
		if value == "" || strings.Contains(value, ": ") && splitComposeKeyValueOK(value) {
			return nil, index, fmt.Errorf("line %d: only scalar sequence items are supported", line.number)
		}
		parsed, err := parseComposeScalar(value, line.number)
		if err != nil {
			return nil, index, err
		}
		text, ok := parsed.(string)
		if !ok {
			return nil, index, fmt.Errorf("line %d: inline collections are not supported in sequences", line.number)
		}
		result = append(result, text)
		index++
	}
	if index < len(lines) && lines[index].indent > indent {
		return nil, index, fmt.Errorf("line %d: unexpected sequence indentation", lines[index].number)
	}
	return result, index, nil
}

func splitComposeKeyValueOK(value string) bool {
	_, _, ok := splitComposeKeyValue(value)
	return ok
}

func splitComposeKeyValue(text string) (string, string, bool) {
	var quote rune
	for index, char := range text {
		switch {
		case quote != 0 && char == quote:
			quote = 0
		case quote == 0 && (char == '\'' || char == '"'):
			quote = char
		case quote == 0 && char == ':':
			key := strings.TrimSpace(text[:index])
			value := strings.TrimSpace(text[index+1:])
			if key == "" || strings.ContainsAny(key, "{}[]") {
				return "", "", false
			}
			if value != "" && !strings.HasPrefix(text[index+1:], " ") {
				return "", "", false
			}
			return key, value, true
		}
	}
	return "", "", false
}

func parseComposeScalar(value string, line int) (any, error) {
	if value == "" {
		return nil, fmt.Errorf("line %d: empty scalar or inline-array element", line)
	}
	switch value[0] {
	case '\'', '"':
		quote := value[0]
		if len(value) < 2 || value[len(value)-1] != quote {
			return nil, fmt.Errorf("line %d: unclosed quote", line)
		}
		inner := value[1 : len(value)-1]
		if strings.ContainsRune(inner, rune(quote)) {
			return nil, fmt.Errorf("line %d: embedded quotes are not supported", line)
		}
		if quote == '"' && strings.ContainsRune(inner, '\\') {
			return nil, fmt.Errorf("line %d: escape sequences in double-quoted scalars are not supported", line)
		}
		return inner, nil
	case '[':
		if !strings.HasSuffix(value, "]") {
			return nil, fmt.Errorf("line %d: unclosed inline array", line)
		}
		inner := strings.TrimSpace(value[1 : len(value)-1])
		if inner == "" {
			return []string{}, nil
		}
		var items []string
		for _, part := range strings.Split(inner, ",") {
			parsed, err := parseComposeScalar(strings.TrimSpace(part), line)
			if err != nil {
				return nil, err
			}
			item, ok := parsed.(string)
			if !ok {
				return nil, fmt.Errorf("line %d: nested inline arrays are not supported", line)
			}
			items = append(items, item)
		}
		return items, nil
	case ']':
		return nil, fmt.Errorf("line %d: unmatched array terminator", line)
	}
	if strings.ContainsAny(value, "[\"'") {
		return nil, fmt.Errorf("line %d: malformed scalar", line)
	}
	return value, nil
}

func composeFromNode(root map[string]any) (composeDocument, error) {
	document := composeDocument{Services: make(map[string]composeService), Secrets: make(map[string]string), Volumes: make(map[string]bool)}
	for key := range root {
		if key != "services" && key != "secrets" && key != "volumes" {
			return document, fmt.Errorf("unsupported top-level key %q", key)
		}
	}
	services, err := composeMapping(root["services"], "services")
	if err != nil {
		return document, err
	}
	for name, raw := range services {
		fields, err := composeMapping(raw, "service "+name)
		if err != nil {
			return document, err
		}
		service := composeService{DependsOn: make(map[string]string), Environment: make(map[string]string)}
		for field, value := range fields {
			switch field {
			case "profiles", "cap_drop", "cap_add", "security_opt", "tmpfs", "command", "ports", "volumes", "secrets":
				items, err := composeStrings(value, name+"."+field)
				if err != nil {
					return document, err
				}
				switch field {
				case "profiles":
					service.Profiles = items
				case "cap_drop":
					service.CapDrop = items
				case "cap_add":
					service.CapAdd = items
				case "security_opt":
					service.SecurityOpt = items
				case "tmpfs":
					service.Tmpfs = items
				case "command":
					service.Command = items
				case "ports":
					service.Ports = items
				case "volumes":
					service.Volumes = items
				case "secrets":
					service.Secrets = items
				}
			case "build":
				build, err := composeMapping(value, name+".build")
				if err != nil {
					return document, err
				}
				for key, raw := range build {
					if key != "context" && key != "dockerfile" {
						return document, fmt.Errorf("unsupported %s.build key %q", name, key)
					}
					text, err := composeString(raw, name+".build."+key)
					if err != nil {
						return document, err
					}
					if key == "context" {
						service.Build.Context = text
					} else {
						service.Build.Dockerfile = text
					}
				}
			case "image", "restart", "user", "network_mode", "pid":
				text, err := composeString(value, name+"."+field)
				if err != nil {
					return document, err
				}
				switch field {
				case "image":
					service.Image = text
				case "restart":
					service.Restart = text
				case "user":
					service.User = text
				case "network_mode":
					service.NetworkMode = text
				case "pid":
					service.PID = text
				}
			case "read_only", "privileged":
				text, err := composeString(value, name+"."+field)
				if err != nil {
					return document, err
				}
				if text != "true" && text != "false" {
					return document, fmt.Errorf("%s.%s must be a boolean", name, field)
				}
				if field == "read_only" {
					service.ReadOnly = text == "true"
				} else {
					service.Privileged = text == "true"
				}
			case "depends_on":
				dependencies, err := composeMapping(value, name+".depends_on")
				if err != nil {
					return document, err
				}
				for dependency, raw := range dependencies {
					settings, err := composeMapping(raw, name+".depends_on."+dependency)
					if err != nil {
						return document, err
					}
					if len(settings) != 1 || settings["condition"] == nil {
						return document, fmt.Errorf("%s.depends_on.%s requires condition", name, dependency)
					}
					condition, err := composeString(settings["condition"], "condition")
					if err != nil {
						return document, err
					}
					service.DependsOn[dependency] = condition
				}
			case "environment":
				environment, err := composeMapping(value, name+".environment")
				if err != nil {
					return document, err
				}
				for key, raw := range environment {
					text, err := composeString(raw, name+".environment."+key)
					if err != nil {
						return document, err
					}
					service.Environment[key] = text
				}
			case "healthcheck":
				healthcheck, err := composeMapping(value, name+".healthcheck")
				if err != nil {
					return document, err
				}
				service.Healthcheck = healthcheck
			default:
				return document, fmt.Errorf("unsupported service key %q", name+"."+field)
			}
		}
		document.Services[name] = service
	}
	secrets, err := composeMapping(root["secrets"], "secrets")
	if err != nil {
		return document, err
	}
	for name, raw := range secrets {
		definition, err := composeMapping(raw, "secret "+name)
		if err != nil {
			return document, err
		}
		if len(definition) != 1 || definition["file"] == nil {
			return document, fmt.Errorf("secret %q must contain only file", name)
		}
		file, err := composeString(definition["file"], "secret file")
		if err != nil {
			return document, err
		}
		document.Secrets[name] = file
	}
	volumes, err := composeMapping(root["volumes"], "volumes")
	if err != nil {
		return document, err
	}
	for name, definition := range volumes {
		if definition != nil {
			settings, ok := definition.(map[string]any)
			if !ok || len(settings) != 0 {
				return document, fmt.Errorf("top-level named volume %q must have an empty definition", name)
			}
		}
		document.Volumes[name] = true
	}
	return document, nil
}

func composeMapping(value any, context string) (map[string]any, error) {
	mapping, ok := value.(map[string]any)
	if !ok {
		return nil, fmt.Errorf("%s must be a mapping", context)
	}
	return mapping, nil
}

func composeString(value any, context string) (string, error) {
	text, ok := value.(string)
	if !ok {
		return "", fmt.Errorf("%s must be a scalar", context)
	}
	return text, nil
}

func composeStrings(value any, context string) ([]string, error) {
	items, ok := value.([]string)
	if !ok {
		return nil, fmt.Errorf("%s must be a sequence", context)
	}
	return items, nil
}

func validateComposeProfiles(document composeDocument, assistantctlSource string) error {
	wantServices := []string{"assistant-core", "assistantctl", "model-edge", "model-hub", "postgres"}
	if got := sortedKeys(document.Services); !slices.Equal(got, wantServices) {
		return fmt.Errorf("services = %v, want %v", got, wantServices)
	}
	profiles := map[string][]string{"hub": {}, "edge": {}, "assistant": {}, "dev-test": {}}
	for name, service := range document.Services {
		for _, profile := range service.Profiles {
			members, known := profiles[profile]
			if !known {
				return fmt.Errorf("unknown profile %q", profile)
			}
			profiles[profile] = append(members, name)
		}
	}
	wantProfiles := map[string][]string{
		"hub":       {"model-hub"},
		"edge":      {"model-edge"},
		"assistant": {"assistant-core", "postgres"},
		"dev-test":  {"assistant-core", "assistantctl", "model-edge", "model-hub", "postgres"},
	}
	for profile, want := range wantProfiles {
		got := profiles[profile]
		slices.Sort(got)
		if !slices.Equal(got, want) {
			return fmt.Errorf("profile %s = %v, want %v", profile, got, want)
		}
	}
	if document.Services["assistant-core"].DependsOn["postgres"] != "service_healthy" {
		return errors.New("assistant-core must wait for a healthy postgres")
	}
	wantHealthcheck := []string{"CMD-SHELL", "pg_isready -U $${POSTGRES_USER:-assistant} -d $${POSTGRES_DB:-assistant}"}
	if test, ok := document.Services["postgres"].Healthcheck["test"].([]string); !ok || !slices.Equal(test, wantHealthcheck) {
		return fmt.Errorf("postgres healthcheck.test = %v, want %v", test, wantHealthcheck)
	}
	if disable, exists := document.Services["postgres"].Healthcheck["disable"]; exists && disable != "false" {
		return fmt.Errorf("postgres healthcheck must not be disabled (disable=%v)", disable)
	}
	if !strings.Contains(assistantctlSource, `os.Getenv("ASSISTANT_MEMORY_DIR")`) {
		return errors.New("assistantctl source must reference os.Getenv(\"ASSISTANT_MEMORY_DIR\")")
	}
	const memoryMount = "assistant_state:/var/lib/framework"
	if !slices.Contains(document.Services["assistantctl"].Volumes, memoryMount) {
		return fmt.Errorf("assistantctl must mount %s", memoryMount)
	}
	if value := document.Services["assistantctl"].Environment["ASSISTANT_MEMORY_DIR"]; value != "/var/lib/framework" {
		return fmt.Errorf("assistantctl.ASSISTANT_MEMORY_DIR = %q, must match assistant_state destination /var/lib/framework", value)
	}
	return nil
}

func splitComposeColon(raw string) []string {
	var parts []string
	start := 0
	depth := 0
	for i := 0; i < len(raw); i++ {
		if i+1 < len(raw) && raw[i] == '$' && raw[i+1] == '{' {
			depth++
			i++
			continue
		}
		if raw[i] == '}' && depth > 0 {
			depth--
			continue
		}
		if raw[i] == ':' && depth == 0 {
			parts = append(parts, raw[start:i])
			start = i + 1
		}
	}
	return append(parts, raw[start:])
}

func validateComposeHardening(document composeDocument, configExists func(string) bool) error {
	allowedPostgresCaps := []string{"CHOWN", "DAC_OVERRIDE", "FOWNER", "SETGID", "SETUID"}
	dangerousCaps := map[string]bool{"ALL": true, "NET_ADMIN": true, "SYS_ADMIN": true, "SYS_MODULE": true, "SYS_PTRACE": true}
	requiredMounts := map[string][]string{
		"model-hub":      {"${HUB_CONFIG_FILE:-./config/hub.example.json}:/etc/framework/config.json:ro"},
		"model-edge":     {"${EDGE_CONFIG_FILE:-./config/edge.example.json}:/etc/framework/config.json:ro", "edge_cache:/var/lib/framework"},
		"postgres":       {"postgres_data:/var/lib/postgresql/data", "../migrations:/docker-entrypoint-initdb.d:ro"},
		"assistant-core": {"${ASSISTANT_CONFIG_FILE:-./config/assistant.example.json}:/etc/framework/config.json:ro", "assistant_state:/var/lib/framework"},
		"assistantctl":   {"assistant_state:/var/lib/framework"},
	}
	requiredPorts := map[string][]string{
		"model-hub":      {"127.0.0.1:${HUB_PORT:-14100}:14100"},
		"model-edge":     {"127.0.0.1:${EDGE_ROUTER_PORT:-14000}:14000", "127.0.0.1:${EDGE_INGRESS_PORT:-14200}:14200"},
		"postgres":       {"127.0.0.1:${POSTGRES_PORT:-5432}:5432"},
		"assistant-core": {"127.0.0.1:${ASSISTANT_PORT:-14300}:14300"},
		"assistantctl":   {},
	}
	requiredSecrets := map[string][]string{
		"model-hub":      {"hub_cluster_token", "hub_client_token", "cloud_api_key"},
		"model-edge":     {"hub_cluster_token", "edge_ingress_token"},
		"postgres":       {"postgres_password"},
		"assistant-core": {"assistant_api_token", "hub_client_token", "database_url", "postgres_password", "telegram_bot_token", "webhook_hmac_secret"},
		"assistantctl":   {},
	}
	requiredSecretEnv := map[string]map[string]string{
		"model-hub":      {"HUB_CLUSTER_TOKEN_FILE": "hub_cluster_token", "HUB_CLIENT_TOKEN_FILE": "hub_client_token", "CLOUD_API_KEY_FILE": "cloud_api_key"},
		"model-edge":     {"HUB_CLUSTER_TOKEN_FILE": "hub_cluster_token", "EDGE_INGRESS_TOKEN_FILE": "edge_ingress_token"},
		"postgres":       {"POSTGRES_PASSWORD_FILE": "postgres_password"},
		"assistant-core": {"ASSISTANT_API_TOKEN_FILE": "assistant_api_token", "HUB_CLIENT_TOKEN_FILE": "hub_client_token", "DATABASE_URL_FILE": "database_url", "DB_PASSWORD_FILE": "postgres_password", "TELEGRAM_BOT_TOKEN_FILE": "telegram_bot_token", "WEBHOOK_HMAC_SECRET_FILE": "webhook_hmac_secret"},
		"assistantctl":   {},
	}
	interpolation := regexp.MustCompile(`^\$\{([A-Z][A-Z0-9_]*):-([0-9]+)\}$`)
	usedSecrets := make(map[string]bool)
	for name, service := range document.Services {
		if !service.ReadOnly || !slices.Contains(service.CapDrop, "ALL") || !slices.Contains(service.SecurityOpt, "no-new-privileges:true") {
			return fmt.Errorf("%s lacks read-only root, cap_drop ALL, or no-new-privileges", name)
		}
		if !slices.Equal(service.SecurityOpt, []string{"no-new-privileges:true"}) {
			return fmt.Errorf("%s security_opt must contain only no-new-privileges:true", name)
		}
		if service.Privileged {
			return fmt.Errorf("%s enables privileged access", name)
		}
		if service.NetworkMode != "" {
			return fmt.Errorf("%s network_mode is forbidden", name)
		}
		if service.PID != "" {
			return fmt.Errorf("%s pid is forbidden", name)
		}
		requiredTmpfs := []string{"/tmp"}
		if name == "postgres" {
			requiredTmpfs = append(requiredTmpfs, "/run/postgresql")
		}
		if err := validateServiceTmpfs(name, service.Tmpfs, requiredTmpfs); err != nil {
			return err
		}
		normalizedPorts := make([]string, 0, len(service.Ports))
		for _, port := range service.Ports {
			portWithoutProtocol, protocol, hasProtocol := strings.Cut(port, "/")
			if hasProtocol && protocol != "tcp" {
				return fmt.Errorf("%s port %q must use bare TCP or /tcp", name, port)
			}
			if hasProtocol && strings.Contains(protocol, "/") {
				return fmt.Errorf("%s port %q has a malformed protocol", name, port)
			}
			parts := splitComposeColon(portWithoutProtocol)
			if len(parts) != 3 || parts[0] != "127.0.0.1" || strings.TrimSpace(parts[1]) == "" || strings.TrimSpace(parts[2]) == "" {
				return fmt.Errorf("%s port %q is not strictly loopback-bound", name, port)
			}
			match := interpolation.FindStringSubmatch(parts[1])
			if match == nil || strings.Contains(parts[1], "$$") || strings.Contains(parts[1], "${") && !strings.HasPrefix(parts[1], "${") {
				return fmt.Errorf("%s port %q must use a ${VAR:-default} host interpolation", name, port)
			}
			defaultPort, err := strconv.Atoi(match[2])
			if err != nil || defaultPort < 1 || defaultPort > 65535 {
				return fmt.Errorf("%s port %q has an invalid default port", name, port)
			}
			containerPort, err := strconv.Atoi(parts[2])
			if err != nil || containerPort < 1 || containerPort > 65535 {
				return fmt.Errorf("%s port %q has an invalid container port", name, port)
			}
			normalizedPorts = append(normalizedPorts, portWithoutProtocol)
		}
		if !slices.Equal(normalizedPorts, requiredPorts[name]) {
			return fmt.Errorf("%s ports = %v, want %v", name, service.Ports, requiredPorts[name])
		}
		if name == "postgres" {
			for _, capability := range service.CapAdd {
				if !slices.Contains(allowedPostgresCaps, capability) || dangerousCaps[capability] {
					return fmt.Errorf("postgres capability %q is not allowed", capability)
				}
			}
		} else if service.User != "65532:65532" || len(service.CapAdd) != 0 {
			return fmt.Errorf("%s must run as 65532:65532 without added capabilities", name)
		}
		if !slices.Equal(service.Volumes, requiredMounts[name]) {
			return fmt.Errorf("%s volumes = %v, want exact required mounts %v", name, service.Volumes, requiredMounts[name])
		}
		for _, mount := range service.Volumes {
			parts := splitComposeColon(mount)
			if len(parts) != 2 && len(parts) != 3 {
				return fmt.Errorf("%s has malformed volume %q", name, mount)
			}
			if strings.Contains(parts[0], "${") {
				pattern := regexp.MustCompile(`^\$\{[A-Z][A-Z0-9_]*:-(\./config/[^}:]+)\}$`)
				match := pattern.FindStringSubmatch(parts[0])
				if match == nil || parts[1] != "/etc/framework/config.json" {
					return fmt.Errorf("%s config mount %q has an invalid source or destination", name, mount)
				}
				if len(parts) != 3 || parts[2] != "ro" {
					return fmt.Errorf("%s config mount %q is not read-only", name, mount)
				}
				if !configExists(match[1]) {
					return fmt.Errorf("%s config mount %q has no shipped file", name, mount)
				}
			}
			if (strings.HasPrefix(parts[0], ".") || strings.HasPrefix(parts[0], "/")) && (len(parts) != 3 || parts[2] != "ro") {
				return fmt.Errorf("%s bind mount %q must be read-only", name, mount)
			}
			if !strings.HasPrefix(parts[0], ".") && !strings.HasPrefix(parts[0], "/") && !strings.Contains(parts[0], "${") && !document.Volumes[parts[0]] {
				return fmt.Errorf("%s uses undeclared named volume %q", name, parts[0])
			}
		}
		if !slices.Equal(service.Secrets, requiredSecrets[name]) {
			return fmt.Errorf("%s secrets = %v, want %v", name, service.Secrets, requiredSecrets[name])
		}
		for _, secret := range service.Secrets {
			if document.Secrets[secret] == "" {
				return fmt.Errorf("%s uses undeclared secret %q", name, secret)
			}
			usedSecrets[secret] = true
		}
		for key, value := range service.Environment {
			if !strings.HasSuffix(key, "_FILE") {
				continue
			}
			if requiredSecretEnv[name][key] == "" {
				return fmt.Errorf("%s has unexpected secret environment key %s", name, key)
			}
			secret := strings.TrimPrefix(value, "/run/secrets/")
			if secret == value || secret != requiredSecretEnv[name][key] || !slices.Contains(service.Secrets, secret) {
				return fmt.Errorf("%s.%s must reference mounted secret %q", name, key, requiredSecretEnv[name][key])
			}
		}
		var envKeys []string
		for key := range requiredSecretEnv[name] {
			envKeys = append(envKeys, key)
		}
		slices.Sort(envKeys)
		for _, key := range envKeys {
			if service.Environment[key] != "/run/secrets/"+requiredSecretEnv[name][key] {
				return fmt.Errorf("%s.%s must reference %s", name, key, requiredSecretEnv[name][key])
			}
		}
	}
	for name, file := range document.Secrets {
		if !usedSecrets[name] || file != "${SECRETS_DIR:-./secrets}/"+name+".txt" {
			return fmt.Errorf("secret %q is unused or has an invalid file path", name)
		}
	}
	return nil
}

func validateServiceTmpfs(serviceName string, mounts []string, required []string) error {
	seenDest := make(map[string]bool)
	for _, mount := range mounts {
		parts := strings.Split(mount, ":")
		if len(parts) != 2 || strings.TrimSpace(parts[0]) == "" || parts[0] != strings.TrimSpace(parts[0]) || parts[1] == "" {
			return fmt.Errorf("%s tmpfs mount %q is malformed", serviceName, mount)
		}
		if !strings.HasPrefix(parts[0], "/") {
			return fmt.Errorf("%s tmpfs mount %q must use an absolute container path", serviceName, mount)
		}
		dest := pathpkg.Clean(parts[0])
		if seenDest[dest] {
			return fmt.Errorf("%s tmpfs mount duplicates destination %q", serviceName, dest)
		}
		seen := make(map[string]bool)
		for _, option := range strings.Split(parts[1], ",") {
			if option == "" || seen[option] || option == "exec" || option == "suid" || option == "dev" || strings.TrimSpace(option) != option {
				return fmt.Errorf("%s tmpfs mount %q has disallowed or malformed option %q", serviceName, mount, option)
			}
			seen[option] = true
		}
		if !seen["noexec"] || !seen["nosuid"] {
			return fmt.Errorf("%s tmpfs mount %q lacks required noexec,nosuid options", serviceName, mount)
		}
		seenDest[dest] = true
	}
	for _, req := range required {
		if !seenDest[pathpkg.Clean(req)] {
			return fmt.Errorf("%s lacks required noexec,nosuid tmpfs mount %s", serviceName, req)
		}
	}
	return nil
}

func parseEnvExample(content string) (map[string]string, error) {
	values := make(map[string]string)
	for index, line := range strings.Split(strings.ReplaceAll(content, "\r\n", "\n"), "\n") {
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		key, value, ok := strings.Cut(line, "=")
		if !ok || !regexp.MustCompile(`^[A-Z][A-Z0-9_]*$`).MatchString(key) || value == "" || strings.ContainsAny(value, "\r\n") {
			return nil, fmt.Errorf("env.example line %d is malformed or empty", index+1)
		}
		if _, duplicate := values[key]; duplicate {
			return nil, fmt.Errorf("env.example line %d duplicates %s", index+1, key)
		}
		values[key] = value
	}
	return values, nil
}

var composeInterpolation = regexp.MustCompile(`(^|[^$])\$\{([A-Z][A-Z0-9_]*)(?::-([^}]*))?\}`)

func validateComposeEnv(composeContent string, document composeDocument, environment map[string]string) error {
	seen := make(map[string]bool)
	for _, match := range composeInterpolation.FindAllStringSubmatch(composeContent, -1) {
		key, fallback := match[2], match[3]
		value, exists := environment[key]
		if !exists || value != fallback || seen[key] && fallback == "" {
			return fmt.Errorf("compose interpolation %s default %q does not match env.example %q", key, fallback, value)
		}
		if seen[key] {
			continue
		}
		seen[key] = true
	}
	envSecrets := make(map[string]bool)
	for key, value := range environment {
		if !strings.HasSuffix(key, "_FILE") || !strings.HasPrefix(value, "/run/secrets/") {
			continue
		}
		name := strings.TrimPrefix(value, "/run/secrets/")
		if document.Secrets[name] == "" {
			return fmt.Errorf("env.example %s references undeclared secret %s", key, name)
		}
		envSecrets[name] = true
	}
	for name := range document.Secrets {
		if !envSecrets[name] {
			return fmt.Errorf("secret %s has no env.example *_FILE entry", name)
		}
	}
	return nil
}

func validateMigrations(mounts []string, names []string, contents map[string][]byte) error {
	if !slices.Contains(mounts, "../migrations:/docker-entrypoint-initdb.d:ro") {
		return errors.New("postgres must mount ../migrations read-only")
	}
	seen := make(map[int]bool)
	for _, name := range names {
		if len(name) < 5 || name[3] != '_' || !strings.HasSuffix(name, ".sql") || len(bytes.TrimSpace(contents[name])) == 0 || !utf8.Valid(contents[name]) {
			return fmt.Errorf("migration %q is not a non-empty UTF-8 SQL file", name)
		}
		prefix, err := strconv.Atoi(name[:3])
		if err != nil || prefix < 1 || seen[prefix] {
			return fmt.Errorf("migration %q has an invalid or duplicate numeric prefix", name)
		}
		seen[prefix] = true
	}
	for prefix := 1; prefix <= len(names); prefix++ {
		if !seen[prefix] {
			return fmt.Errorf("migration sequence has a gap at %03d", prefix)
		}
	}
	return nil
}

func validateShippedMigrations(mounts []string, names []string, contents map[string][]byte) error {
	if err := validateMigrations(mounts, names, contents); err != nil {
		return err
	}
	want := []string{"001_init.sql", "002_shared_memory_ledger.sql", "003_snapshot_and_provenance.sql", "004_handoff_and_routines.sql", "005_priority_queue_and_aggregator.sql", "006_memory_tags.sql", "007_dream_observation.sql", "008_github_watches.sql", "009_self_evolve.sql", "010_runtime_settings.sql", "011_persona_affect.sql", "012_stickers.sql", "013_memory_candidates.sql", "014_owner_profiles.sql", "015_memory_search_tokens.sql", "016_memory_embeddings.sql", "017_github_issue_templates.sql", "018_self_evolve_diary_review.sql", "019_issue_draft_context.sql", "020_a2a_rooms.sql", "021_proactive_outreach.sql", "022_memory_tag_registry.sql", "023_component_logs.sql", "024_control_tower_privileges.sql", "025_control_tower_reminders.sql"}
	sorted := slices.Clone(names)
	slices.Sort(sorted)
	if !slices.Equal(sorted, want) {
		return fmt.Errorf("migrations = %v, want %v", sorted, want)
	}
	return nil
}

func validateDockerfile(content, filename, goVersion string, service composeService, commandExists func(string) bool) error {
	lines := dockerfileLogicalLines(content)
	var froms []string
	var copies []string
	var builderRuns []string
	var entrypoint, user string
	var exposes []string
	for _, line := range lines {
		fields := strings.Fields(line)
		if len(fields) == 0 {
			continue
		}
		instruction := strings.ToUpper(fields[0])
		normalizedLine := instruction + strings.TrimPrefix(line, fields[0])
		switch instruction {
		case "FROM":
			froms = append(froms, normalizedLine)
		case "RUN":
			switch len(froms) {
			case 1:
				builderRuns = append(builderRuns, line)
			case 2:
				return fmt.Errorf("%s has an unexpected runtime RUN instruction", filename)
			}
		case "USER":
			if len(froms) == 2 {
				user = strings.TrimSpace(strings.TrimPrefix(normalizedLine, "USER"))
			}
		case "COPY", "ADD":
			if len(froms) == 2 {
				copies = append(copies, normalizedLine)
			}
		case "EXPOSE":
			if len(froms) == 2 {
				exposes = append(exposes, fields[1:]...)
			}
		case "ENTRYPOINT":
			if len(froms) == 2 {
				entrypoint = strings.TrimSpace(strings.TrimPrefix(normalizedLine, "ENTRYPOINT"))
			}
		case "CMD":
			if len(froms) == 2 {
				return fmt.Errorf("%s has an unexpected runtime CMD", filename)
			}
		}
	}
	command := map[string]string{"Dockerfile.assistant": "assistant-core", "Dockerfile.ctl": "assistantctl", "Dockerfile.edge": "model-edge", "Dockerfile.hub": "model-hub"}[filename]
	if command == "" {
		return fmt.Errorf("unknown Dockerfile %s", filename)
	}
	binary := command
	wantFrom := "FROM docker.io/library/golang:" + goVersion + "-alpine AS builder"
	if len(froms) != 2 || froms[0] != wantFrom || froms[1] != "FROM gcr.io/distroless/static-debian12:nonroot" {
		return fmt.Errorf("%s has incorrect builder or final FROM", filename)
	}
	if len(builderRuns) != 1 || !validBuilderRun(builderRuns[0], binary) || !commandExists(binary) {
		return fmt.Errorf("%s has an invalid static build targeting %s", filename, binary)
	}
	if user != "65532:65532" || entrypoint != `["/usr/local/bin/`+binary+`"]` {
		return fmt.Errorf("%s has an invalid USER or ENTRYPOINT", filename)
	}
	if len(copies) != 2 || copies[0] != "COPY --from=builder /out/"+binary+" /usr/local/bin/"+binary || copies[1] != "COPY --from=builder /src/spec /usr/share/framework/spec" {
		return fmt.Errorf("%s has unexpected runtime COPY/ADD instructions", filename)
	}
	var normalizedExposes []string
	for _, exposed := range exposes {
		normalizedExposes = append(normalizedExposes, strings.TrimSuffix(exposed, "/tcp"))
	}
	slices.Sort(normalizedExposes)
	var published []string
	for _, port := range service.Ports {
		portWithoutProtocol := strings.TrimSuffix(port, "/tcp")
		parts := splitComposeColon(portWithoutProtocol)
		if len(parts) == 3 {
			published = append(published, parts[2])
		}
	}
	slices.Sort(published)
	if !slices.Equal(normalizedExposes, published) {
		return fmt.Errorf("%s EXPOSE %v does not match compose ports %v", filename, exposes, published)
	}
	return nil
}

func validBuilderRun(line, binary string) bool {
	fields := strings.Fields(line)
	want := []string{
		"CGO_ENABLED=0",
		"GOOS=${TARGETOS}",
		"GOARCH=${TARGETARCH}",
		"go",
		"build",
		"-trimpath",
		`-ldflags="-s`,
		`-w"`,
		"-o",
		"/out/" + binary,
		"./cmd/" + binary,
	}
	return len(fields) == len(want)+1 && strings.ToUpper(fields[0]) == "RUN" && slices.Equal(fields[1:], want)
}

func dockerfileLogicalLines(content string) []string {
	var lines []string
	var current string
	for _, raw := range strings.Split(strings.ReplaceAll(content, "\r\n", "\n"), "\n") {
		raw = strings.TrimSpace(raw)
		if raw == "" || strings.HasPrefix(raw, "#") && current == "" {
			continue
		}
		continuation := strings.HasSuffix(raw, "\\")
		current += " " + strings.TrimSpace(strings.TrimSuffix(raw, "\\"))
		if !continuation {
			lines = append(lines, strings.TrimSpace(current))
			current = ""
		}
	}
	return lines
}

func sortedKeys[V any](values map[string]V) []string {
	keys := make([]string, 0, len(values))
	for key := range values {
		keys = append(keys, key)
	}
	slices.Sort(keys)
	return keys
}

func loadComposeFixture(t *testing.T) (string, composeDocument, string) {
	t.Helper()
	content := readDeployFile(t, "deploy/compose.yaml")
	document, err := parseComposeYAML(content)
	if err != nil {
		t.Fatal(err)
	}
	return content, document, readDeployFile(t, "cmd/assistantctl/main.go")
}

func readDeployFile(t *testing.T, path string) string {
	t.Helper()
	content, err := os.ReadFile(filepath.Join("..", filepath.FromSlash(path)))
	if err != nil {
		t.Fatal(err)
	}
	return string(content)
}

func TestParseComposeYAMLRejectsMalformedInput(t *testing.T) {
	valid, _, _ := loadComposeFixture(t)
	for _, test := range []struct{ name, content, wantErr string }{
		{"tabs", "services:\n\tmodel-hub:\n", "tabs are not allowed"},
		{"duplicate keys", "services:\n  model-hub:\n    image: one\n    image: two\n", "duplicate key"},
		{"duplicate normalized keys", "services:\n  model-hub:\n    image: one\n    \"image\": two\n", "duplicate key"},
		{"escaped double-quoted key", "services:\n  postgres:\n    environment:\n      POSTGRES_USER: assistant\n      \"POSTGRES_\\u0055SER\": assistant\n", "escape sequences"},
		{"malformed mapping", "services\n  model-hub:\n", "malformed mapping entry"},
		{"unclosed quote", "services:\n  model-hub:\n    image: \"unterminated\n", "unclosed quote"},
		{"unclosed array", "services:\n  model-hub:\n    profiles: [\"hub\"\n", "unclosed inline array"},
		{"bad sequence", "services:\n  model-hub:\n    profiles:\n      hub\n", "malformed mapping entry"},
		{"missing sequence space", "services:\n  model-hub:\n    profiles:\n      -ALL\n", "unexpected sequence item"},
		{"empty inline array element", "services:\n  model-hub:\n    profiles: [\"hub\", ]\n", "empty scalar or inline-array element"},
		{"sequence for image", "services:\n  model-hub:\n    image: [one]\n", "model-hub.image must be a scalar"},
		{"duplicate shipped key", strings.Replace(valid, "    image: open-personal-ai/model-hub:local", "    image: open-personal-ai/model-hub:local\n    image: duplicate", 1), "duplicate key"},
	} {
		t.Run(test.name, func(t *testing.T) {
			if _, err := parseComposeYAML(test.content); err == nil || !strings.Contains(err.Error(), test.wantErr) {
				t.Fatalf("error = %v, want substring %q", err, test.wantErr)
			}
		})
	}
}

func TestParseEnvExampleRejectsMalformedInput(t *testing.T) {
	for _, test := range []struct{ name, content, wantErr string }{
		{"duplicate key", "HUB_PORT=14100\nHUB_PORT=14100\n", "duplicates HUB_PORT"},
		{"empty value", "HUB_PORT=\n", "malformed or empty"},
		{"missing value", "HUB_PORT\n", "malformed or empty"},
		{"invalid key", "hub-port=14100\n", "malformed or empty"},
	} {
		t.Run(test.name, func(t *testing.T) {
			if _, err := parseEnvExample(test.content); err == nil || !strings.Contains(err.Error(), test.wantErr) {
				t.Fatalf("error = %v, want substring %q", err, test.wantErr)
			}
		})
	}
}

func TestComposeProfilesAndServices(t *testing.T) {
	_, document, source := loadComposeFixture(t)
	if err := validateComposeProfiles(document, source); err != nil {
		t.Fatal(err)
	}
}

func TestComposeHardeningInvariants(t *testing.T) {
	_, document, _ := loadComposeFixture(t)
	err := validateComposeHardening(document, func(path string) bool {
		_, err := os.Stat(filepath.Join("..", "deploy", filepath.FromSlash(path)))
		return err == nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

func TestComposeEnvExampleAndMigrationsSync(t *testing.T) {
	content, document, _ := loadComposeFixture(t)
	environment, err := parseEnvExample(readDeployFile(t, "deploy/env.example"))
	if err != nil {
		t.Fatal(err)
	}
	if err := validateComposeEnv(content, document, environment); err != nil {
		t.Fatal(err)
	}
	entries, err := os.ReadDir(filepath.Join("..", "migrations"))
	if err != nil {
		t.Fatal(err)
	}
	contents := make(map[string][]byte)
	var names []string
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		data, err := os.ReadFile(filepath.Join("..", "migrations", entry.Name()))
		if err != nil {
			t.Fatal(err)
		}
		names = append(names, entry.Name())
		contents[entry.Name()] = data
	}
	if err := validateShippedMigrations(document.Services["postgres"].Volumes, names, contents); err != nil {
		t.Fatal(err)
	}
}

func TestDockerfilesMatchComposeAndHardening(t *testing.T) {
	_, document, _ := loadComposeFixture(t)
	goVersion := readGoModVersion(t)
	paths, err := fs.Glob(os.DirFS(filepath.Join("..", "deploy")), "Dockerfile.*")
	if err != nil || len(paths) == 0 {
		t.Fatalf("discover Dockerfiles: %v", err)
	}
	if err := validateComposeDockerfileBindings(document, paths); err != nil {
		t.Fatal(err)
	}
	for serviceName, service := range document.Services {
		if service.Build.Dockerfile == "" {
			continue
		}
		resolved := filepath.Join("..", "deploy", filepath.FromSlash(service.Build.Context), filepath.FromSlash(service.Build.Dockerfile))
		raw, err := os.ReadFile(resolved)
		if err != nil {
			t.Fatalf("read %s Dockerfile %s: %v", serviceName, resolved, err)
		}
		filename := filepath.Base(resolved)
		err = validateDockerfile(string(raw), filename, goVersion, service, func(command string) bool {
			info, err := os.Stat(filepath.Join("..", "cmd", command))
			return err == nil && info.IsDir()
		})
		if err != nil {
			t.Error(err)
		}
	}
}

func parseGoModVersion(content string) (string, error) {
	match := regexp.MustCompile(`(?m)^go ([0-9]+\.[0-9]+)(?:\.[0-9]+)?$`).FindStringSubmatch(strings.ReplaceAll(content, "\r\n", "\n"))
	if match == nil {
		return "", errors.New("go.mod has no Go version")
	}
	return match[1], nil
}

func readGoModVersion(t *testing.T) string {
	t.Helper()
	version, err := parseGoModVersion(readDeployFile(t, "go.mod"))
	if err != nil {
		t.Fatal(err)
	}
	return version
}

func differentGoVersion(base string) string {
	majorText, minorText, ok := strings.Cut(base, ".")
	if !ok {
		return base + ".1"
	}
	minor, err := strconv.Atoi(minorText)
	if err != nil {
		return majorText + ".99"
	}
	return fmt.Sprintf("%s.%d", majorText, minor+1)
}

func validateComposeDockerfileBindings(document composeDocument, discoveredPaths []string) error {
	want := map[string]string{"model-hub": "deploy/Dockerfile.hub", "model-edge": "deploy/Dockerfile.edge", "assistant-core": "deploy/Dockerfile.assistant", "assistantctl": "deploy/Dockerfile.ctl"}
	for name, service := range document.Services {
		if _, expected := want[name]; !expected && (service.Build.Context != "" || service.Build.Dockerfile != "") {
			return fmt.Errorf("%s has unexpected build configuration", name)
		}
	}
	seen := make(map[string]string)
	for name, expected := range want {
		service := document.Services[name]
		if service.Build.Context != ".." {
			return fmt.Errorf("%s build context = %q, want ..", name, service.Build.Context)
		}
		if service.Build.Dockerfile != expected {
			return fmt.Errorf("%s build.dockerfile = %q, want %s", name, service.Build.Dockerfile, expected)
		}
		clean := filepath.Clean(filepath.FromSlash(service.Build.Dockerfile))
		if filepath.IsAbs(clean) || clean == "." || strings.HasPrefix(clean, ".."+string(filepath.Separator)) || filepath.ToSlash(clean) != expected {
			return fmt.Errorf("%s build.dockerfile = %q, want %s", name, service.Build.Dockerfile, expected)
		}
		path := filepath.Join("..", "deploy", filepath.FromSlash(service.Build.Context), clean)
		if filepath.ToSlash(path) != "../deploy/"+strings.TrimPrefix(expected, "deploy/") {
			return fmt.Errorf("%s build.dockerfile resolves outside framework/deploy: %s", name, path)
		}
		seen[expected] = name
	}
	var discovered []string
	for _, path := range discoveredPaths {
		path = filepath.ToSlash(filepath.Clean(filepath.FromSlash(path)))
		if !strings.HasPrefix(path, "Dockerfile.") {
			return fmt.Errorf("unexpected discovered Dockerfile path %q", path)
		}
		binding := "deploy/" + path
		if seen[binding] == "" {
			return fmt.Errorf("unreferenced Dockerfile %s", binding)
		}
		discovered = append(discovered, binding)
	}
	slices.Sort(discovered)
	var expected []string
	for path := range seen {
		expected = append(expected, path)
	}
	slices.Sort(expected)
	if !slices.Equal(discovered, expected) {
		return fmt.Errorf("Dockerfiles %v do not match compose builds %v", discovered, expected)
	}
	return nil
}

func TestDeployValidationRejectsDrift(t *testing.T) {
	content, document, source := loadComposeFixture(t)
	environment, err := parseEnvExample(readDeployFile(t, "deploy/env.example"))
	if err != nil {
		t.Fatal(err)
	}
	configExists := func(string) bool { return true }
	if err := validateComposeProfiles(document, source); err != nil {
		t.Fatalf("unmodified Compose profiles: %v", err)
	}
	if err := validateComposeHardening(document, configExists); err != nil {
		t.Fatalf("unmodified Compose hardening: %v", err)
	}
	if err := validateComposeEnv(content, document, environment); err != nil {
		t.Fatalf("unmodified env.example: %v", err)
	}
	dockerfile := readDeployFile(t, "deploy/Dockerfile.hub")
	service := document.Services["model-hub"]
	goVersion := readGoModVersion(t)
	if parsed, err := parseGoModVersion("module example.com/test\n\ngo 1.24.1\n"); err != nil || parsed != "1.24" {
		t.Fatalf("parseGoModVersion(patch) = (%q, %v), want (1.24, nil)", parsed, err)
	}
	if err := validateDockerfile(dockerfile, "Dockerfile.hub", goVersion, service, func(string) bool { return true }); err != nil {
		t.Fatalf("unmodified Dockerfile: %v", err)
	}
	t.Run("explicit tcp port suffix accepted", func(t *testing.T) {
		withTCP := cloneCompose(document)
		hub := withTCP.Services["model-hub"]
		hub.Ports[0] = "127.0.0.1:${HUB_PORT:-14100}:14100/tcp"
		withTCP.Services["model-hub"] = hub
		if err := validateComposeHardening(withTCP, configExists); err != nil {
			t.Fatalf("validateComposeHardening(/tcp): %v", err)
		}
		if err := validateDockerfile(dockerfile, "Dockerfile.hub", goVersion, hub, func(string) bool { return true }); err != nil {
			t.Fatalf("validateDockerfile(/tcp): %v", err)
		}
		dockerfileWithTCP := strings.Replace(dockerfile, "EXPOSE 14100", "EXPOSE 14100/tcp", 1)
		if dockerfileWithTCP == dockerfile {
			t.Fatal("failed to mutate EXPOSE 14100 to 14100/tcp")
		}
		if err := validateDockerfile(dockerfileWithTCP, "Dockerfile.hub", goVersion, service, func(string) bool { return true }); err != nil {
			t.Fatalf("validateDockerfile(EXPOSE /tcp): %v", err)
		}
	})
	migrations := []string{"001_init.sql", "002_shared_memory_ledger.sql", "003_snapshot_and_provenance.sql", "004_handoff_and_routines.sql", "005_priority_queue_and_aggregator.sql", "006_memory_tags.sql", "007_dream_observation.sql", "008_github_watches.sql", "009_self_evolve.sql", "010_runtime_settings.sql", "011_persona_affect.sql", "012_stickers.sql", "013_memory_candidates.sql", "014_owner_profiles.sql", "015_memory_search_tokens.sql", "016_memory_embeddings.sql"}
	migrationContents := make(map[string][]byte)
	for _, name := range migrations {
		migrationContents[name] = []byte("SELECT 1;\n")
	}
	if err := validateMigrations(document.Services["postgres"].Volumes, migrations, migrationContents); err != nil {
		t.Fatalf("unmodified migrations: %v", err)
	}
	for _, test := range []struct {
		name    string
		mutate  func(*composeDocument)
		check   func(composeDocument) error
		wantErr string
	}{
		{"non-loopback IP", func(d *composeDocument) { d.Services["model-hub"].Ports[0] = "0.0.0.0:14100:14100" }, func(d composeDocument) error { return validateComposeHardening(d, configExists) }, "loopback-bound"},
		{"bare published port", func(d *composeDocument) { d.Services["model-hub"].Ports[0] = "14100:14100" }, func(d composeDocument) error { return validateComposeHardening(d, configExists) }, "loopback-bound"},
		{"port without default", func(d *composeDocument) { d.Services["model-hub"].Ports[0] = "127.0.0.1:$HUB_PORT:14100" }, func(d composeDocument) error { return validateComposeHardening(d, configExists) }, "${VAR:-default}"},
		{"UDP port", func(d *composeDocument) {
			d.Services["postgres"].Ports[0] = "127.0.0.1:${POSTGRES_PORT:-5432}:5432/udp"
		}, func(d composeDocument) error { return validateComposeHardening(d, configExists) }, "bare TCP or /tcp"},
		{"missing postgres ports", func(d *composeDocument) {
			service := d.Services["postgres"]
			service.Ports = nil
			d.Services["postgres"] = service
		}, func(d composeDocument) error { return validateComposeHardening(d, configExists) }, "postgres ports"},
		{"writable root", func(d *composeDocument) {
			service := d.Services["model-hub"]
			service.ReadOnly = false
			d.Services["model-hub"] = service
		}, func(d composeDocument) error { return validateComposeHardening(d, configExists) }, "read-only root"},
		{"missing cap drop", func(d *composeDocument) {
			service := d.Services["model-hub"]
			service.CapDrop = nil
			d.Services["model-hub"] = service
		}, func(d composeDocument) error { return validateComposeHardening(d, configExists) }, "cap_drop ALL"},
		{"missing no new privileges", func(d *composeDocument) {
			service := d.Services["model-hub"]
			service.SecurityOpt = nil
			d.Services["model-hub"] = service
		}, func(d composeDocument) error { return validateComposeHardening(d, configExists) }, "no-new-privileges"},
		{"extra security option", func(d *composeDocument) {
			service := d.Services["model-hub"]
			service.SecurityOpt = []string{"no-new-privileges:true", "seccomp:unconfined"}
			d.Services["model-hub"] = service
		}, func(d composeDocument) error { return validateComposeHardening(d, configExists) }, "security_opt must contain only"},
		{"privileged", func(d *composeDocument) {
			service := d.Services["model-hub"]
			service.Privileged = true
			d.Services["model-hub"] = service
		}, func(d composeDocument) error { return validateComposeHardening(d, configExists) }, "privileged access"},
		{"network mode", func(d *composeDocument) {
			service := d.Services["model-hub"]
			service.NetworkMode = "${MODE-host}"
			d.Services["model-hub"] = service
		}, func(d composeDocument) error { return validateComposeHardening(d, configExists) }, "network_mode"},
		{"pid mode", func(d *composeDocument) {
			service := d.Services["model-hub"]
			service.PID = "${PID-host}"
			d.Services["model-hub"] = service
		}, func(d composeDocument) error { return validateComposeHardening(d, configExists) }, "pid is forbidden"},
		{"root user", func(d *composeDocument) {
			service := d.Services["model-hub"]
			service.User = "0:0"
			d.Services["model-hub"] = service
		}, func(d composeDocument) error { return validateComposeHardening(d, configExists) }, "65532:65532"},
		{"dangerous capability", func(d *composeDocument) {
			service := d.Services["model-hub"]
			service.CapAdd = []string{"NET_ADMIN"}
			d.Services["model-hub"] = service
		}, func(d composeDocument) error { return validateComposeHardening(d, configExists) }, "without added capabilities"},
		{"conflicting tmpfs options", func(d *composeDocument) {
			service := d.Services["model-hub"]
			service.Tmpfs = []string{"/tmp:rw,noexec,nosuid,exec,suid"}
			d.Services["model-hub"] = service
		}, func(d composeDocument) error { return validateComposeHardening(d, configExists) }, "tmpfs"},
		{"extra insecure tmpfs mount", func(d *composeDocument) {
			service := d.Services["model-hub"]
			service.Tmpfs = append(service.Tmpfs, "/scratch:rw,exec,suid,dev")
			d.Services["model-hub"] = service
		}, func(d composeDocument) error { return validateComposeHardening(d, configExists) }, "disallowed or malformed option"},
		{"duplicate tmpfs destination", func(d *composeDocument) {
			service := d.Services["model-hub"]
			service.Tmpfs = append(service.Tmpfs, "/tmp:rw,noexec,nosuid")
			d.Services["model-hub"] = service
		}, func(d composeDocument) error { return validateComposeHardening(d, configExists) }, "duplicates destination"},
		{"aliased duplicate tmpfs destination", func(d *composeDocument) {
			service := d.Services["model-hub"]
			service.Tmpfs = append(service.Tmpfs, "/tmp/:rw,noexec,nosuid")
			d.Services["model-hub"] = service
		}, func(d composeDocument) error { return validateComposeHardening(d, configExists) }, "duplicates destination"},
		{"relative tmpfs destination", func(d *composeDocument) {
			service := d.Services["model-hub"]
			service.Tmpfs = append(service.Tmpfs, "scratch:rw,noexec,nosuid")
			d.Services["model-hub"] = service
		}, func(d composeDocument) error { return validateComposeHardening(d, configExists) }, "absolute container path"},
		{"writable config mount", func(d *composeDocument) {
			service := d.Services["model-hub"]
			service.Volumes[0] = "${HUB_CONFIG_FILE:-./config/hub.example.json}:/etc/framework/config.json:rw"
			d.Services["model-hub"] = service
		}, func(d composeDocument) error { return validateComposeHardening(d, configExists) }, "exact required mounts"},
		{"missing required mount", func(d *composeDocument) {
			service := d.Services["model-hub"]
			service.Volumes = nil
			d.Services["model-hub"] = service
		}, func(d composeDocument) error { return validateComposeHardening(d, configExists) }, "exact required mounts"},
		{"undeclared named volume", func(d *composeDocument) { d.Volumes["postgres_data"] = false }, func(d composeDocument) error { return validateComposeHardening(d, configExists) }, "undeclared named volume"},
		{"unmounted file secret", func(d *composeDocument) {
			service := d.Services["model-hub"]
			service.Environment["HUB_CLUSTER_TOKEN_FILE"] = "/run/secrets/postgres_password"
			d.Services["model-hub"] = service
		}, func(d composeDocument) error { return validateComposeHardening(d, configExists) }, "must reference mounted secret"},
		{"deleted secret environment key", func(d *composeDocument) {
			service := d.Services["model-hub"]
			delete(service.Environment, "HUB_CLUSTER_TOKEN_FILE")
			d.Services["model-hub"] = service
		}, func(d composeDocument) error { return validateComposeHardening(d, configExists) }, "HUB_CLUSTER_TOKEN_FILE"},
		{"swapped mounted secret", func(d *composeDocument) {
			service := d.Services["model-hub"]
			service.Environment["HUB_CLUSTER_TOKEN_FILE"] = "/run/secrets/hub_client_token"
			d.Services["model-hub"] = service
		}, func(d composeDocument) error { return validateComposeHardening(d, configExists) }, "must reference mounted secret"},
		{"undeclared top-level secret", func(d *composeDocument) {
			service := d.Services["model-hub"]
			service.Secrets = append(service.Secrets, "missing")
			d.Services["model-hub"] = service
		}, func(d composeDocument) error { return validateComposeHardening(d, configExists) }, "model-hub secrets"},
		{"missing assistant memory setting", func(d *composeDocument) {
			service := d.Services["assistantctl"]
			delete(service.Environment, "ASSISTANT_MEMORY_DIR")
			d.Services["assistantctl"] = service
		}, func(d composeDocument) error { return validateComposeProfiles(d, source) }, "ASSISTANT_MEMORY_DIR"},
		{"wrong assistant memory directory", func(d *composeDocument) {
			service := d.Services["assistantctl"]
			service.Environment["ASSISTANT_MEMORY_DIR"] = "/tmp"
			d.Services["assistantctl"] = service
		}, func(d composeDocument) error { return validateComposeProfiles(d, source) }, "must match assistant_state destination"},
		{"wrong postgres healthcheck", func(d *composeDocument) {
			service := d.Services["postgres"]
			service.Healthcheck["test"] = []string{"CMD", "true"}
			d.Services["postgres"] = service
		}, func(d composeDocument) error { return validateComposeProfiles(d, source) }, "healthcheck.test"},
		{"disabled postgres healthcheck", func(d *composeDocument) {
			service := d.Services["postgres"]
			service.Healthcheck["disable"] = "true"
			d.Services["postgres"] = service
		}, func(d composeDocument) error { return validateComposeProfiles(d, source) }, "must not be disabled"},
		{"bad Dockerfile directory", func(d *composeDocument) {
			service := d.Services["model-hub"]
			service.Build.Dockerfile = "missing/Dockerfile.hub"
			d.Services["model-hub"] = service
		}, func(d composeDocument) error {
			return validateComposeDockerfileBindings(d, []string{"Dockerfile.assistant", "Dockerfile.ctl", "Dockerfile.edge", "Dockerfile.hub"})
		}, "build.dockerfile"},
		{"traversal Dockerfile path", func(d *composeDocument) {
			service := d.Services["model-hub"]
			service.Build.Dockerfile = "missing/../deploy/Dockerfile.hub"
			d.Services["model-hub"] = service
		}, func(d composeDocument) error {
			return validateComposeDockerfileBindings(d, []string{"Dockerfile.assistant", "Dockerfile.ctl", "Dockerfile.edge", "Dockerfile.hub"})
		}, "build.dockerfile"},
	} {
		t.Run(test.name, func(t *testing.T) {
			mutated := cloneCompose(document)
			test.mutate(&mutated)
			if err := test.check(mutated); err == nil || !strings.Contains(err.Error(), test.wantErr) {
				t.Fatalf("error = %v, want substring %q", err, test.wantErr)
			}
		})
	}

	missing := cloneStringMap(environment)
	delete(missing, "HUB_PORT")
	mismatched := cloneStringMap(environment)
	mismatched["HUB_PORT"] = "9999"
	for _, test := range []struct {
		name    string
		values  map[string]string
		wantErr string
	}{{"missing env var", missing, "HUB_PORT"}, {"mismatched env default", mismatched, "does not match env.example"}} {
		t.Run(test.name, func(t *testing.T) {
			if err := validateComposeEnv(content, document, test.values); err == nil || !strings.Contains(err.Error(), test.wantErr) {
				t.Fatalf("error = %v, want substring %q", err, test.wantErr)
			}
		})
	}
	t.Run("duplicate YAML key", func(t *testing.T) {
		mutated := strings.Replace(content, "    read_only: true", "    read_only: true\n    read_only: true", 1)
		if _, err := parseComposeYAML(mutated); err == nil || !strings.Contains(err.Error(), "duplicate key") {
			t.Fatalf("error = %v, want duplicate key", err)
		}
	})
	t.Run("top-level volume options", func(t *testing.T) {
		mutated := strings.Replace(content, "  postgres_data:", "  postgres_data:\n    external: true", 1)
		if mutated == content {
			t.Fatal("failed to mutate postgres_data volume definition")
		}
		if _, err := parseComposeYAML(mutated); err == nil || !strings.Contains(err.Error(), "must have an empty definition") {
			t.Fatalf("error = %v, want empty definition error", err)
		}
	})

	wrongGoVersion := differentGoVersion(goVersion)
	for _, test := range []struct{ name, content, version, wantErr string }{
		{"wrong Go version", dockerfile, wrongGoVersion, "incorrect builder or final FROM"},
		{"missing CGO disabled", strings.Replace(dockerfile, "CGO_ENABLED=0 ", "", 1), goVersion, "invalid static build"},
		{"re-enabled CGO", strings.Replace(dockerfile, "CGO_ENABLED=0 ", "CGO_ENABLED=0 CGO_ENABLED=1 ", 1), goVersion, "invalid static build"},
		{"overridden trimpath", strings.Replace(dockerfile, "-trimpath", "-trimpath -trimpath=false", 1), goVersion, "invalid static build"},
		{"substring build target", strings.Replace(dockerfile, "./cmd/model-hub", "./cmd/model-hub-other", 1), goVersion, "invalid static build"},
		{"missing non-root user", strings.Replace(dockerfile, "USER 65532:65532", "USER 0:0", 1), goVersion, "invalid USER"},
		{"lowercase trailing root user", strings.Replace(dockerfile, "USER 65532:65532", "USER 65532:65532\nuser 0:0", 1), goVersion, "invalid USER"},
		{"non-distroless final", strings.Replace(dockerfile, "gcr.io/distroless/static-debian12:nonroot", "docker.io/library/alpine:3", 1), goVersion, "incorrect builder or final FROM"},
		{"baked deploy config", strings.Replace(dockerfile, "COPY --from=builder /src/spec /usr/share/framework/spec", "COPY deploy/config /etc/framework", 1), goVersion, "unexpected runtime COPY/ADD"},
		{"mismatched exposed port", strings.Replace(dockerfile, "EXPOSE 14100", "EXPOSE 9999", 1), goVersion, "EXPOSE"},
	} {
		t.Run(test.name, func(t *testing.T) {
			if err := validateDockerfile(test.content, "Dockerfile.hub", test.version, service, func(string) bool { return true }); err == nil || !strings.Contains(err.Error(), test.wantErr) {
				t.Fatalf("error = %v, want substring %q", err, test.wantErr)
			}
		})
	}
	for _, test := range []struct {
		name    string
		names   []string
		content string
		wantErr string
	}{
		{"migration gap", []string{"001_init.sql", "003_snapshot_and_provenance.sql"}, "SELECT 1;\n", "gap"},
		{"duplicate migration prefix", []string{"001_init.sql", "002_a.sql", "002_b.sql"}, "SELECT 1;\n", "duplicate numeric prefix"},
		{"whitespace-only migration", []string{"001_init.sql"}, "   \n\t\n", "non-empty UTF-8 SQL"},
	} {
		t.Run(test.name, func(t *testing.T) {
			contents := make(map[string][]byte)
			for _, migration := range test.names {
				contents[migration] = []byte(test.content)
			}
			if err := validateMigrations(document.Services["postgres"].Volumes, test.names, contents); err == nil || !strings.Contains(err.Error(), test.wantErr) {
				t.Fatalf("error = %v, want substring %q", err, test.wantErr)
			}
		})
	}
}

func cloneStringMap[K comparable, V any](source map[K]V) map[K]V {
	clone := make(map[K]V, len(source))
	for key, value := range source {
		clone[key] = value
	}
	return clone
}

func cloneCompose(source composeDocument) composeDocument {
	clone := composeDocument{Services: make(map[string]composeService), Secrets: cloneStringMap(source.Secrets), Volumes: cloneStringMap(source.Volumes)}
	for name, original := range source.Services {
		service := original
		service.Profiles = slices.Clone(original.Profiles)
		service.DependsOn = cloneStringMap(original.DependsOn)
		service.CapDrop = slices.Clone(original.CapDrop)
		service.CapAdd = slices.Clone(original.CapAdd)
		service.SecurityOpt = slices.Clone(original.SecurityOpt)
		service.Tmpfs = slices.Clone(original.Tmpfs)
		service.Command = slices.Clone(original.Command)
		service.Ports = slices.Clone(original.Ports)
		service.Environment = cloneStringMap(original.Environment)
		service.Volumes = slices.Clone(original.Volumes)
		service.Secrets = slices.Clone(original.Secrets)
		if original.Healthcheck != nil {
			hc := make(map[string]any, len(original.Healthcheck))
			for key, value := range original.Healthcheck {
				if list, ok := value.([]string); ok {
					hc[key] = slices.Clone(list)
				} else {
					hc[key] = value
				}
			}
			service.Healthcheck = hc
		}
		clone.Services[name] = service
	}
	return clone
}
