package assistant

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"os"
	"slices"
	"strconv"
	"strings"
)

type personaVersion struct {
	Version int    `json:"version"`
	Content string `json:"content"`
}

type personaTemplate struct {
	LastVersion int              `json:"last_version"` // High-water mark survives individual version deletion.
	Versions    []personaVersion `json:"versions"`
}

func readPersonaTemplates(root *os.Root, file string) (map[string]personaTemplate, error) {
	catalog := make(map[string]personaTemplate)
	info, err := root.Lstat(file)
	if errors.Is(err, os.ErrNotExist) {
		return catalog, nil
	}
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() {
		return nil, errors.New("invalid persona template catalog")
	}
	f, err := root.Open(file)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	data, err := io.ReadAll(f)
	if err != nil {
		return nil, err
	}
	if err = json.Unmarshal(data, &catalog); err != nil {
		return nil, err
	}
	if catalog == nil {
		return nil, errors.New("invalid persona template catalog")
	}
	return catalog, nil
}

func (s *Server) handlePersonaTemplates(w http.ResponseWriter, r *http.Request) {
	s.personaMu.Lock()
	defer s.personaMu.Unlock()
	if !s.authorizePersonaOwner(w, r, s.personaOwnerID) {
		return
	}
	if s.personaPath == "" {
		writeJSON(w, 501, map[string]string{"error": ErrPersonaNotConfigured.Error()})
		return
	}
	fail := func(status int, msg string) { writeJSON(w, status, map[string]string{"error": msg}) }
	root, dir, base, err := resolvePersonaRoot(s.personaPath, true)
	if err != nil {
		fail(500, "cannot open persona directory")
		return
	}
	defer root.Close()
	file := base + ".templates.json"
	catalog, err := readPersonaTemplates(root, file)
	if err != nil {
		fail(500, "cannot read persona templates")
		return
	}
	name := r.PathValue("name")
	var req struct {
		Name           string  `json:"name"`
		Content        *string `json:"content"`
		ExpectedSHA256 string  `json:"expected_sha256"`
	}
	if r.Method == http.MethodPost || r.Method == http.MethodPut {
		body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 6*maxPersonaFileBytes+1024))
		if err != nil || json.Unmarshal(body, &req) != nil {
			fail(400, "invalid template payload")
			return
		}
	}
	creating := r.Method == http.MethodPost && name == ""
	if creating {
		name = strings.TrimSpace(req.Name)
		if name == "" || len(name) > 128 || strings.ContainsAny(name, "/\\") || name == "." || name == ".." {
			fail(400, "invalid template name")
			return
		}
	}
	if name == "" {
		writeJSON(w, 200, catalog)
		return
	}
	template, exists := catalog[name]
	if creating && exists {
		fail(409, "template already exists")
		return
	}
	if !creating && !exists {
		fail(404, "template not found")
		return
	}
	if r.Method == http.MethodGet || r.Method == http.MethodHead {
		writeJSON(w, 200, template)
		return
	}
	if raw := r.PathValue("version"); raw != "" {
		version, err := strconv.Atoi(raw)
		idx := slices.IndexFunc(template.Versions, func(v personaVersion) bool { return v.Version == version })
		if err != nil || idx < 0 {
			fail(404, "template version not found")
			return
		}
		if r.Method == http.MethodPost {
			s.savePersonaBase(w, template.Versions[idx].Content, req.ExpectedSHA256)
			return
		}
		template.Versions = slices.Delete(template.Versions, idx, idx+1)
		catalog[name] = template
	} else if r.Method == http.MethodDelete {
		delete(catalog, name)
	} else {
		if req.Content == nil {
			fail(400, "content is required")
			return
		}
		content, err := normalizePersona(*req.Content)
		if err != nil {
			fail(400, err.Error())
			return
		}
		template.LastVersion++
		template.Versions = append(template.Versions, personaVersion{template.LastVersion, content})
		catalog[name] = template
	}
	data, err := json.Marshal(catalog)
	if err != nil || writePrivatePersonaFile(root, dir, file, string(data)) != nil {
		fail(500, "cannot save persona templates")
		return
	}
	if r.Method == http.MethodDelete {
		w.WriteHeader(http.StatusNoContent)
		return
	}
	status := http.StatusOK
	if creating {
		status = http.StatusCreated
	}
	writeJSON(w, status, template)
}
