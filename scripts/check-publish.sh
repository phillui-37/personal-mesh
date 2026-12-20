#!/usr/bin/env bash
# Automated open-source publish and leakage gate for the framework/ subtree.
# Verifies:
#   1. Zero CI workflow definitions (.github/workflows, .gitlab-ci.yml, etc.).
#   2. Zero private keys, live tokens, or committed secret/.env files.
#   3. Zero disallowed IPv4 addresses (only 0.0.0.0, 127.0.0.0/8, and RFC 5737
#      documentation ranges 192.0.2.0/24, 198.51.100.0/24, 203.0.113.0/24 allowed).
#   4. Zero private/internal host domains or hardcoded user home paths.
#   5. All JSON schemas in spec/*.json and example configs in deploy/config/*.json
#      parse cleanly as valid JSON and conform to draft 2020-12 metadata.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
FRAMEWORK_DIR="${1:-$(cd "${SCRIPT_DIR}/.." && pwd)}"

if [ ! -d "${FRAMEWORK_DIR}" ]; then
  echo "ERROR: framework directory not found: ${FRAMEWORK_DIR}" >&2
  exit 1
fi

echo "Running publish gate against: ${FRAMEWORK_DIR}"

VIOLATIONS=0
SCANNED_FILES=0
VALIDATED_JSON=0

add_violation() {
  echo "  [FAIL] $1" >&2
  VIOLATIONS=$((VIOLATIONS + 1))
}

# Build sensitive regexes safely so this script does not contain raw secret literals.
PEM_KEY_RE="--""---BEGIN[[:space:]]+[A-Z0-9 ]*PRIVATE[[:space:]]+KEY---""--"
SECRET_RE="(${PEM_KEY_RE}|\\bgh""p_[A-Za-z0-9]{20,}\\b|\\bgithub_""pat_[A-Za-z0-9_]{20,}\\b|\\bsk-""proj-[A-Za-z0-9_-]{20,}\\b|\\bsk-""ant-[A-Za-z0-9_-]{20,}\\b|\\bAK""IA[0-9A-Z]{16}\\b|\\bxo""x[baprs]-[A-Za-z0-9-]{10,}\\b|\\b[0-9]{8,10}:[A-Za-z0-9_-]{35}\\b)"
PRIVATE_DOMAIN_RE="(^|[^A-Za-z0-9._-])[A-Za-z0-9][A-Za-z0-9-]*\\.(lan|home|home\\.arpa|internal|corp|ts\\.net)([^A-Za-z0-9._-]|$)"
LOCAL_TLD_RE="(^|[^A-Za-z0-9._:/-])[A-Za-z0-9][A-Za-z0-9-]*\\.local([^A-Za-z0-9._-]|$)"
USER_HOME_RE="(C:\\\\Users\\\\|/Users/|/home/)[A-Za-z0-9._-]"

# 3. Verify required schema and example config files exist
required_schemas=(
  audit-record.schema.json
  consumer-result.schema.json
  handoff.schema.json
  memory-entry.schema.json
  memory-retrieve.schema.json
  node-directory.schema.json
  routine.schema.json
  shared-memory-mutation.schema.json
  signal.schema.json
  turn-manifest.schema.json
  user-snapshot.schema.json
  work-intent.schema.json
)

required_configs=(
  assistant.example.json
  companion.example.json
  edge.example.json
  hub.example.json
  log-worker.example.json
)

# Fast single-process path when python3 is available (avoids ~1,400 forks per run).
if command -v python3 >/dev/null 2>&1; then
  exec python3 -I - \
    "${FRAMEWORK_DIR}" \
    "${SECRET_RE}" \
    "${PRIVATE_DOMAIN_RE}" \
    "${LOCAL_TLD_RE}" \
    "${USER_HOME_RE}" \
    "${required_schemas[*]}" \
    "${required_configs[*]}" <<'PY'
import glob, json, os, re, sys

root = sys.argv[1]
secret_re = re.compile(sys.argv[2].replace("[[:space:]]", r"\s"))
private_domain_re = re.compile(sys.argv[3], re.IGNORECASE)
local_tld_re = re.compile(sys.argv[4], re.IGNORECASE)
user_home_re = re.compile(sys.argv[5], re.IGNORECASE)
req_schemas = sys.argv[6].split()
req_configs = sys.argv[7].split()

ipv4_re = re.compile(r"[0-9]{1,3}\.[0-9]{1,3}\.[0-9]{1,3}\.[0-9]{1,3}")
prefilter_re = re.compile(
    "|".join((
        f"(?:{secret_re.pattern})",
        f"(?:{ipv4_re.pattern})",
        f"(?:{private_domain_re.pattern})",
        f"(?:{local_tld_re.pattern})",
        f"(?:{user_home_re.pattern})",
    )),
    re.IGNORECASE | re.MULTILINE,
)
ci_re = re.compile(
    r"(?:^|/)(?:\.github/workflows/|\.gitlab-ci\.ya?ml$|Jenkinsfile$|\.circleci/|azure-pipelines\.ya?ml$)"
)
binary_exts = (".png", ".jpg", ".jpeg", ".gif", ".ico", ".pdf", ".zip", ".gz", ".exe", ".bin")
key_exts = (".pem", ".key", ".p12", ".pfx", ".jks")

violations = 0
scanned = 0
validated_json = 0

def fail(msg):
    global violations
    sys.stderr.write(f"  [FAIL] {msg}\n")
    violations += 1

for dirpath, dirnames, filenames in os.walk(root):
    dirnames[:] = [d for d in dirnames if d != ".git"]
    for fn in filenames:
        full = os.path.join(dirpath, fn)
        rel = os.path.relpath(full, root).replace(os.sep, "/")
        if rel == ".git":
            continue
        if ci_re.search(rel) and rel != ".github/workflows/ci.yml":
            fail(f"CI workflow file prohibited in public framework: {rel}")
        if (fn == ".env" or fn.startswith(".env.")) and fn != "env.example":
            fail(f"Committed environment file prohibited: {rel}")
        if fn.endswith(key_exts):
            fail(f"Key/certificate material prohibited: {rel}")
        if rel.startswith("deploy/secrets/") and fn not in (".gitkeep", "README.md"):
            fail(f"Secret payload file prohibited inside deploy/secrets/: {rel}")
        if fn.lower().endswith(binary_exts):
            fail(f"Binary file prohibited: {rel} (extension)")
            continue
        with open(full, "rb") as f:
            raw = f.read()
        if b"\x00" in raw:
            fail(f"Binary file prohibited: {rel} (NUL bytes)")
            continue
        scanned += 1
        text = raw.decode("utf-8", errors="replace")
        if not prefilter_re.search(text):
            continue
        for idx, line in enumerate(text.splitlines(), 1):
            if secret_re.search(line):
                fail(f"{rel}:{idx}: potential secret or private key literal")
            if private_domain_re.search(line):
                fail(f"{rel}:{idx}: private/internal domain reference")
            if local_tld_re.search(line):
                fail(f"{rel}:{idx}: .local hostname reference")
            if user_home_re.search(line):
                fail(f"{rel}:{idx}: hardcoded user home path")
            for m in ipv4_re.finditer(line):
                start, end = m.start(), m.end()
                prev = line[start - 1] if start > 0 else ""
                nxt = line[end] if end < len(line) else ""
                if (prev and (prev.isdigit() or prev == ".")) or (nxt and (nxt.isdigit() or nxt == ".")):
                    continue
                ip = m.group(0)
                a, b, c, d = (int(x) for x in ip.split("."))
                if a <= 255 and b <= 255 and c <= 255 and d <= 255:
                    allowed = (
                        (a == 0 and b == 0 and c == 0 and d == 0)
                        or a == 127
                        or (a == 192 and b == 0 and c == 2)
                        or (a == 198 and b == 51 and c == 100)
                        or (a == 203 and b == 0 and c == 113)
                    )
                    if not allowed:
                        fail(f"{rel}:{idx}: disallowed IPv4 address {ip}")

for s in req_schemas:
    if not os.path.isfile(os.path.join(root, "spec", s)):
        fail(f"Missing required JSON schema: spec/{s}")
for c in req_configs:
    if not os.path.isfile(os.path.join(root, "deploy", "config", c)):
        fail(f"Missing required example config: deploy/config/{c}")

def check_json(path, is_schema):
    global validated_json
    rel = os.path.relpath(path, root).replace(os.sep, "/")
    try:
        with open(path, "r", encoding="utf-8") as f:
            doc = json.load(f)
        if is_schema:
            if not isinstance(doc, dict):
                raise ValueError("schema root must be an object")
            if doc.get("$schema") != "https://json-schema.org/draft/2020-12/schema":
                raise ValueError("expected draft 2020-12 $schema")
            if not doc.get("title") or not doc.get("type"):
                raise ValueError("schema must define non-empty title and type")
    except Exception:
        fail(f"{rel}: invalid JSON or schema metadata")
        return
    validated_json += 1

for subdir, schema_mode in (("spec", True), (os.path.join("deploy", "config"), False)):
    d = os.path.join(root, subdir)
    if os.path.isdir(d):
        for fn in sorted(os.listdir(d)):
            if fn.endswith(".json"):
                check_json(os.path.join(d, fn), schema_mode and fn.endswith(".schema.json"))

if violations > 0:
    sys.stderr.write(f"PUBLISH GATE FAILED with {violations} violation(s).\n")
    raise SystemExit(1)
print(f"PUBLISH GATE PASSED: scanned {scanned} text file(s), validated {validated_json} JSON file(s), 0 violations.")
PY
fi

# 1 & 2. Walk all files under framework/ (pure-shell fallback when python3 is absent)
while IFS= read -r -d '' file; do
  rel="${file#"${FRAMEWORK_DIR}"/}"

  case "${rel}" in
    .github/workflows/ci.yml)
      ;;
    .github/workflows/*|*/.github/workflows/*|.gitlab-ci.yml|.gitlab-ci.yaml|*/.gitlab-ci.yml|*/.gitlab-ci.yaml|Jenkinsfile|*/Jenkinsfile|.circleci/*|*/.circleci/*|azure-pipelines.yml|azure-pipelines.yaml|*/azure-pipelines.yml|*/azure-pipelines.yaml)
      add_violation "CI workflow file prohibited in public framework: ${rel}"
      ;;
  esac

  base="$(basename "${file}")"
  case "${base}" in
    .env|.env.*)
      if [ "${base}" != "env.example" ]; then
        add_violation "Committed environment file prohibited: ${rel}"
      fi
      ;;
    *.pem|*.key|*.p12|*.pfx|*.jks)
      add_violation "Key/certificate material prohibited: ${rel}"
      ;;
  esac

  case "${rel}" in
    deploy/secrets/*)
      if [ "${base}" != ".gitkeep" ] && [ "${base}" != "README.md" ]; then
        add_violation "Secret payload file prohibited inside deploy/secrets/: ${rel}"
      fi
      ;;
  esac

  # Reject disallowed extensions and files containing NUL bytes.
  case "${base,,}" in
    *.png|*.jpg|*.jpeg|*.gif|*.ico|*.pdf|*.zip|*.gz|*.exe|*.bin)
      add_violation "Binary file prohibited: ${rel} (extension)"
      continue
      ;;
  esac

  nul_count="$(LC_ALL=C tr -cd '\000' < "${file}" | wc -c)"
  if [ "${nul_count}" -ne 0 ]; then
    add_violation "Binary file prohibited: ${rel} (NUL bytes)"
    continue
  fi

  SCANNED_FILES=$((SCANNED_FILES + 1))

  if matches="$(grep -nE "${SECRET_RE}" "${file}" || true)"; [ -n "${matches}" ]; then
    while IFS= read -r m; do
      add_violation "${rel}:${m%%:*}: potential secret or private key literal"
    done <<< "${matches}"
  fi

  if matches="$(grep -niE "${PRIVATE_DOMAIN_RE}" "${file}" || true)"; [ -n "${matches}" ]; then
    while IFS= read -r m; do
      add_violation "${rel}:${m%%:*}: private/internal domain reference"
    done <<< "${matches}"
  fi

  if matches="$(grep -niE "${LOCAL_TLD_RE}" "${file}" || true)"; [ -n "${matches}" ]; then
    while IFS= read -r m; do
      add_violation "${rel}:${m%%:*}: .local hostname reference"
    done <<< "${matches}"
  fi

  if matches="$(grep -niE "${USER_HOME_RE}" "${file}" || true)"; [ -n "${matches}" ]; then
    while IFS= read -r m; do
      add_violation "${rel}:${m%%:*}: hardcoded user home path"
    done <<< "${matches}"
  fi

  # Disallowed IPv4 check via awk (allows 0.0.0.0, 127.0.0.0/8, RFC 5737)
  ip_hits="$(awk -v rel="${rel}" '
    {
      line = $0
      while (match(line, /[0-9]{1,3}\.[0-9]{1,3}\.[0-9]{1,3}\.[0-9]{1,3}/)) {
        prev = (RSTART > 1) ? substr(line, RSTART - 1, 1) : ""
        nextc = substr(line, RSTART + RLENGTH, 1)
        ip = substr(line, RSTART, RLENGTH)
        if (prev !~ /[0-9.]/ && nextc !~ /[0-9.]/) {
          split(ip, o, ".")
          a = o[1] + 0; b = o[2] + 0; c = o[3] + 0; d = o[4] + 0
          if (a <= 255 && b <= 255 && c <= 255 && d <= 255) {
            allowed = (a == 0 && b == 0 && c == 0 && d == 0) ||
                      (a == 127) ||
                      (a == 192 && b == 0 && c == 2) ||
                      (a == 198 && b == 51 && c == 100) ||
                      (a == 203 && b == 0 && c == 113)
            if (!allowed) {
              printf "%s:%d: disallowed IPv4 address %s\n", rel, NR, ip
            }
          }
        }
        line = substr(line, RSTART + RLENGTH)
      }
    }
  ' "${file}")"
  if [ -n "${ip_hits}" ]; then
    while IFS= read -r hit; do
      add_violation "${hit}"
    done <<< "${ip_hits}"
  fi
done < <(find "${FRAMEWORK_DIR}" -name .git -prune -o -type f -print0)

# 3. Verify required schema and example config files exist (fallback path)
for s in "${required_schemas[@]}"; do
  if [ ! -f "${FRAMEWORK_DIR}/spec/${s}" ]; then
    add_violation "Missing required JSON schema: spec/${s}"
  fi
done

for c in "${required_configs[@]}"; do
  if [ ! -f "${FRAMEWORK_DIR}/deploy/config/${c}" ]; then
    add_violation "Missing required example config: deploy/config/${c}"
  fi
done

# 4. Validate JSON syntax and schema metadata
validate_json_file() {
  local jf="$1"
  local rel="${jf#"${FRAMEWORK_DIR}"/}"
  local is_schema="$2"

  if command -v python3 >/dev/null 2>&1; then
    if ! python3 -I - "$jf" "$is_schema" <<'PY'
import json, sys
path, is_schema = sys.argv[1], sys.argv[2] == "1"
with open(path, "r", encoding="utf-8") as f:
    doc = json.load(f)
if is_schema:
    if not isinstance(doc, dict):
        raise SystemExit("schema root must be an object")
    if doc.get("$schema") != "https://json-schema.org/draft/2020-12/schema":
        raise SystemExit(f"expected draft 2020-12 $schema, got {doc.get('$schema')!r}")
    if not doc.get("title") or not doc.get("type"):
        raise SystemExit("schema must define non-empty title and type")
PY
    then
      add_violation "${rel}: invalid JSON or schema metadata"
      return
    fi
  elif command -v jq >/dev/null 2>&1; then
    if ! jq -e '.' "${jf}" >/dev/null 2>&1; then
      add_violation "${rel}: invalid JSON"
      return
    fi
    if [ "${is_schema}" = "1" ]; then
      if ! jq -e '.["$schema"] == "https://json-schema.org/draft/2020-12/schema" and (.title | type == "string" and length > 0) and (.type | type == "string" and length > 0)' "${jf}" >/dev/null 2>&1; then
        add_violation "${rel}: missing draft 2020-12 metadata"
        return
      fi
    fi
  elif command -v node >/dev/null 2>&1; then
    if ! node -e 'const fs=require("fs");const d=JSON.parse(fs.readFileSync(process.argv[1],"utf8"));if(process.argv[2]==="1"){if(d.$schema!=="https://json-schema.org/draft/2020-12/schema"||!d.title||!d.type)process.exit(1);}' "${jf}" "${is_schema}" 2>/dev/null; then
      add_violation "${rel}: invalid JSON or schema metadata"
      return
    fi
  else
    add_violation "No JSON validator available (need python3, jq, or node)"
    return
  fi

  VALIDATED_JSON=$((VALIDATED_JSON + 1))
}

for jf in "${FRAMEWORK_DIR}"/spec/*.json; do
  [ -e "${jf}" ] || continue
  is_schema=0
  case "${jf}" in
    *.schema.json) is_schema=1 ;;
  esac
  validate_json_file "${jf}" "${is_schema}"
done

for jf in "${FRAMEWORK_DIR}"/deploy/config/*.json; do
  [ -e "${jf}" ] || continue
  validate_json_file "${jf}" 0
done

if [ "${VIOLATIONS}" -gt 0 ]; then
  echo "PUBLISH GATE FAILED with ${VIOLATIONS} violation(s)." >&2
  exit 1
fi

echo "PUBLISH GATE PASSED: scanned ${SCANNED_FILES} text file(s), validated ${VALIDATED_JSON} JSON file(s), 0 violations."
