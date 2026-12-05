#!/usr/bin/env bash
# Export ONLY the framework/ subtree onto a clean publish branch (stripping
# everything outside framework/) and prepare a clean patch for an external
# public repository.
#
# SAFE DEFAULTS:
#   - Runs in DRY-RUN mode unless --apply is explicitly passed.
#   - Runs the caller's scripts/check-publish.sh before previewing or applying an export.
#   - Updates only the local repository; prints the remote push command for review.
#
# Usage:
#   ./framework/scripts/publish-sync.sh [--apply] [--branch publish] [--message "..."] [--patch-dir /tmp/publish-patches]

set -euo pipefail
export GIT_NO_REPLACE_OBJECTS=1

APPLY=0
PUBLISH_BRANCH="publish"
COMMIT_MESSAGE=""
PATCH_DIR=""

while [ "$#" -gt 0 ]; do
  case "$1" in
    --apply)
      APPLY=1
      shift
      ;;
    --branch)
      PUBLISH_BRANCH="${2?--branch requires a value}"
      shift 2
      ;;
    --message)
      COMMIT_MESSAGE="${2:?--message requires a value}"
      shift 2
      ;;
    --patch-dir)
      PATCH_DIR="${2:?--patch-dir requires a value}"
      shift 2
      ;;
    -h|--help)
      sed -n '2,14p' "$0"
      exit 0
      ;;
    *)
      echo "ERROR: unknown argument: $1" >&2
      exit 2
      ;;
  esac
done

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
FRAMEWORK_DIR="$(cd "${SCRIPT_DIR}/.." && pwd)"
REPO_ROOT="$(cd "${FRAMEWORK_DIR}" && git rev-parse --show-toplevel)"

if [[ -z "${PUBLISH_BRANCH}" || "${PUBLISH_BRANCH}" == HEAD ||
      "${PUBLISH_BRANCH}" == -* || "${PUBLISH_BRANCH}" == refs/* ]] ||
   ! git -C "${REPO_ROOT}" check-ref-format --branch "${PUBLISH_BRANCH}" >/dev/null 2>&1 ||
   ! git check-ref-format "refs/heads/${PUBLISH_BRANCH}"; then
  echo "ERROR: invalid publish branch: '${PUBLISH_BRANCH}'" >&2
  exit 2
fi

TARGET_REF="refs/heads/${PUBLISH_BRANCH}"
if git -C "${REPO_ROOT}" symbolic-ref --quiet "${TARGET_REF}" >/dev/null 2>&1; then
  echo "ERROR: publish branch is a symbolic ref: ${TARGET_REF}" >&2
  exit 1
fi
WORKTREES="$(git -C "${REPO_ROOT}" worktree list --porcelain)"
if grep -Fxq "branch ${TARGET_REF}" <<< "${WORKTREES}"; then
  echo "ERROR: publish branch is checked out in a worktree: ${TARGET_REF}" >&2
  exit 1
fi

EXPECTED_OLD_REF=""
PARENT_REF=""
if PARENT_REF="$(git -C "${REPO_ROOT}" rev-parse --verify --quiet "${TARGET_REF}")"; then
  EXPECTED_OLD_REF="${PARENT_REF}"
fi

echo "[1/4] Inspecting git state for framework/ subtree..."
SOURCE_COMMIT="$(git -C "${REPO_ROOT}" rev-parse --verify HEAD)"
if [ -n "${PARENT_REF}" ]; then
  if [ "$(git -C "${REPO_ROOT}" rev-parse --is-shallow-repository)" != false ]; then
    echo "ERROR: cannot verify existing publish branch lineage in a shallow repository: ${TARGET_REF}" >&2
    exit 1
  fi
  merge_base_status=0
  git -C "${REPO_ROOT}" merge-base "${PARENT_REF}" "${SOURCE_COMMIT}" >/dev/null || merge_base_status=$?
  if [ "${merge_base_status}" -ne 1 ]; then
    echo "ERROR: cannot establish publish history disjoint from HEAD: ${TARGET_REF}" >&2
    exit 1
  fi
  MERGES="$(git -C "${REPO_ROOT}" rev-list --merges "${PARENT_REF}")"
  if [ -n "${MERGES}" ] ||
     ! git -C "${REPO_ROOT}" log --format='%H %(trailers:key=Publish-Subtree,valueonly,separator=%x2C)' "${PARENT_REF}" |
       awk 'NF != 2 || $2 != "framework" { invalid = 1 } END { exit (invalid || NR == 0) }'; then
    echo "ERROR: publish branch does not have linear framework export lineage: ${TARGET_REF}" >&2
    exit 1
  fi
fi

if ! TREE_SHA="$(git -C "${REPO_ROOT}" rev-parse --verify "${SOURCE_COMMIT}:framework" 2>/dev/null)" ||
   [ "$(git -C "${REPO_ROOT}" cat-file -t "${TREE_SHA}")" != tree ]; then
  echo "ERROR: HEAD:framework is missing or is not a tree." >&2
  exit 1
fi
SOURCE_SHA="$(git -C "${REPO_ROOT}" rev-parse --short "${SOURCE_COMMIT}")"
DIRTY_FRAMEWORK="$(git -C "${REPO_ROOT}" status --porcelain --untracked-files=all -- framework/)"

if [ -n "${DIRTY_FRAMEWORK}" ]; then
  if [ "${APPLY}" -eq 1 ]; then
    echo "ERROR: framework/ has uncommitted changes. Commit your changes first before --apply." >&2
    echo "${DIRTY_FRAMEWORK}" >&2
    exit 1
  else
    echo "NOTE: framework/ has uncommitted local changes (dry-run inspects committed HEAD:framework)."
  fi
fi

if [ "${APPLY}" -eq 1 ]; then
  if ! SIGN_NAME="$(git -C "${REPO_ROOT}" config user.name)" ||
     ! SIGN_EMAIL="$(git -C "${REPO_ROOT}" config user.email)" ||
     [[ ! "${SIGN_NAME}" =~ [^[:space:]] || ! "${SIGN_EMAIL}" =~ [^[:space:]] ]]; then
    echo "ERROR: configure non-empty git user.name and user.email before --apply." >&2
    exit 1
  fi
fi

echo "[2/4] Running mandatory leakage and schema gate on committed HEAD:framework..."
if ! command -v tar >/dev/null 2>&1; then
  echo "ERROR: tar is required to extract the committed framework snapshot." >&2
  exit 1
fi
STAGE_DIR="$(mktemp -d)"
PATCH_TMP=""
trap 'if [ -n "${PATCH_TMP}" ]; then rm -f -- "${PATCH_TMP}"; fi; rm -rf -- "${STAGE_DIR}"' EXIT
git -C "${REPO_ROOT}" archive --format=tar "${TREE_SHA}" | tar -xf - -C "${STAGE_DIR}"
# An export-ignore attribute can omit blobs. The gate only scans regular files.
git -C "${REPO_ROOT}" ls-tree -rz "${TREE_SHA}" |
  while IFS= read -r -d '' entry; do
    path="${entry#*$'\t'}"
    case "${entry%% *}" in
      100644|100755)
        if [ -f "${STAGE_DIR}/${path}" ]; then
          continue
        fi
        ;;
    esac
    echo "ERROR: committed path cannot be scanned as an archived regular file: ${path}" >&2
    exit 1
  done
# Compare names as well as bytes so case-insensitive filesystems fail closed.
quote_paths() {
  while IFS= read -r -d '' path; do
    printf '%q\n' "${path#./}"
  done | LC_ALL=C sort
}
EXPECTED_PATHS="$(git -C "${REPO_ROOT}" ls-tree -rz --name-only "${TREE_SHA}" | quote_paths)"
ARCHIVED_PATHS="$(cd "${STAGE_DIR}" && find . -type f -print0 | quote_paths)"
if [ "${ARCHIVED_PATHS}" != "${EXPECTED_PATHS}" ]; then
  echo "ERROR: archived framework paths differ from the committed tree." >&2
  exit 1
fi
FILE_LIST="$(git -C "${REPO_ROOT}" -c core.quotePath=true ls-tree -r --name-only "${TREE_SHA}")"
EXPECTED_BLOBS="$(git -C "${REPO_ROOT}" ls-tree -r "${TREE_SHA}" | awk '{print $3}')"
GIT_DIR_PATH="$(git -C "${REPO_ROOT}" rev-parse --absolute-git-dir)"
hash_staged_files() {
  printf '%s\n' "${FILE_LIST}" |
    (cd "${STAGE_DIR}" && git --git-dir="${GIT_DIR_PATH}" hash-object --no-filters --stdin-paths)
}
ARCHIVED_BLOBS="$(hash_staged_files)"
if [ "${ARCHIVED_BLOBS}" != "${EXPECTED_BLOBS}" ]; then
  # Archive honors attributes such as eol. Restore any transformed blob exactly.
  IFS=$'\n' read -r -d '' -a archived_hashes <<< "${ARCHIVED_BLOBS}" || true
  index=0
  git -C "${REPO_ROOT}" ls-tree -rz "${TREE_SHA}" |
    while IFS= read -r -d '' entry; do
      header="${entry%%$'\t'*}"
      blob="${header##* }"
      if [ "${archived_hashes[index]}" != "${blob}" ]; then
        git -C "${REPO_ROOT}" cat-file blob "${blob}" > "${STAGE_DIR}/${entry#*$'\t'}"
      fi
      index=$((index + 1))
    done
  if [ "$(hash_staged_files)" != "${EXPECTED_BLOBS}" ]; then
    echo "ERROR: archived framework files differ from the committed tree." >&2
    exit 1
  fi
fi
# Keep the candidate data separate from the caller's trusted checker.
"${SCRIPT_DIR}/check-publish.sh" "${STAGE_DIR}"

FILE_COUNT="$(printf '%s\n' "${FILE_LIST}" | sed '/^$/d' | wc -l | tr -d ' ')"

# Step 3: Double-check the exported tree itself contains no disallowed CI workflows or private paths
echo "[3/4] Verifying exported tree ${TREE_SHA} (${FILE_COUNT} files)..."
if printf '%s\n' "${FILE_LIST}" | grep -E '(^|/)\.github/workflows/' | grep -vqE '(^|/)\.github/workflows/ci\.yml$'; then
  echo "ERROR: exported tree contains disallowed .github/workflows/ file; aborting." >&2
  exit 1
fi

stage_patch() {
  local patch_stage patch_source
  local -a patches
  patch_stage="$(mktemp -d "${STAGE_DIR}/patches.XXXXXX")"
  # Git for Windows needs a native absolute path when MSYS skips conversion.
  patch_stage="$(cd -- "${patch_stage}" && { pwd -W 2>/dev/null || pwd -P; })"
  git -C "${REPO_ROOT}" format-patch --root -1 -o "${patch_stage}" "$1" -- >/dev/null
  patches=("${patch_stage}"/*)
  patch_source="${patches[0]}"
  if [ "${#patches[@]}" -ne 1 ] || [ ! -f "${patch_source}" ]; then
    echo "ERROR: expected one staged patch." >&2
    exit 1
  fi
  PATCH_DEST="${PATCH_DIR}/${patch_source##*/}"
  if [ -e "${PATCH_DEST}" ] || [ -L "${PATCH_DEST}" ]; then
    if [ "$2" = retry ]; then
      if [ ! -L "${PATCH_DEST}" ] && [ -f "${PATCH_DEST}" ] &&
         cmp -s -- "${patch_source}" "${PATCH_DEST}"; then
        echo "Patch already exists: ${PATCH_DEST}"
        return
      fi
      echo "ERROR: patch recovery conflict at ${PATCH_DEST}: expected a regular, non-symlink file with matching bytes." >&2
      exit 1
    fi
    echo "ERROR: patch already exists: ${PATCH_DEST}" >&2
    exit 1
  fi
  mkdir -p -- "${PATCH_DIR}"
  PATCH_TMP="$(mktemp "${PATCH_DIR}/.publish-patch.XXXXXX")"
  cp -- "${patch_source}" "${PATCH_TMP}"
}

deliver_patch() {
  local link_error
  if ! link_error="$(LC_ALL=C ln -T -- "${PATCH_TMP}" "${PATCH_DEST}" 2>&1)"; then
    case "${link_error}" in
      *"Function not implemented"|*"Operation not supported")
        # Some mv implementations emulate no-clobber with a racy existence check.
        # Use a native rename that rejects an existing destination.
        python3 -I - "${PATCH_TMP}" "${PATCH_DEST}" <<'PY' || return 1
import ctypes
import os
import sys

source, dest = sys.argv[1:]
if os.name == "nt":
    os.rename(source, dest)
else:
    libc = ctypes.CDLL(None, use_errno=True)
    if sys.platform == "linux" and hasattr(libc, "renameat2"):
        rename_noreplace = 1
        directory = os.open(".", os.O_RDONLY)
        try:
            result = libc.renameat2(
                directory, os.fsencode(source), directory, os.fsencode(dest), rename_noreplace
            )
        finally:
            os.close(directory)
    elif sys.platform == "darwin":
        rename_excl = 4
        result = libc.renamex_np(os.fsencode(source), os.fsencode(dest), rename_excl)
    else:
        sys.exit("Atomic no-clobber rename unavailable")
    if result != 0:
        raise OSError(ctypes.get_errno(), "Atomic no-clobber rename failed", dest)
PY
        ;;
      *)
        printf '%s\n' "${link_error}" >&2
        return 1
        ;;
    esac
  fi
  rm -f -- "${PATCH_TMP}" || return 1
  PATCH_TMP=""
  echo "Generated patch in ${PATCH_DIR}"
}

if [ -n "${PARENT_REF}" ]; then
  PARENT_TREE="$(git -C "${REPO_ROOT}" rev-parse "${PARENT_REF}^{tree}")"
  if [ "${PARENT_TREE}" = "${TREE_SHA}" ]; then
    echo "No changes to publish: branch '${PUBLISH_BRANCH}' already matches tree ${TREE_SHA}."
    if [ "${APPLY}" -eq 1 ] && [ -n "${PATCH_DIR}" ]; then
      stage_patch "${PARENT_REF}" retry
      if [ -n "${PATCH_TMP}" ]; then
        deliver_patch
      fi
    fi
    exit 0
  fi
fi

if [ -z "${COMMIT_MESSAGE}" ]; then
  COMMIT_MESSAGE="chore(publish): export framework snapshot ${SOURCE_SHA}"
fi

# Step 4: Dry-run summary OR apply commit onto clean publish branch
if [ "${APPLY}" -eq 0 ]; then
  echo "[4/4] DRY-RUN ONLY (no branches or refs modified)."
  echo "  Source repo root : ${REPO_ROOT}"
  echo "  Source HEAD      : ${SOURCE_SHA}"
  echo "  Exported tree    : ${TREE_SHA} (${FILE_COUNT} files, framework/ subtree ONLY)"
  echo "  Target branch    : ${PUBLISH_BRANCH} (parent: ${PARENT_REF:-<new orphan root>})"
  echo "  Commit message   : ${COMMIT_MESSAGE}"
  echo ""
  echo "To create/update '${PUBLISH_BRANCH}' locally, re-run with:"
  printf '  %q --apply --branch %q\n' "$0" "${PUBLISH_BRANCH}"
  exit 0
fi

echo "[4/4] Writing clean subtree commit onto branch '${PUBLISH_BRANCH}'..."
FULL_MSG="${COMMIT_MESSAGE}

Publish-Subtree: framework
Signed-off-by: ${SIGN_NAME} <${SIGN_EMAIL}>"

if [ -n "${PARENT_REF}" ]; then
  NEW_COMMIT="$(printf '%s\n' "${FULL_MSG}" | git -C "${REPO_ROOT}" commit-tree "${TREE_SHA}" -p "${PARENT_REF}")"
else
  NEW_COMMIT="$(printf '%s\n' "${FULL_MSG}" | git -C "${REPO_ROOT}" commit-tree "${TREE_SHA}")"
fi

if [ -n "${PATCH_DIR}" ]; then
  stage_patch "${NEW_COMMIT}" new
fi

COMMON_DIR="$(git -C "${REPO_ROOT}" rev-parse --path-format=absolute --git-common-dir)"
# ls-remote expands insteadOf only. Check both kinds of rewrite before pushing.
if [ "$(git -C "${REPO_ROOT}" ls-remote --get-url -- "${COMMON_DIR}")" != "${COMMON_DIR}" ] ||
   ! { git -C "${REPO_ROOT}" config --null --get-regexp '^url\..*\.(insteadof|pushinsteadof)$' ||
       [ "$?" -eq 1 ]; } |
     while IFS= read -r -d '' entry; do
       prefix="${entry#*$'\n'}"
       if [[ "${entry}" != *$'\n'* || "${COMMON_DIR}" == "${prefix}"* ]]; then
         exit 1
       fi
     done; then
  echo "ERROR: cannot verify local push destination against Git URL rewrites: ${COMMON_DIR}" >&2
  exit 1
fi

# The local transport starts receive-pack with its own configuration.
if ! PUSH_RESULT="$(git -C "${REPO_ROOT}" -c protocol.allow=never -c protocol.file.allow=always \
  push --atomic --no-verify --porcelain \
  --receive-pack='git -c receive.denyCurrentBranch=refuse -c core.hooksPath=/dev/null receive-pack' \
  --no-follow-tags --recurse-submodules=no \
  --force-with-lease="${TARGET_REF}:${EXPECTED_OLD_REF}" "${COMMON_DIR}" "${NEW_COMMIT}:${TARGET_REF}")"; then
  printf '%s\n' "${PUSH_RESULT}" >&2
  exit 1
fi
# Git skips the lease for an already up-to-date ref.
if grep -q $'^=\t' <<< "${PUSH_RESULT}"; then
  echo "ERROR: publish ref already updated by another publisher: ${TARGET_REF}" >&2
  exit 1
fi
if [ -n "${PATCH_DIR}" ]; then
  if ! deliver_patch; then
    echo "ERROR: ${TARGET_REF} was updated, but could not write patch: ${PATCH_DEST}" >&2
    exit 1
  fi
fi
echo "Updated refs/heads/${PUBLISH_BRANCH} -> ${NEW_COMMIT}"

echo ""
echo "Next steps (manual review required before pushing to a public remote):"
printf '  git show --stat %q\n' "${PUBLISH_BRANCH}"
printf '  git push <public-remote> %q\n' "${PUBLISH_BRANCH}:main"
