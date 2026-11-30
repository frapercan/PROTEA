#!/usr/bin/env bash
# Publish the documentation OF THE REVISION THIS TREE IS AT, and never leave
# the served build empty.
#
# WHY THIS EXISTS. On 2026-11-10 the API served revision 9f09e2c while
# /sphinx/ served a build from October 7th: a month of documentation, eight
# architecture decision records among it, that the public site did not show.
# Nothing was broken and nothing said anything, because the deploy path this
# machine actually uses (declare, move the tree, restart) has no docs step at
# all, and `scripts/deploy.sh`, which does build them, targets a different
# slot. So the rule is now a script: the docs ship with the revision, every
# time, and the build carries the revision it was made from so a skipped run
# is visible from outside.
#
# THE SERVED BUILD IS PROTECTED THE WAY THE FRONTEND'S IS. `sphinx-build`
# writes into its output directory, and the serving directory is the one
# FastAPI mounted at /sphinx. A build that fails halfway through would
# therefore publish a broken site, which is exactly the outage
# `scripts/deploy-frontend.sh` was written after. So this builds somewhere
# else, checks the result, and only then swaps, keeping the previous build
# until the new one has answered a request.
#
# THE BUILD ENVIRONMENT IS NOT THE PLATFORM'S. Sphinx is not installed in the
# venv that runs the API and the workers, and it must not be installed there:
# that venv holds a torch pinned by hand (see ADR notes on the deploy torch
# trap) and a docs dependency group has no business near it. The build needs
# much less than the platform, because `docs/source/conf.py` names what the
# pages do not need to be real and the extensions install those mocks before
# importing anything. What it does need is the Sphinx side (from the tracked
# docs/requirements.txt), the handful of packages a mock cannot stand in for,
# and two siblings the pages read, which it installs at the commits this tree
# pins unless SIBLINGS_DIR names clones to build against instead.
#
# AND IT IS BUILT FROM AN EMPTY DIRECTORY, WHICH IS LOAD-BEARING. `uv run`
# layers its `--with` packages on the virtual environment it finds in the
# working directory. Called from the tree, it finds `.venv`, which holds the
# whole platform, and then the build does not exercise the list above at all:
# on 2026-11-30 this script failed four deploys in a row for a package the
# list did not name, while the same script run by hand from the tree
# succeeded, and the public instance served documentation four revisions old
# for eighty minutes. So the build runs from the empty output directory, where
# there is nothing to inherit. `--build-only` is that build with no swap,
# which is what CI runs, so the list is exercised on every pull request
# instead of on the public instance.
#
# Usage:
#   bash scripts/deploy-docs.sh               # build this tree's revision and swap
#   bash scripts/deploy-docs.sh --check       # say what is served, build nothing
#   bash scripts/deploy-docs.sh --build-only  # build and check it, swap nothing
#
# Environment:
#   SIBLINGS_DIR   a directory holding sibling clones to build against; a
#                  sibling with no clone there, and every sibling when this is
#                  unset, comes from the commit pyproject.toml pins

set -uo pipefail

AQUI="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
SERVIDO="$AQUI/docs/build/html"
SELLO="_static/protea-revision.txt"
# What sibling packages the build reads, and from where. The default is the
# commit this tree pins, which is the one the platform runs and needs no clone:
# the clones beside the tree are nobody's job to update, and the one here was
# eight days behind the pin on 2026-11-30. A caller that has placed a clone (the
# develop follower places protea-contracts at the pin) names its directory in
# SIBLINGS_DIR, and a package it has no clone of still comes from the pin.
pin_declarado() {
  python3 - "$AQUI/pyproject.toml" "$1" <<'PY'
import sys
import tomllib

ruta, nombre = sys.argv[1], sys.argv[2]
with open(ruta, "rb") as f:
    datos = tomllib.load(f)
for declarada in datos["project"]["dependencies"]:
    if declarada.replace(" ", "").startswith(f"{nombre}@"):
        print(declarada)
        raise SystemExit(0)
grupos = datos.get("tool", {}).get("poetry", {}).get("group", {})
fijada = grupos.get("plugins", {}).get("dependencies", {}).get(nombre)
if isinstance(fijada, dict) and "git" in fijada and "rev" in fijada:
    print(f"{nombre} @ git+{fijada['git']}@{fijada['rev']}")
PY
}

hermano() {
  local nombre="$1"
  if [[ -n "${SIBLINGS_DIR:-}" && -d "$SIBLINGS_DIR/$nombre" ]]; then
    printf '%s\n' "$SIBLINGS_DIR/$nombre"
  else
    pin_declarado "$nombre"
  fi
}

#: The current build has 135 pages and this tree's has 144. A build that
#: produces a handful of pages did not fail, it succeeded at something else,
#: and publishing it would be worse than publishing nothing.
MINIMO_PAGINAS=100

revision_servida() {
  local f="$SERVIDO/$SELLO"
  [[ -f "$f" ]] && tr -d '[:space:]' < "$f" || echo "desconocida"
}

SOLO_CONSTRUIR=0
[[ "${1:-}" == "--build-only" ]] && SOLO_CONSTRUIR=1

if [[ "${1:-}" == "--check" ]]; then
  printf 'arbol    %s\n' "$(git -C "$AQUI" rev-parse HEAD 2>/dev/null || echo 'no es un repo')"
  printf 'servido  %s\n' "$(revision_servida)"
  printf 'paginas  %s\n' "$(find "$SERVIDO" -name '*.html' 2>/dev/null | wc -l)"
  exit 0
fi

REV="$(git -C "$AQUI" rev-parse HEAD 2>/dev/null)"
if [[ -z "$REV" ]]; then
  echo "deploy-docs: no puedo leer la revision del arbol; no toco lo servido" >&2
  exit 1
fi
# Only what gets published has to be named by a revision. `--build-only`
# publishes nothing, so it builds the working tree as it stands, which is what
# a rehearsal wants and what CI has after the generated pages are written.
if (( ! SOLO_CONSTRUIR )) \
   && [[ -n "$(git -C "$AQUI" status --porcelain -- docs protea 2>/dev/null)" ]]; then
  echo "deploy-docs: el arbol tiene cambios sin confirmar en docs/ o protea/." >&2
  echo "deploy-docs: publicaria una documentacion que ninguna revision nombra." >&2
  exit 1
fi

if ! command -v uv >/dev/null 2>&1; then
  echo "deploy-docs: uv no esta; no construyo y no toco lo servido" >&2
  exit 1
fi

# protea-contracts carries the payloads and the feature table the pages read,
# and protea-method the feature constants a schema module reads at import time
# (a mocked constant cannot be a `range()`), so both are installed for real.
CONTRATOS="$(hermano protea-contracts)"
METODO="$(hermano protea-method)"
for _par in "protea-contracts:$CONTRATOS" "protea-method:$METODO"; do
  if [[ -z "${_par#*:}" ]]; then
    echo "deploy-docs: no se de donde tomar ${_par%%:*}: ni clon en SIBLINGS_DIR ni commit en pyproject.toml." >&2
    echo "deploy-docs: no construyo y no toco lo servido" >&2
    exit 1
  fi
done
echo "deploy-docs: protea-contracts desde $CONTRATOS"
echo "deploy-docs: protea-method desde $METODO"

NUEVO="$(mktemp -d "${TMPDIR:-/tmp}/protea-docs-XXXXXX")"
PREVIO="${TMPDIR:-/tmp}/protea-docs-anterior"
trap 'rm -rf "$NUEVO"' EXIT

echo "deploy-docs: construyendo ${REV:0:12} en $NUEVO"
# --no-project: the environment is assembled from the list below and not from
# this repo's pyproject, which would drag torch in. `protea` itself is imported
# from the tree by conf.py's sys.path, so it is not installed either. The `cd`
# is the one in the header: from the tree, uv would layer this list on `.venv`.
# The four packages beside sqlalchemy and pydantic are the ones a mock cannot
# stand in for, each measured by the pages it costs: fastapi refuses to import a
# router that declares a form without python-multipart; `inspect.signature` on a
# route wrapped by a mocked slowapi limiter raises TypeError; fastapi's own
# telemetry module annotates with opentelemetry's classes, and
# `TracerProvider | None` over a mocked class raises TypeError too; and httpx is
# imported by a router. Together they were 29 of the 29 modules of the API
# reference, documented nowhere until 2026-11-30.
if ! (cd "$NUEVO" && uv run --quiet --no-project \
      --with-requirements "$AQUI/docs/requirements.txt" \
      --with sqlalchemy --with pydantic --with pydantic-settings --with fastapi \
      --with python-multipart --with httpx --with slowapi --with opentelemetry-api \
      --with "$CONTRATOS" --with "$METODO" \
      sphinx-build -b html "$AQUI/docs/source" "$NUEVO"); then
  echo "deploy-docs: el build FALLO; lo servido sigue intacto en $(revision_servida)" >&2
  exit 1
fi

PAGINAS="$(find "$NUEVO" -name '*.html' | wc -l)"
if [[ ! -s "$NUEVO/index.html" ]] || [[ ! -s "$NUEVO/adr/index.html" ]] \
   || (( PAGINAS < MINIMO_PAGINAS )); then
  echo "deploy-docs: el build no pasa la revision ($PAGINAS paginas, index y adr/index exigidos);" >&2
  echo "deploy-docs: lo servido sigue intacto en $(revision_servida)" >&2
  exit 1
fi

if (( SOLO_CONSTRUIR )); then
  echo "deploy-docs: $PAGINAS paginas con el entorno declarado; no toco lo servido"
  exit 0
fi

mkdir -p "$NUEVO/_static"
printf '%s\n' "$REV" > "$NUEVO/$SELLO"

echo "deploy-docs: $PAGINAS paginas, sellado ${REV:0:12}; cambiando"
rm -rf "$PREVIO"
if [[ -d "$SERVIDO" ]]; then
  mv "$SERVIDO" "$PREVIO"
fi
mkdir -p "$(dirname "$SERVIDO")"
if ! cp -a "$NUEVO" "$SERVIDO"; then
  echo "deploy-docs: la copia fallo; devolviendo el build anterior" >&2
  rm -rf "$SERVIDO"
  [[ -d "$PREVIO" ]] && mv "$PREVIO" "$SERVIDO"
  exit 1
fi

# WHAT THE PROBE CAN AND CANNOT DECIDE. It asks the local API for the stamp it
# is serving, which is the only question with a checkable answer: whether this
# swap changed what that API serves. It does NOT gate the rollback. This script
# restarts nothing and the API may well be serving a different tree -- a
# rehearsal from a linked worktree is exactly that case -- so a non-matching
# answer is information about which tree the API has, not evidence that the
# build is bad. The build was already checked before the swap, which is where
# a decision belongs. (`deploy-frontend.sh` does gate on its probe, and it is
# entitled to: it restarts the very unit that serves what it just built.)
# -f so a 404 gives nothing instead of an RFC 7807 problem document: without
# it the first run of this reported `{"type":"/pr` as the revision the API was
# serving, which is a sentence about a JSON body dressed as a sentence about a
# deployment. And the shape is checked before the value is believed, because
# the only thing a stamp may be is forty hexadecimal characters.
SELLO_REMOTO="$(curl -sf --max-time 20 "http://127.0.0.1:8000/sphinx/$SELLO" 2>/dev/null | tr -d '[:space:]' || true)"
if [[ ! "$SELLO_REMOTO" =~ ^[0-9a-f]{40}$ ]]; then
  SELLO_REMOTO=""
fi
SERVIDO_POR_LA_API="$SELLO_REMOTO"
if [[ "$SERVIDO_POR_LA_API" == "$REV" ]]; then
  SITUACION="la API de esta maquina ya sirve ${REV:0:12}"
elif [[ -z "$SERVIDO_POR_LA_API" ]]; then
  SITUACION="sin API local que preguntar, o sin sello que leer todavia"
else
  SITUACION="OJO: la API local sirve otro arbol, sellado ${SERVIDO_POR_LA_API:0:12}"
fi

echo "deploy-docs: servido ${REV:0:12}, $PAGINAS paginas"
echo "deploy-docs: $SITUACION"
echo "deploy-docs: el build anterior queda en $PREVIO hasta el siguiente despliegue"
exit 0
