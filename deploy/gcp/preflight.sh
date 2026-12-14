#!/usr/bin/env bash
# Verify the GCP account is ready before any VM is created. Prints PASS/FAIL for
# each check with the exact remedy, and exits nonzero if any check fails.
set -euo pipefail
HERE="$(cd "$(dirname "$0")" && pwd)"
# shellcheck source=/dev/null
source "$HERE/config.env"

usage() { echo "Usage: ./preflight.sh [--deployment sh1|sh4|sh7|sh8|rs3|rs5|single]"; }
DEPLOYMENT=""
while [ $# -gt 0 ]; do
  case "$1" in
    --deployment) DEPLOYMENT="$2"; shift 2 ;;
    -h|--help) usage; exit 0 ;;
    *) echo "Unknown option '$1'" >&2; usage >&2; exit 2 ;;
  esac
done

fails=0
pass() { echo "PASS  $1"; }
fail() { echo "FAIL  $1"; echo "      -> $2"; fails=$((fails + 1)); }

if command -v gcloud >/dev/null 2>&1; then
  pass "gcloud installed"
else
  fail "gcloud installed" "Install the Google Cloud SDK, then re-run."
  echo "$fails check(s) failed."; exit 1
fi

if gcloud auth list --filter=status:ACTIVE --format="value(account)" 2>/dev/null | grep -q .; then
  pass "authenticated"
else
  fail "authenticated" "Run: gcloud auth login"
fi

PROJECT="$(gcloud config get-value project 2>/dev/null || true)"
if [ -n "$PROJECT" ] && [ "$PROJECT" != "(unset)" ]; then
  pass "project set ($PROJECT)"
else
  fail "project set" "Run: gcloud config set project <PROJECT_ID>"
fi

if [ -n "$PROJECT" ] && [ "$PROJECT" != "(unset)" ]; then
  if gcloud billing projects describe "$PROJECT" \
       --format="value(billingEnabled)" 2>/dev/null | grep -qi true; then
    pass "billing enabled"
  else
    fail "billing enabled" "Link the trial billing account to $PROJECT in the console."
  fi

  if gcloud services list --enabled --filter="config.name:compute.googleapis.com" \
       --format="value(config.name)" 2>/dev/null | grep -q compute; then
    pass "compute API enabled"
  else
    fail "compute API enabled" "Run: gcloud services enable compute.googleapis.com"
  fi
fi

# Whether the account can ever run the deployment, by quota limits (what is in use
# right now is provision.sh's concern). Only the control VM has an external IP;
# Cloud NAT takes one more, shared by every cluster.
if [ -n "$DEPLOYMENT" ]; then
  cpus="$(e2_cpus_for "$DEPLOYMENT")"
  for check in "CPUS $cpus" "E2_CPUS $cpus" "IN_USE_ADDRESSES 2"; do
    set -- $check
    limit="$(quota_of "$1" limit)"
    if [ -n "$limit" ] && [ "$limit" -ge "$2" ] 2>/dev/null; then
      pass "$1 quota ($limit >= $2 for $DEPLOYMENT)"
    else
      fail "$1 quota" "Need $2 $1 in $GCP_REGION (limit ${limit:-0}); request an increase."
    fi
  done
fi

echo
if [ "$fails" -eq 0 ]; then echo "All checks passed."; exit 0; fi
echo "$fails check(s) failed."; exit 1
