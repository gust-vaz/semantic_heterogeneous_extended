#!/usr/bin/env bash
# Provision one deployment's cluster on GCP: a VPC/subnet/firewall (idempotent)
# and one control VM + N data VMs. Shard deployments (sh*) get shard mongods and
# a config-server+router control; replica-set deployments (rs*) get replica-set
# members and a control that only builds the benchmark runner. --dry-run prints
# the gcloud commands.
set -euo pipefail
HERE="$(cd "$(dirname "$0")" && pwd)"
# shellcheck source=/dev/null
source "$HERE/config.env"

usage() { echo "Usage: ./provision.sh <sh1|sh4|sh7|sh8|rs3|rs5|single> [--dry-run]"; }
DRY_RUN=0
DEPLOYMENT=""
while [ $# -gt 0 ]; do
  case "$1" in
    --dry-run) DRY_RUN=1; shift ;;
    -h|--help) usage; exit 0 ;;
    sh1|sh4|sh7|sh8|rs3|rs5|single) DEPLOYMENT="$1"; shift ;;
    *) echo "Unknown option '$1'" >&2; usage >&2; exit 2 ;;
  esac
done
[ -n "$DEPLOYMENT" ] || { echo "Deployment required" >&2; usage >&2; exit 2; }
KIND="$(kind_for "$DEPLOYMENT")" || { echo "Unknown deployment '$DEPLOYMENT'" >&2; exit 2; }
DATA_COUNT="$(data_count_for "$DEPLOYMENT")"
if [ "$KIND" = shard ]; then DATA_MACHINE="$SHARD_MACHINE"; else DATA_MACHINE="$MEMBER_MACHINE"; fi

run() { if [ "$DRY_RUN" -eq 1 ]; then echo "+ $*"; else "$@"; fi; }

if [ "$DRY_RUN" -eq 0 ]; then
  cpus="$(e2_cpus_for "$DEPLOYMENT")"
  ips=1
  gcloud compute routers describe "${NAME_PREFIX}-router" --region="$GCP_REGION" \
    >/dev/null 2>&1 || ips=2
  for check in "CPUS $cpus" "E2_CPUS $cpus" "IN_USE_ADDRESSES $ips"; do
    set -- $check
    limit="$(quota_of "$1" limit)"; used="$(quota_of "$1" usage)"
    free=$(( ${limit:-0} - ${used:-0} ))
    if [ -z "$limit" ] || [ "$free" -lt "$2" ]; then
      echo "ERROR: $1 in $GCP_REGION has ${free} free (limit ${limit:-0}), need $2 for $DEPLOYMENT." >&2
      echo "Wait for another cluster to finish, or request a quota increase." >&2
      exit 1
    fi
  done
fi

NET="${NAME_PREFIX}-net"
LABELS="campaign=mellow,deployment=${DEPLOYMENT}"

# SSH is opened only to the operator's IP. Set AUTHOR_IP to skip the lookup;
# never fall back to 0.0.0.0/0, and never hit the network during --dry-run.
if [ -n "${AUTHOR_IP:-}" ]; then SSH_SRC="${AUTHOR_IP}/32"
elif [ "$DRY_RUN" -eq 1 ]; then SSH_SRC="YOUR_IP/32"
else SSH_SRC="$(curl -4 -s ifconfig.me)/32"; fi

# VPC + subnet + firewall, idempotent (|| true so a re-run is harmless).
run gcloud compute networks create "$NET" --subnet-mode=custom || true
run gcloud compute networks subnets create "${NET}-sub" \
  --network="$NET" --region="$GCP_REGION" --range="$GCP_SUBNET_CIDR" || true
run gcloud compute firewall-rules create "${NET}-internal" \
  --network="$NET" --allow=tcp:27017-27019 --source-ranges="$GCP_SUBNET_CIDR" || true
run gcloud compute firewall-rules create "${NET}-ssh" \
  --network="$NET" --allow=tcp:22 --source-ranges="$SSH_SRC" || true
# Re-pin SSH to the current operator IP: the create above is a no-op once the rule
# exists, so a changed public IP would otherwise keep the stale range and lock us
# out of a healthy cluster. update is idempotent and cheap.
run gcloud compute firewall-rules update "${NET}-ssh" --source-ranges="$SSH_SRC"

# Data VMs get no external IP (the region allows only 8), so they reach the
# internet - Docker install, image pulls - through Cloud NAT. Idempotent too.
run gcloud compute routers create "${NAME_PREFIX}-router" \
  --network="$NET" --region="$GCP_REGION" || true
run gcloud compute routers nats create "${NAME_PREFIX}-nat" \
  --router="${NAME_PREFIX}-router" --region="$GCP_REGION" \
  --auto-allocate-nat-external-ips --nat-all-subnet-ip-ranges || true

# Control VM. KIND tells its bootstrap whether to start a config server + router
# (shard) or only build the benchmark runner (replicaset).
run gcloud compute instances create "${NAME_PREFIX}-${DEPLOYMENT}-control" \
  --zone="$GCP_ZONE" --machine-type="$CONTROL_MACHINE" \
  --subnet="${NET}-sub" --labels="${LABELS},role=control" \
  --metadata-from-file=startup-script="$HERE/bootstrap-control.sh" \
  --metadata=repo-branch="${REPO_BRANCH}",repo-url="${REPO_URL}",kind="${KIND}"

# Data VMs: shard mongods, replica-set members, or a single standalone node.
for i in $(seq 1 "$DATA_COUNT"); do
  case "$KIND" in
    shard)
      run gcloud compute instances create "${NAME_PREFIX}-${DEPLOYMENT}-shard${i}" \
        --zone="$GCP_ZONE" --machine-type="$DATA_MACHINE" --no-address \
        --subnet="${NET}-sub" --labels="${LABELS},role=shard" \
        --metadata-from-file=startup-script="$HERE/bootstrap-shard.sh",compose-shard="$HERE/compose.shard.yml" \
        --metadata=shard-name="shard${i}",mongo-cache-gb=0.5 ;;
    replicaset)
      run gcloud compute instances create "${NAME_PREFIX}-${DEPLOYMENT}-member${i}" \
        --zone="$GCP_ZONE" --machine-type="$DATA_MACHINE" --no-address \
        --subnet="${NET}-sub" --labels="${LABELS},role=member" \
        --metadata-from-file=startup-script="$HERE/bootstrap-member.sh",compose-member="$HERE/compose.member.yml" \
        --metadata=mongo-cache-gb=0.5 ;;
    standalone)
      run gcloud compute instances create "${NAME_PREFIX}-${DEPLOYMENT}-node${i}" \
        --zone="$GCP_ZONE" --machine-type="$DATA_MACHINE" --no-address \
        --subnet="${NET}-sub" --labels="${LABELS},role=node" \
        --metadata-from-file=startup-script="$HERE/bootstrap-node.sh",compose-node="$HERE/compose.node.yml" \
        --metadata=mongo-cache-gb=0.5 ;;
  esac
done

echo "Provisioned $DEPLOYMENT ($KIND): $DATA_COUNT data VM(s) + 1 control."
