# Running the benchmarks on Google Cloud

`deploy/gcp/` is a thin bash-over-`gcloud` layer that runs the benchmarks on **real
multi-VM clusters** instead of the single-host Docker stacks: one `mongod` per VM, so the
nodes of a replica set or a sharded cluster never share a CPU or a disk. The
`benchmarks/` harness stays cloud-agnostic; everything GCP-specific lives in `deploy/gcp/`.

The results in `results-cloud/` were produced with this layer.

> **Dry-run first.** Every script that touches `gcloud` takes `--dry-run`, which prints
> the exact commands without creating anything. Use it to check VM counts, labels and
> firewall rules before spending anything.

## What gets created

| Role | Machine | Runs |
|---|---|---|
| Control VM (one per cluster) | `e2-standard-4` (4 vCPUs, 16 GB) | the benchmark runner; on sharded clusters also the config server and the `mongos` router |
| Data VM (one per node) | `e2-highcpu-2` (2 dedicated vCPUs, 2 GB) | one `mongod`: a replica-set member, a standalone node or a shard, with a 0.5 GB WiredTiger cache |

| Deployment | Data VMs | Kind |
|---|---|---|
| `single` | 1 | standalone `mongod`, the 1-node baseline of the B-series |
| `rs3` / `rs5` | 3 / 5 | replica set; member1 is pinned primary, reads go to members 2..N |
| `sh1` / `sh4` / `sh7` | 1 / 4 / 7 | sharded cluster, one single-node shard per VM; `sh1` is the 1-shard baseline of the S-series |

The machine types are set in `deploy/gcp/config.env` (`CONTROL_MACHINE`,
`MEMBER_MACHINE`, `SHARD_MACHINE`). Members and shards use the same type, so the
B- and S-series run on the same hardware.

**Network.** All VMs share one VPC (`mellow-net`) in `us-central1-b`. Only the control VM
has an external IP. Data VMs have none and reach the internet (Docker install, image
pulls) through Cloud NAT (`mellow-router` / `mellow-nat`), and the control VM reaches them
by private IP. SSH is open only to the operator's public IPv4, and the rule is re-pinned
whenever that address changes.

## Quotas

Two regional quotas bound how much can run at once:

| Quota | Used by | Per cluster |
|---|---|---|
| `IN_USE_ADDRESSES` | 1 external IP per control VM, plus 1 for Cloud NAT | 1 |
| `E2_CPUS` | 4 per control VM + 2 per data VM | `single` 6, `rs3` 10, `rs5` 14, `sh1` 6, `sh4` 12, `sh7` 18 |

With the free-trial limits (8 IPs, 24 E2 vCPUs), `sh1` and `sh4` fit together, while `sh7`
needs most of the CPU quota by itself. `provision.sh` also accepts `sh8` (20 vCPUs), but
`campaign.py` plans only up to `sh7`.

## First-time setup

Signing in and linking billing cannot be automated; do these once:

1. **Install the Google Cloud SDK:** <https://cloud.google.com/sdk/docs/install>.
2. **Sign in:** `gcloud auth login`.
3. **Pick a project and link billing:**
   ```bash
   gcloud projects create <PROJECT_ID>            # or reuse an existing one
   gcloud config set project <PROJECT_ID>
   gcloud billing projects link <PROJECT_ID> --billing-account <ACCOUNT_ID>
   ```
4. **Set your repository in `deploy/gcp/config.env`:** `REPO_URL` and `REPO_BRANCH`
   (default `master`) are what the control VM clones; `campaign.py` overrides the
   branch with its `--branch`. `AUTHOR_IP` restricts SSH to you; leave it empty and
   `provision.sh` looks up your public IPv4.
5. **Run preflight and fix every FAIL:**
   ```bash
   ./deploy/gcp/preflight.sh --deployment sh7
   ```
   It checks `gcloud`, authentication, the project, billing, the Compute API and whether
   the quota limits (`CPUS`, `E2_CPUS`, `IN_USE_ADDRESSES`) can ever hold the deployment.
   `provision.sh` checks the same quotas against what is free right now, so a cluster that
   is already running counts, and stops before creating anything if one falls short.

The control VM clones the repository from `REPO_URL`, so the commit you benchmark must be
pushed.

## Running a whole campaign (`campaign.py`)

`campaign.py` runs every experiment on every cluster of a plan, unattended. It provisions
each cluster, waits for it to boot, initializes it, runs the experiments one at a time,
copies the CSVs back and tears the cluster down. It starts as many clusters at once as the
IP and `E2_CPUS` quotas allow, and re-reads the CPU quota every 5 minutes, so a quota
increase approved mid-campaign is used right away.

```bash
python3 deploy/gcp/campaign.py \
    --results "$PWD/results-cloud/my-campaign" \
    --sha <full commit sha> --branch <pushed branch> \
    --profile medium --corpus synthetic \
    --deployments sh1,sh4,sh7 --experiments s1,s3,s4,s5
```

| Option | Default | Meaning |
|---|---|---|
| `--results` | (required) | where the CSVs, logs and resume state go |
| `--sha` / `--branch` | (required) | the commit every cluster checks out, and the pushed branch that contains it |
| `--profile` | `medium` | sizing profile (see [benchmarks.md](benchmarks.md#profiles)) |
| `--corpus` | `synthetic` | `synthetic`, `real`, `real_indexed` or `real_transition` |
| `--deployments` | the whole plan | clusters to run: `single,rs3,rs5,sh1,sh4,sh7` |
| `--experiments` | all of each cluster's | B-series on `single`/`rs*`, S-series on `sh*` (`s2` rides along with `s1`) |
| `--first-rep` | `0` | sharded runs only: number the repetitions from here, to add repetitions to an earlier campaign |

Run it detached so it survives the terminal:

```bash
setsid nohup python3 deploy/gcp/campaign.py ... > results-cloud/my-campaign/campaign.out 2>&1 < /dev/null &
tail -f results-cloud/my-campaign/progress.log
```

**It is resumable.** Experiments run detached on the control VMs, so a closed laptop or a
dropped SSH session loses nothing. Every finished step is recorded under
`<results>/.state/`; running the same command again picks up from there and reattaches to
any experiment still running. If a cluster is marked failed only because your machine
lost access (for example, its public IP changed), delete `<results>/.state/<cluster>.failed`
before resuming.

**Layout.** Results land in `<results>/<deployment>/<experiment>/<experiment>_<profile>_<date>.csv`,
next to `progress.log`, `campaign.out`, `summary.json` and `.state/<deployment>.machines.txt`
(the VM types the cluster ran on).

**The real corpus** (`--corpus real*`) needs the DATASUS dataset in your checkout
(see [the dataset spec](../analysis/dataset-real-transition.md#getting-the-data)). Run the
campaign from the repository root: `run.sh` ships `dataset/MellowDB_experiments/` to each
control VM whose clone lacks it.

## Running one cluster by hand

```bash
DEP=sh4                                    # single, rs3, rs5, sh1, sh4, sh7

# 1. Create the cluster (the VPC and NAT are reused across deployments).
./deploy/gcp/provision.sh "$DEP"

# 2. Wait for the VMs to boot (Docker install, image pulls, runner build: ~2-4 min).
until gcloud compute ssh "mellow-${DEP}-control" --zone=us-central1-b --quiet \
        --command "docker image inspect mongo-runner:local >/dev/null" 2>/dev/null; do
  echo "waiting for the control VM..."; sleep 20
done

# 3. Initialize: register the shards (sh*) or initiate the replica set (rs*).
#    `single` needs neither.
./deploy/gcp/init-cluster.sh "$DEP"        # sh1, sh4, sh7
./deploy/gcp/init-replicaset.sh "$DEP"     # rs3, rs5

# 4. Run experiments. Results land in results-cloud/$DEP/<experiment>/.
./deploy/gcp/run.sh "$DEP" --experiment s1 --profile smoke

# 5. Check what is up, then delete it.
./deploy/gcp/status.sh
./deploy/gcp/teardown.sh "$DEP" --all      # deletes the VMs, the NAT and the VPC
```

`run.sh` takes `--experiment` (`s1`..`s5` or `b1`..`b4`), `--profile`, `--corpus`,
`--first-rep` and `--detach`. It runs the experiment in the runner image on the control
VM, tags each row with the git sha, and copies the CSVs back to `results-cloud/<deployment>/`.

Notes:

- **`s2` needs `--profile medium` or larger.** At `smoke` (1,000 records) there is too
  little data for the balancer to migrate, so it reports `chunks_moved = 0`.
- **`b4` refuses the real corpus**: its operations are fixed, so there is no chain length
  to vary.
- Rows carry their `corpus`, so synthetic and real results never mix.

## Scripts

| Script | What it does |
|---|---|
| `preflight.sh` | checks gcloud, auth, project, billing, API and quota |
| `provision.sh <dep>` | creates the VPC, firewall, NAT (idempotent) and the cluster's VMs |
| `init-cluster.sh <dep>` | registers every shard with the router, by private IP |
| `init-replicaset.sh <dep>` | initiates the replica set across the member VMs |
| `run.sh <dep>` | runs one experiment on the control VM and copies the CSVs back |
| `campaign.py` | runs a whole plan of clusters and experiments, resumably |
| `status.sh` | lists every campaign VM and its state |
| `stop.sh <dep>` / `start.sh <dep>` | stops / restarts a cluster's VMs between sessions |
| `teardown.sh <dep> [--all]` | deletes a cluster's VMs; `--all` also deletes the NAT and the VPC |
| `config.env` | region, zone, machine types, repository URL |

## Cost

VMs bill by wall-clock time, so a cluster left up between sessions costs far more than the
compute you use:

- `stop.sh <dep>` between sessions and `start.sh <dep>` to resume;
- `teardown.sh <dep> --all` when you are done (`campaign.py` does this itself);
- `status.sh` to catch anything left running;
- set a billing alert in the console.
