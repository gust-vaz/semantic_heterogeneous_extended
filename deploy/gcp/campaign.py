#!/usr/bin/env python3
"""Run a whole cloud campaign, as many clusters at once as the IP and E2 vCPU quotas allow.

Experiments run detached on each control VM, so a dead laptop or a dropped SSH session
loses nothing. Every finished step is recorded under <results>/.state, and running this
again with the same arguments carries on from there. One cluster only ever runs one
experiment at a time: two at once would measure each other.
"""
import argparse
import json
import os
import shutil
import subprocess
import threading
import time
from datetime import datetime

IP_BUDGET = 8
#: Cloud NAT takes one external address; data VMs have none, so a cluster costs one IP.
NAT_IPS = 1
#: E2 vCPUs per VM. Re-read from the region's E2_CPUS quota while the campaign runs.
CONTROL_CPUS, DATA_CPUS = 4, 2
CPU_BUDGET_DEFAULT = 24
QUOTA_EVERY_S = 300
#: Ordered so short clusters surface a problem before the long ones are paid for.
BSERIES = ["b1", "b2", "b3", "b4"]
SSERIES = ["s1", "s3", "s4", "s5"]   # s2 rides along with s1
PLAN = {"rs5": BSERIES, "single": BSERIES, "rs3": BSERIES,
        "sh1": SSERIES, "sh4": SSERIES, "sh7": SSERIES}
DATA_VMS = {"rs5": 5, "single": 1, "rs3": 3, "sh1": 1, "sh4": 4, "sh7": 7}
ROLE = {"rs5": "member", "rs3": "member", "single": "node",
        "sh1": "shard", "sh4": "shard", "sh7": "shard"}
ZONE = os.environ.get("GCP_ZONE", "us-central1-b")
POLL_S = 120
COPY_EVERY_S = 900
BOOT_LIMIT_S = 1500
ATTEMPTS = 2


def select_plan(deployments, experiments):
    """PLAN cut down to these clusters and experiments (None keeps all), in plan order."""
    known = {experiment for steps in PLAN.values() for experiment in steps}
    unknown = sorted(set(deployments or []) - set(PLAN)) + sorted(set(experiments or []) - known)
    if unknown:
        raise ValueError(f"not in the plan: {', '.join(unknown)}")
    plan = {}
    for name, steps in PLAN.items():
        if deployments is not None and name not in deployments:
            continue
        kept = [step for step in steps if experiments is None or step in experiments]
        if kept:
            plan[name] = kept
    return plan


def ips(deployment):
    """External IPs a cluster holds: only its control VM has one."""
    return 1


def cpus(deployment):
    return CONTROL_CPUS + DATA_CPUS * DATA_VMS[deployment]


def fitting(pending, running, cpu_budget=CPU_BUDGET_DEFAULT):
    """Which pending deployments to start now, earlier in the plan first."""
    free_ips = IP_BUDGET - NAT_IPS - sum(ips(name) for name in running)
    free_cpus = cpu_budget - sum(cpus(name) for name in running)
    chosen = []
    for name in pending:
        if ips(name) <= free_ips and cpus(name) <= free_cpus:
            chosen.append(name)
            free_ips -= ips(name)
            free_cpus -= cpus(name)
    return chosen


def e2_cpu_quota(region="us-central1"):
    """The region's E2_CPUS limit, or the default when gcloud cannot say."""
    try:
        out = subprocess.run(
            ["gcloud", "compute", "regions", "describe", region, "--flatten=quotas[]",
             "--format=csv[no-heading](quotas.metric,quotas.limit)"],
            capture_output=True, text=True, timeout=60).stdout
    except (OSError, subprocess.TimeoutExpired):
        return CPU_BUDGET_DEFAULT
    for line in out.splitlines():
        metric, _, limit = line.partition(",")
        if metric == "E2_CPUS" and limit:
            return int(float(limit))
    return CPU_BUDGET_DEFAULT


class Campaign:
    def __init__(self, args):
        self.args = args
        self.plan = select_plan(getattr(args, "deployments", None),
                                getattr(args, "experiments", None))
        self.root = os.path.abspath(args.results)
        self.state_dir = os.path.join(self.root, ".state")
        os.makedirs(self.state_dir, exist_ok=True)
        self.lock = threading.Lock()
        self.provisioning = threading.Lock()

    def log(self, deployment, message):
        line = f"{datetime.now():%m-%d %H:%M:%S} [{deployment}] {message}"
        with self.lock:
            print(line, flush=True)
            with open(os.path.join(self.root, "progress.log"), "a") as handle:
                handle.write(line + "\n")

    def done(self, deployment, step):
        return os.path.exists(os.path.join(self.state_dir, f"{deployment}.{step}"))

    def mark(self, deployment, step):
        open(os.path.join(self.state_dir, f"{deployment}.{step}"), "w").close()

    def script(self, name, *arguments):
        env = {**os.environ, "REPO_BRANCH": self.args.branch, "BENCH_GIT_SHA": self.args.sha[:7]}
        return subprocess.run(["bash", os.path.join(self.args.scripts, name), *arguments],
                              env=env, capture_output=True, text=True, stdin=subprocess.DEVNULL)

    def required(self, deployment, name, *arguments):
        result = self.script(name, *arguments)
        if result.returncode != 0:
            raise RuntimeError(f"{name} {' '.join(arguments)}: {result.stderr[-800:]}")
        return result

    def ssh(self, vm, command, timeout=180):
        """(ok, stdout). A failure here is usually the network, so callers retry."""
        try:
            result = subprocess.run(
                ["gcloud", "compute", "ssh", vm, f"--zone={ZONE}", "--quiet",
                 f"--command={command}"],
                capture_output=True, text=True, timeout=timeout, stdin=subprocess.DEVNULL)
        except subprocess.TimeoutExpired:
            return False, ""
        return result.returncode == 0, result.stdout.strip()

    def ssh_retrying(self, deployment, vm, command, limit_s=1800):
        started = time.time()
        while True:
            ok, out = self.ssh(vm, command)
            if ok:
                return out
            if time.time() - started > limit_s:
                raise RuntimeError(f"ssh {vm} kept failing: {command[:80]}")
            self.repin_ssh()
            time.sleep(30)

    def repin_ssh(self):
        """The firewall admits one public IP, and a laptop's can change mid-campaign."""
        try:
            ip = subprocess.run(["curl", "-4", "-s", "--max-time", "10", "ifconfig.me"],
                                capture_output=True, text=True).stdout.strip()
            if ip:
                subprocess.run(["gcloud", "compute", "firewall-rules", "update", "mellow-net-ssh",
                                f"--source-ranges={ip}/32"], capture_output=True, text=True)
        except OSError:
            pass

    def data_ips(self, deployment):
        result = subprocess.run(
            ["gcloud", "compute", "instances", "list",
             f"--filter=labels.deployment={deployment} AND labels.role={ROLE[deployment]}",
             "--format=value(networkInterfaces[0].networkIP)"],
            capture_output=True, text=True, stdin=subprocess.DEVNULL)
        return result.stdout.split()

    def wait_for_boot(self, deployment, control):
        # Data VMs have no external IP, so they are probed from the control VM:
        # ready once each one's mongod accepts connections on its private IP.
        port = 27018 if ROLE[deployment] == "shard" else 27017
        started = time.time()
        while True:
            ips_ = self.data_ips(deployment)
            probe = " && ".join(f"timeout 3 bash -c '</dev/tcp/{ip}/{port}'" for ip in ips_)
            ready = len(ips_) == DATA_VMS[deployment]
            if ready:
                ok, _ = self.ssh(control, "docker image inspect mongo-runner:local >/dev/null 2>&1 && " + probe)
                ready = ok
            if ready:
                return
            if time.time() - started > BOOT_LIMIT_S:
                raise RuntimeError("the cluster did not finish booting")
            time.sleep(30)

    def copy_results(self, deployment, control):
        dest = os.path.join(self.root, deployment)
        staging = dest + ".incoming"
        shutil.rmtree(staging, ignore_errors=True)
        result = subprocess.run(
            ["gcloud", "compute", "scp", "--recurse", f"--zone={ZONE}", "--quiet",
             f"{control}:/opt/mellow/repo/results", staging],
            capture_output=True, text=True, stdin=subprocess.DEVNULL)
        if result.returncode != 0:
            shutil.rmtree(staging, ignore_errors=True)
            return False
        shutil.rmtree(dest, ignore_errors=True)
        os.replace(staging, dest)
        return True

    def run_experiment(self, deployment, control, experiment):
        name = f"bench-{experiment}"
        inspect = (f"docker inspect -f '{{{{.State.Status}}}} {{{{.State.ExitCode}}}}' {name} "
                   f"2>/dev/null || echo absent")
        attempts = 0
        last_copy = started = time.time()
        while True:
            state = self.ssh_retrying(deployment, control, inspect).split()
            if not state or state[0] == "absent":
                attempts += 1
                self.log(deployment, f"{experiment}: starting (attempt {attempts})")
                self.required(deployment, "run.sh", deployment, "--experiment", experiment,
                              "--profile", self.args.profile, "--corpus", self.args.corpus,
                              *(["--first-rep", str(self.args.first_rep)]
                                if getattr(self.args, "first_rep", 0) else []),
                              "--detach")
            elif state[0] in ("exited", "dead"):
                code = state[1] if len(state) > 1 else "?"
                logs = self.ssh_retrying(deployment, control, f"docker logs --tail 40 {name} 2>&1")
                with open(os.path.join(self.state_dir, f"{deployment}.{experiment}.log"), "w") as handle:
                    handle.write(logs + "\n")
                if code == "0":
                    self.log(deployment, f"{experiment}: finished in "
                                         f"{(time.time() - started) / 3600:.2f} h")
                    return
                self.log(deployment, f"{experiment}: FAILED, exit {code}: {logs[-400:]}")
                if attempts >= ATTEMPTS:
                    raise RuntimeError(f"{experiment} failed with exit {code}")
                # Finished cells are skipped on the retry: the harness resumes from its CSVs.
                self.ssh_retrying(deployment, control, f"docker rm {name} >/dev/null")
                continue
            else:
                rows = self.ssh_retrying(
                    deployment, control,
                    f"cat /opt/mellow/repo/results/{experiment}/*.csv 2>/dev/null | wc -l")
                self.log(deployment, f"{experiment}: running "
                                     f"{(time.time() - started) / 60:.0f} min, "
                                     f"{max(int(rows or 0) - 1, 0)} rows")
            if time.time() - last_copy > COPY_EVERY_S:
                self.copy_results(deployment, control)
                last_copy = time.time()
            time.sleep(POLL_S)

    def pin_code(self, deployment, control):
        """So a later push cannot make clusters of one campaign run different code."""
        self.ssh_retrying(deployment, control,
                          f"sudo git -C /opt/mellow/repo fetch -q origin && "
                          f"sudo git -C /opt/mellow/repo checkout -q {self.args.sha}")

    def record_machines(self, deployment):
        """The VM types this cluster ran on, kept beside its results."""
        result = subprocess.run(
            ["gcloud", "compute", "instances", "list", f"--filter=labels.deployment={deployment}",
             "--format=table(name,machineType.basename(),status,networkInterfaces[0].accessConfigs[0].natIP)"],
            capture_output=True, text=True, stdin=subprocess.DEVNULL)
        with open(os.path.join(self.state_dir, f"{deployment}.machines.txt"), "w") as handle:
            handle.write(result.stdout)

    def run_cluster(self, deployment):
        control = f"mellow-{deployment}-control"
        if not self.done(deployment, "provisioned"):
            with self.provisioning:
                self.log(deployment, "provisioning")
                self.required(deployment, "provision.sh", deployment)
            self.mark(deployment, "provisioned")
        if not self.done(deployment, "ready"):
            self.log(deployment, "waiting for the VMs to boot")
            self.wait_for_boot(deployment, control)
            self.pin_code(deployment, control)
            if deployment.startswith("rs"):
                self.required(deployment, "init-replicaset.sh", deployment)
            elif deployment.startswith("sh"):
                self.required(deployment, "init-cluster.sh", deployment)
            self.mark(deployment, "ready")
            self.record_machines(deployment)
        # Again on a resume, which may name a newer commit. A running experiment has
        # already imported its code, and its rows keep the sha it was started with.
        self.pin_code(deployment, control)
        self.log(deployment, f"ready at {self.args.sha[:7]}")
        for experiment in self.plan[deployment]:
            if self.done(deployment, f"done-{experiment}"):
                continue
            self.run_experiment(deployment, control, experiment)
            if not self.copy_results(deployment, control):
                raise RuntimeError(f"could not copy the results of {experiment}")
            self.mark(deployment, f"done-{experiment}")
        self.finish(deployment)

    def finish(self, deployment):
        self.required(deployment, "teardown.sh", deployment)
        self.mark(deployment, "finished")
        self.log(deployment, "finished, VMs deleted")

    def guarded(self, deployment):
        try:
            self.run_cluster(deployment)
        except Exception as failure:
            self.log(deployment, f"CLUSTER FAILED: {failure}")
            control = f"mellow-{deployment}-control"
            self.copy_results(deployment, control)
            # Deleted anyway: the IPs are what every remaining cluster is waiting for.
            self.script("teardown.sh", deployment)
            self.mark(deployment, "failed")

    def run(self):
        pending = [name for name in self.plan if not (self.done(name, "finished") or self.done(name, "failed"))]
        running = {}
        cpu_budget, quota_at = e2_cpu_quota(), time.time()
        self.log("campaign", f"E2 vCPU budget {cpu_budget}, IP budget {IP_BUDGET - NAT_IPS}")
        while pending or running:
            for name, thread in list(running.items()):
                if not thread.is_alive():
                    del running[name]
            if time.time() - quota_at > QUOTA_EVERY_S:
                fresh, quota_at = e2_cpu_quota(), time.time()
                if fresh != cpu_budget:
                    self.log("campaign", f"E2 vCPU budget now {fresh}")
                    cpu_budget = fresh
            for name in fitting(pending, list(running), cpu_budget):
                pending.remove(name)
                running[name] = threading.Thread(target=self.guarded, args=(name,), daemon=True)
                running[name].start()
            time.sleep(10)
        failed = [name for name in self.plan if self.done(name, "failed")]
        self.script("teardown.sh", "sh7", "--all")
        with open(os.path.join(self.root, "summary.json"), "w") as handle:
            json.dump({"sha": self.args.sha, "failed": failed}, handle)
        self.log("campaign", f"DONE, failed: {failed or 'none'}")
        return 1 if failed else 0


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--results", required=True, help="Where results and state are kept")
    parser.add_argument("--sha", required=True, help="Full commit every cluster runs")
    parser.add_argument("--branch", required=True, help="Pushed branch containing that commit")
    parser.add_argument("--scripts", default=os.path.dirname(os.path.abspath(__file__)))
    parser.add_argument("--profile", default="medium")
    parser.add_argument("--corpus", default="synthetic")
    parser.add_argument("--first-rep", type=int, default=0, dest="first_rep",
                        help="Sharded runs only: number repetitions from here")
    parser.add_argument("--deployments", type=lambda text: text.split(","), default=None,
                        help="Comma-separated clusters to run (default: the whole plan)")
    parser.add_argument("--experiments", type=lambda text: text.split(","), default=None,
                        help="Comma-separated experiments to run on them (default: all)")
    return Campaign(parser.parse_args()).run()


if __name__ == "__main__":
    raise SystemExit(main())
