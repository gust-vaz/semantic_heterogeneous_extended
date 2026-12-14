"""The campaign scheduler's decisions, offline. No test here touches GCP."""
import importlib.util
import os

SPEC = importlib.util.spec_from_file_location(
    "gcp_campaign", os.path.join("deploy", "gcp", "campaign.py"))
campaign = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(campaign)


def test_only_the_control_vm_holds_an_external_ip():
    assert {name: campaign.ips(name) for name in campaign.PLAN} == {name: 1 for name in campaign.PLAN}


def test_every_deployment_counts_its_e2_vcpus():
    assert {name: campaign.cpus(name) for name in campaign.PLAN} == {
        "rs5": 14, "single": 6, "rs3": 10, "sh1": 6, "sh4": 12, "sh7": 18}


def test_the_plan_runs_every_experiment_of_both_series():
    for name in ("single", "rs3", "rs5"):
        assert campaign.PLAN[name] == ["b1", "b2", "b3", "b4"]
    for name in ("sh1", "sh4", "sh7"):
        assert campaign.PLAN[name] == ["s1", "s3", "s4", "s5"]   # s2 rides along with s1


def test_starts_as_many_as_fit_in_plan_order():
    # 24 E2 vCPUs: rs5 (14) + single (6) = 20; rs3 (10) no longer fits
    assert campaign.fitting(list(campaign.PLAN), []) == ["rs5", "single"]


def test_a_small_deployment_fills_the_gap_a_large_one_cannot_use():
    assert campaign.fitting(["sh7", "sh1"], ["sh4"]) == ["sh1"]   # sh7 (18) does not fit beside sh4 (12)


def test_never_exceeds_the_cpu_budget():
    assert campaign.fitting(["sh7"], ["sh4"]) == []
    assert campaign.fitting(["sh1", "sh7"], ["sh4"]) == ["sh1"]
    assert campaign.fitting(["sh7", "sh1"], []) == ["sh7", "sh1"]   # 18 + 6 = 24


def test_a_larger_quota_runs_every_shard_cluster_at_once():
    assert campaign.fitting(["sh1", "sh4", "sh7"], [], cpu_budget=36) == ["sh1", "sh4", "sh7"]


def test_never_exceeds_the_ip_budget_left_after_the_nat():
    many = ["sh1"] * 10
    assert len(campaign.fitting(many, [], cpu_budget=1000)) == campaign.IP_BUDGET - campaign.NAT_IPS


def test_the_largest_cluster_runs_alone_once_everything_else_is_done():
    assert campaign.fitting(["sh7"], []) == ["sh7"]


def test_the_full_plan_is_the_default():
    assert campaign.select_plan(None, None) == campaign.PLAN


def test_a_campaign_can_run_a_subset_of_clusters_and_experiments():
    plan = campaign.select_plan(["sh4", "sh1"], ["s3", "s1"])
    # plan order is kept, whatever order the flags were given in
    assert plan == {"sh1": ["s1", "s3"], "sh4": ["s1", "s3"]}


def test_a_cluster_with_nothing_left_to_run_is_dropped():
    assert campaign.select_plan(["sh4", "rs3"], ["s1"]) == {"sh4": ["s1"]}


def test_an_unknown_cluster_or_experiment_is_refused():
    import pytest
    with pytest.raises(ValueError):
        campaign.select_plan(["sh9"], None)
    with pytest.raises(ValueError):
        campaign.select_plan(None, ["s9"])
