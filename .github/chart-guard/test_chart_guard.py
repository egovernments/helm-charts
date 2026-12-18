"""Unit tests for chart-guard. Run: python3 -m pytest .github/chart-guard -q"""
import os
import subprocess
import textwrap

import pytest
import yaml

from chart_guard import ChartGuard, Repo

HERE = os.path.dirname(os.path.abspath(__file__))
POLICY = yaml.safe_load(open(os.path.join(HERE, "policy.yaml")))
C = "charts/digit3/core"

CHART = """
apiVersion: v2
name: {name}
type: application
version: 3.0.0
appVersion: "master-aaaaaaa"
dependencies:
  - name: common
    version: 3.1.2
    repository: https://helm.digit.org/digit3/common
"""
VALUES = """
replicas: 1
image:
  repository: {name}
ingress:
  enabled: true
  gateway: true
  context: {name}
service:
  additionalAnnotations: |
    gateway/route-auth: protected
resources: |
  requests: {{cpu: 50m, memory: 256Mi}}
  limits: {{cpu: 300m, memory: 512Mi}}
tenant-migration-token-url: http://keycloak.core-3-0:8080/realms/master/protocol/openid-connect/token
feature-x: "false"
"""
TPL = {"deployment": '{{- template "common.deployment" . -}}\n', "service": '{{- template "common.service" . -}}\n',
       "ingress": '# ingress.yaml\n{{- template "common.ingress" . -}}\n'}


def chart(name, values=None, chart_yaml=None, templates=None):
    files = {f"{C}/{name}/Chart.yaml": chart_yaml or CHART.format(name=name),
             f"{C}/{name}/values.yaml": values or VALUES.format(name=name)}
    for t, body in (templates or TPL).items():
        files[f"{C}/{name}/templates/{t}.yaml"] = body
    return files


def sh(cwd, *a):
    return subprocess.run(a, cwd=cwd, check=True, capture_output=True, text=True).stdout.strip()


@pytest.fixture
def judge(tmp_path):
    sh(tmp_path, "git", "init", "-q", "-b", "master")
    sh(tmp_path, "git", "config", "user.email", "t@example.org")
    sh(tmp_path, "git", "config", "user.name", "t")

    def write(files):
        for p, t in files.items():
            f = tmp_path / p
            if t is None:
                f.unlink()
                continue
            f.parent.mkdir(parents=True, exist_ok=True)
            f.write_text(textwrap.dedent(t))
        sh(tmp_path, "git", "add", "-A")
        sh(tmp_path, "git", "commit", "-q", "--allow-empty", "-m", "c")
        return sh(tmp_path, "git", "rev-parse", "HEAD")

    base = write({**chart("account"), **chart("billing"), "licences.yaml": "first_party:\n- digit3/core/account\n- digit3/core/billing\nthird_party: {}\n"})

    def run(files):
        sh(tmp_path, "git", "checkout", "-q", base)
        sh(tmp_path, "git", "checkout", "-q", "-B", "pr")
        return ChartGuard(Repo(str(tmp_path)), POLICY, base, write(files)).run()

    return run


def test_new_standard_chart_is_auto(judge):
    lic = "first_party:\n- digit3/core/account\n- digit3/core/billing\n- digit3/core/vc\nthird_party: {}\n"
    r = judge({**chart("vc"), "licences.yaml": lic})
    assert r.verdict == "auto", [f for f in r.findings if f.level != "auto"]


def test_new_chart_with_custom_template_needs_devops(judge):
    r = judge(chart("vc", templates={**TPL, "job": "apiVersion: batch/v1\nkind: Job\n"}))
    assert r.verdict == "devops"


def test_new_chart_opening_paths_needs_devops(judge):
    v = VALUES.format(name="vc").replace("gateway/route-auth: protected", 'gateway/open-paths: "/vc/.*"')
    assert judge(chart("vc", values=v)).verdict == "devops"


def test_new_chart_third_party_dependency_needs_devops(judge):
    cy = CHART.format(name="vc") + "  - name: redis\n    version: 1.0.0\n    repository: https://charts.bitnami.com/bitnami\n"
    assert judge(chart("vc", chart_yaml=cy)).verdict == "devops"


def test_appversion_bump_is_auto(judge):
    r = judge({f"{C}/account/Chart.yaml": CHART.format(name="account").replace("master-aaaaaaa", "master-bbbbbbb")})
    assert r.verdict == "auto"


def test_moving_appversion_fails(judge):
    r = judge({f"{C}/account/Chart.yaml": CHART.format(name="account").replace("master-aaaaaaa", "latest")})
    assert r.verdict == "fail"


def test_plain_value_change_is_auto(judge):
    r = judge({f"{C}/account/values.yaml": VALUES.format(name="account").replace('feature-x: "false"', 'feature-x: "true"')})
    assert r.verdict == "auto"


def test_auth_value_change_needs_devops(judge):
    r = judge({f"{C}/account/values.yaml": VALUES.format(name="account").replace("realms/master", "realms/other")})
    assert r.verdict == "devops"


def test_resource_increase_over_cap_needs_devops(judge):
    r = judge({f"{C}/account/values.yaml": VALUES.format(name="account").replace("memory: 512Mi}", "memory: 2Gi}")})
    assert r.verdict == "devops"


def test_backbone_chart_needs_devops(judge):
    files = {k.replace("/core/", "/backbone/"): v for k, v in chart("redis").items()}
    assert judge(files).verdict == "devops"


def test_workflow_change_needs_devops(judge):
    assert judge({".github/workflows/x.yaml": "on: push\n"}).verdict == "devops"


def test_private_key_fails(judge):
    v = VALUES.format(name="account") + 'tls-key: "-----BEGIN RSA PRIVATE KEY-----"\n'
    assert judge({f"{C}/account/values.yaml": v}).verdict == "fail"


def rules_at(res, level):
    return {f.rule for f in res.findings if f.level == level}


def test_deleting_a_whole_chart_needs_devops_and_never_fails(judge):
    files = {p: None for p in chart("billing")}
    res = judge(files)
    assert res.verdict == "devops", res.findings
    assert not any("does not parse" in f.msg for f in res.findings)


def test_deleting_one_template_does_not_fail(judge):
    res = judge({f"{C}/account/templates/ingress.yaml": None})
    assert res.verdict == "devops" and "fail" not in {f.level for f in res.findings}, res.findings


def test_same_chart_name_in_another_module_needs_devops(judge):
    lpms = {p.replace("/core/", "/lpms/"): t for p, t in chart("account").items()}
    res = judge(lpms)
    assert "duplicate" in rules_at(res, "devops"), res.findings


def test_same_image_under_another_name_needs_devops(judge):
    lpms = {p.replace("/core/", "/lpms/").replace("/account/", "/lpms-account/"): t
            for p, t in chart("account").items()}
    lpms = {p: (t.replace("name: account", "name: lpms-account") if p.endswith("Chart.yaml") else t) for p, t in lpms.items()}
    res = judge(lpms)
    assert "duplicate" in rules_at(res, "devops"), res.findings


def test_unique_chart_in_another_module_is_not_a_duplicate(judge):
    lpms = {p.replace("/core/", "/lpms/"): t for p, t in chart("permits").items()}
    res = judge(lpms)
    assert "duplicate" not in rules_at(res, "devops"), res.findings


def test_new_secret_reference_in_chart_defaults_needs_devops(judge):
    v = VALUES.format(name="account") + "extraEnv:\n  java:\n  - name: VAULT_ROLE_ID\n    valueFrom:\n      secretKeyRef: {name: vault-approle, key: role-id}\n"
    res = judge({f"{C}/account/values.yaml": v})
    assert "secret-ref" in rules_at(res, "devops"), res.findings
