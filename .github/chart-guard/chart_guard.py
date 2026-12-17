#!/usr/bin/env python3
"""chart-guard: decide whether a helm-charts pull request can merge on its own.

Merging to master publishes the chart (release.yaml), and Kargo picks the new version up as
Freight, so a chart change reaches environments without another review. The rules below keep
the self-service lane to the shape every DIGIT service chart already has.

Verdicts (strictest wins): auto | devops | fail. Policy: policy.yaml next to this file.
Nothing from the pull request is executed: files are read with `git show` and parsed with
yaml.SafeLoader. Docs: docs/pr-guardrails/README.md on DIGIT-DevOps unified-dev.
"""
from __future__ import annotations

import argparse
import fnmatch
import json
import math
import re
import subprocess
import sys
from dataclasses import dataclass, field

import yaml

ORDER = {"auto": 0, "devops": 1, "fail": 2}
ONE_LINE_TEMPLATE = re.compile(r'^\s*\{\{-?\s*(template|include)\s+"common\.[A-Za-z0-9_.]+"\s+\.\s*-?\}\}\s*$')
SECRET_VALUE_RES = [
    re.compile(r"AKIA[0-9A-Z]{16}"),
    re.compile(r"-----BEGIN [A-Z ]*PRIVATE KEY-----"),
    re.compile(r"gh[pousr]_[A-Za-z0-9]{36,}"),
    re.compile(r"github_pat_[A-Za-z0-9_]{40,}"),
    re.compile(r"xox[baprs]-[A-Za-z0-9-]{10,}"),
    re.compile(r"AccountKey=[A-Za-z0-9+/=]{40,}"),
]
CHART_DIR = re.compile(r"^charts/digit3/([^/]+)/([^/]+)/(.+)$")


def mem_bytes(v):
    if v in (None, ""):
        return None
    m = re.fullmatch(r"([0-9.]+)\s*(Ki|Mi|Gi|Ti|k|M|G|T)?", str(v).strip().strip('"'))
    if not m:
        return math.nan
    return float(m.group(1)) * {None: 1, "Ki": 1024, "Mi": 1024**2, "Gi": 1024**3, "Ti": 1024**4,
                                "k": 1e3, "M": 1e6, "G": 1e9, "T": 1e12}[m.group(2)]


def cpu_milli(v):
    if v in (None, ""):
        return None
    m = re.fullmatch(r"([0-9.]+)\s*(m)?", str(v).strip().strip('"'))
    if not m:
        return math.nan
    return float(m.group(1)) * (1 if m.group(2) else 1000)


def walk(o, prefix=()):
    if isinstance(o, dict):
        for k, v in o.items():
            yield from walk(v, prefix + (str(k),))
    else:
        yield prefix, o


def ydiff(a, b):
    A = dict(walk(a)) if a is not None else {}
    B = dict(walk(b)) if b is not None else {}
    for k in sorted(set(A) | set(B)):
        if k not in A:
            yield "add", k, None, B[k]
        elif k not in B:
            yield "del", k, A[k], None
        elif A[k] != B[k]:
            yield "chg", k, A[k], B[k]


@dataclass
class Finding:
    level: str
    rule: str
    file: str
    msg: str


@dataclass
class Result:
    findings: list = field(default_factory=list)
    charts: set = field(default_factory=set)

    def add(self, *a):
        self.findings.append(Finding(*a))

    @property
    def verdict(self):
        return max((f.level for f in self.findings), key=ORDER.get, default="auto")


class Repo:
    def __init__(self, path):
        self.path = path

    def git(self, *a):
        return subprocess.run(["git", "-C", self.path, *a], check=True, capture_output=True, text=True).stdout

    def raw(self, sha, path):
        r = subprocess.run(["git", "-C", self.path, "show", f"{sha}:{path}"], capture_output=True)
        return r.stdout.decode("utf-8", "replace") if r.returncode == 0 else None

    def load(self, sha, path):
        t = self.raw(sha, path)
        if t is None:
            return None, None
        try:
            return yaml.safe_load(t), None
        except yaml.YAMLError as e:
            return None, str(e).splitlines()[0]

    def ls(self, sha, prefix):
        return self.git("ls-tree", "-r", "--name-only", sha, "--", prefix).splitlines()


class ChartGuard:
    def __init__(self, repo, policy, base, head):
        self.repo, self.p, self.head = repo, policy, head
        self.base = repo.git("merge-base", base, head).strip()
        self.r = Result()
        self._sib = {}

    def protected(self, module, chart):
        return module in self.p["protected_modules"] or \
            any(fnmatch.fnmatchcase(chart, pat) for pat in self.p["protected_charts"])

    def sensitive(self, path):
        if re.search(self.p.get("sensitive_exempt_pattern", r"$^"), path.split(".")[-1], re.I):
            return False  # names of Secrets / keys / Kafka topics, not their values
        return bool(re.search(re.sub(r"\s+", "", self.p["sensitive_key_pattern"]), path, re.I))

    def run(self):
        changes = [l.split("\t", 1) for l in self.repo.git("diff", "--name-status", "--no-renames", f"{self.base}...{self.head}").splitlines()]
        if len(changes) > self.p["limits"]["max_files"]:
            self.r.add("devops", "size", "-", f"{len(changes)} files changed (self-service limit {self.p['limits']['max_files']}).")
        by_chart = {}
        for st, path in changes:
            self._secrets(path)
            m = CHART_DIR.match(path)
            if path == "licences.yaml":
                self._licences(path)
            elif m:
                by_chart.setdefault((m.group(1), m.group(2)), []).append((st[0], m.group(3), path))
            else:
                self.r.add("devops", "path", path, "Not a chart file: repository config, workflows and helmfiles are DevOps-reviewed.")
        if len(by_chart) > self.p["limits"]["max_charts"]:
            self.r.add("devops", "size", "-", f"{len(by_chart)} charts changed (self-service limit {self.p['limits']['max_charts']}).")
        for (module, chart), files in sorted(by_chart.items()):
            self.r.charts.add(f"{module}/{chart}")
            self._chart(module, chart, files)
        if not changes:
            self.r.add("devops", "empty", "-", "No file changes found.")
        return self.r

    # ------------------------------------------------------------------------------
    def _secrets(self, path):
        strip = lambda t: "\n".join(l for l in (t or "").splitlines() if not l.lstrip().startswith("#"))
        new, old = strip(self.repo.raw(self.head, path)), strip(self.repo.raw(self.base, path))
        for rx in SECRET_VALUE_RES:
            if set(rx.findall(new)) - set(rx.findall(old)):
                self.r.add("fail", "secret", path, "Looks like a credential was added in plain text.")

    def _licences(self, path):
        a, _ = self.repo.load(self.base, path)
        b, err = self.repo.load(self.head, path)
        if err:
            self.r.add("fail", "yaml", path, f"Does not parse: {err}")
            return
        a, b = a or {}, b or {}
        added = set(b.get("first_party") or []) - set(a.get("first_party") or [])
        rest_a = {k: v for k, v in a.items() if k != "first_party"}
        rest_b = {k: v for k, v in b.items() if k != "first_party"}
        if rest_a != rest_b or set(a.get("first_party") or []) - set(b.get("first_party") or []):
            self.r.add("devops", "licences", path, "Changes third-party licence entries (DevOps checks the licence).")
        for c in sorted(added):
            parts = c.split("/")
            if len(parts) == 3 and parts[0] == "digit3" and not self.protected(parts[1], parts[2]):
                self.r.add("auto", "licences", path, f"Registers first-party chart `{c}`.")
            else:
                self.r.add("devops", "licences", path, f"Registers `{c}` as first-party (platform / third-party area).")

    def _chart(self, module, chart, files):
        base_dir = f"charts/digit3/{module}/{chart}"
        is_new = self.repo.raw(self.base, f"{base_dir}/Chart.yaml") is None
        label = f"{module}/{chart}"
        if self.protected(module, chart):
            self.r.add("devops", "protected", base_dir, f"`{label}` is platform / backbone / analytics / security / open-source.")
            return
        if any(st == "D" for st, _, _ in files):
            self.r.add("devops", "delete", base_dir, f"Deletes files from `{label}`.")
        rels = {rel for _, rel, _ in files}
        for st, rel, path in files:
            if rel == "README.md":
                self.r.add("auto", "docs", path, "README")
            elif rel == "Chart.yaml":
                self._chart_yaml(path, is_new, label)
            elif rel == "values.yaml":
                self._values(path, module, chart, is_new)
            elif re.fullmatch(r"templates/[^/]+\.(yaml|tpl)", rel):
                text = self.repo.raw(self.head, path) or ""
                body = re.sub(r"\{\{-?\s*/\*.*?\*/\s*-?\}\}", "", text, flags=re.S)  # {{/* comments */}}
                body = "\n".join(l for l in body.splitlines() if l.strip() and not l.lstrip().startswith("#"))
                if ONE_LINE_TEMPLATE.match(body.strip()):
                    self.r.add("auto", "template", path, "One-line common template.")
                else:
                    self.r.add("devops", "template", path, "Templates must be a single `{{- template \"common.<kind>\" . -}}` line; custom manifests are DevOps-reviewed.")
            elif rel == "values.schema.json":
                self.r.add("auto", "schema", path, "Values schema.")
            else:
                self.r.add("devops", "path", path, f"`{rel}` is not part of the standard chart layout.")
        if is_new:
            if not {"Chart.yaml", "values.yaml"} <= rels:
                self.r.add("devops", "new-chart", base_dir, "A new chart needs Chart.yaml and values.yaml.")
            elif not any(f.level != "auto" and f.file.startswith(base_dir) for f in self.r.findings):
                self.r.add("auto", "new-chart", base_dir, f"New chart `{label}` follows the standard DIGIT service chart layout.")

    def _chart_yaml(self, path, is_new, label):
        a, _ = self.repo.load(self.base, path)
        b, err = self.repo.load(self.head, path)
        if err or not isinstance(b, dict):
            self.r.add("fail", "yaml", path, f"Chart.yaml does not parse: {err}")
            return
        deps = b.get("dependencies") or []
        ok_deps = all(d.get("name") == "common" and d.get("repository") == self.p["common_repository"] for d in deps)
        if not ok_deps:
            self.r.add("devops", "dependency", path, "Depends on a chart other than DIGIT `common` (third-party code).")
        if is_new:
            if b.get("apiVersion") != "v2" or b.get("type", "application") != "application" or b.get("name") != path.split("/")[-2]:
                self.r.add("devops", "new-chart", path, "Chart.yaml must be apiVersion v2, type application, name = folder name.")
            return
        a = a or {}
        for op, p, ov, nv in ydiff({k: v for k, v in a.items() if k != "dependencies"},
                                   {k: v for k, v in b.items() if k != "dependencies"}):
            key = ".".join(p)
            if key in ("version", "appVersion", "description"):
                if key == "appVersion" and str(nv).strip().lower() in ("latest", "master", "main", "develop"):
                    self.r.add("fail", "tag", path, f"appVersion `{nv}` is a moving tag.")
                else:
                    self.r.add("auto", "chart", path, f"{key} {ov} → {nv}")
            else:
                self.r.add("devops", "chart", path, f"{op} `{key}` in Chart.yaml.")
        old_common = {d.get("name"): str(d.get("version")) for d in a.get("dependencies") or []}.get("common")
        new_common = {d.get("name"): str(d.get("version")) for d in deps}.get("common")
        if ok_deps and old_common != new_common:
            same_major = old_common and new_common and old_common.split(".")[0] == new_common.split(".")[0]
            self.r.add("auto" if same_major else "devops", "dependency", path, f"common {old_common} → {new_common}")

    def _siblings(self, module, chart):
        """(key paths, {(key path, value)}) used by the other charts of the module."""
        if (module, chart) not in self._sib:
            paths, pairs = set(), set()
            for f in self.repo.ls(self.base, f"charts/digit3/{module}"):
                if f.endswith("/values.yaml") and f.count("/") == 4 and f.split("/")[3] != chart:
                    v, _ = self.repo.load(self.base, f)
                    for p, val in walk(v or {}):
                        paths.add(".".join(p))
                        pairs.add((".".join(p), json.dumps(val, sort_keys=True, default=str)))
            self._sib[(module, chart)] = (paths, pairs)
        return self._sib[(module, chart)]

    def _values(self, path, module, chart, is_new):
        a, _ = self.repo.load(self.base, path)
        b, err = self.repo.load(self.head, path)
        if err:
            self.r.add("fail", "yaml", path, f"values.yaml does not parse: {err}")
            return
        a, b = (a or {}), (b or {})
        if not isinstance(b, dict):
            self.r.add("fail", "yaml", path, "values.yaml is not a map.")
            return
        repo_new = ((b.get("image") or {}).get("repository"))
        # A bare name ("employee") is resolved against the global DIGIT registry.
        if repo_new and "/" in str(repo_new) and not any(fnmatch.fnmatchcase(str(repo_new), p) for p in self.p["image_repositories"]):
            self.r.add("devops", "image", path, f"image.repository `{repo_new}` is outside the allowed registries.")
        self._annotations(path, b)
        self._resources(path, a if not is_new else None, b)
        siblings, pairs = self._siblings(module, chart)
        for op, p, ov, nv in ydiff(None if is_new else a, b):
            key = ".".join(p)
            if key in ("service.additionalAnnotations", "image.repository") or key.startswith(("resources", "memory_", "cpu_")) or key in ("replicas", "heap"):
                continue
            same_as_sibling = op != "del" and (key, json.dumps(nv, sort_keys=True, default=str)) in pairs
            if self.sensitive(key) and not same_as_sibling:
                self.r.add("devops", "sensitive", path, f"`{key}` is security / exposure / data related.")
            elif is_new and p[0] in self.p["structural_keys"] and siblings and key not in siblings:
                self.r.add("devops", "new-pattern", path, f"`{key}` is chart structure no other `{module}` chart uses.")
            elif not is_new and op == "del" and p[0] in self.p["structural_keys"]:
                self.r.add("devops", "delete-key", path, f"Removes `{key}`.")
            elif not is_new:
                self.r.add("auto", "values", path, f"{op} `{key}`")

    def _annotations(self, path, values):
        ann = (values.get("service") or {}).get("additionalAnnotations")
        if not ann:
            return
        try:
            parsed = yaml.safe_load(ann) if isinstance(ann, str) else ann
        except yaml.YAMLError:
            parsed = None
        if not isinstance(parsed, dict) or set(parsed) - {"gateway/route-auth"} or str(parsed.get("gateway/route-auth")) != "protected":
            self.r.add("devops", "exposure", path, "Gateway annotations other than `gateway/route-auth: protected` (open paths change what is public).")

    def _res(self, v):
        res = v.get("resources")
        if isinstance(res, str):
            try:
                res = yaml.safe_load(res)
            except yaml.YAMLError:
                res = None
        res = res if isinstance(res, dict) else {}
        lim, req = res.get("limits") or {}, res.get("requests") or {}
        d = self.p["resources"]["chart_defaults"]
        rep = v.get("replicas", 1)
        rep = rep if isinstance(rep, int) else 1
        return rep, {
            "mem_lim": mem_bytes(lim.get("memory") or v.get("memory_limits") or d["memory_limits"]),
            "mem_req": mem_bytes(req.get("memory") or v.get("memory_requests") or d["memory_requests"]),
            "cpu_lim": cpu_milli(lim.get("cpu") or v.get("cpu_limits") or d["cpu_limits"]),
            "cpu_req": cpu_milli(req.get("cpu") or v.get("cpu_requests") or d["cpu_requests"]),
        }

    def _resources(self, path, old, new):
        rp = self.p["resources"]
        rn, n = self._res(new)
        if any(isinstance(x, float) and math.isnan(x) for x in n.values()):
            self.r.add("fail", "resources", path, "A CPU or memory value is not a Kubernetes quantity.")
            return
        if n["mem_req"] > n["mem_lim"] or n["cpu_req"] > n["cpu_lim"]:
            self.r.add("fail", "resources", path, "A request is larger than its limit.")
        if old is None:
            ns = rp["new_chart"]
            if n["mem_lim"] > mem_bytes(ns["memory_limit"]) or n["cpu_lim"] > cpu_milli(ns["cpu_limit"]) or rn > ns["replicas"]:
                self.r.add("devops", "new-chart-size", path, f"Default size is above the self-service size ({ns['memory_limit']}, {ns['cpu_limit']} CPU, {ns['replicas']} replica).")
            return
        ro, o = self._res(old)
        d = {k: rn * n[k] - ro * o[k] for k in n}
        if not any(d.values()):
            return
        mx_m, mx_c = mem_bytes(rp["max_increase"]["memory"]), cpu_milli(rp["max_increase"]["cpu"])
        if d["mem_lim"] > mx_m or d["mem_req"] > mx_m or d["cpu_lim"] > mx_c or d["cpu_req"] > mx_c:
            self.r.add("devops", "resource-increase", path, f"Default resources grow beyond +{rp['max_increase']['memory']} / +{rp['max_increase']['cpu']} (every environment inherits chart defaults).")
        else:
            self.r.add("auto", "resources", path, "Default resources within self-service limits.")


ICON = {"auto": "✅", "devops": "👀", "fail": "⛔"}
HEAD = {"auto": "Self-service: this PR can merge automatically", "devops": "Needs DevOps review", "fail": "Blocked: fix the errors below"}


def report_md(res, mode):
    v = res.verdict
    out = ["<!-- chart-guard -->", f"### {ICON[v]} chart-guard: {HEAD[v]}", ""]
    if v == "auto":
        out.append("Merges automatically once required checks pass." if mode == "enforce" else "_Report-only mode: a DevOps owner still merges._")
    elif v == "fail":
        out.append("Fix the ⛔ items and push again. DevOps can override with the `chart-guard/override` label.")
    out += ["", f"mode `{mode}` · charts: " + ", ".join(f"`{c}`" for c in sorted(res.charts)), "",
            "| | Rule | File | Detail |", "|---|---|---|---|"]
    for f in sorted(res.findings, key=lambda f: -ORDER[f.level])[:60]:
        out.append(f"| {ICON[f.level]} | {f.rule} | `{f.file}` | {f.msg.replace('|', '/')} |")
    out += ["", "How this works: `docs/pr-guardrails/README.md` on DIGIT-DevOps `unified-dev`."]
    return "\n".join(out)


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--repo", default=".")
    ap.add_argument("--policy", required=True)
    ap.add_argument("--base", required=True)
    ap.add_argument("--head", required=True)
    ap.add_argument("--json")
    ap.add_argument("--md")
    a = ap.parse_args(argv)
    pol = yaml.safe_load(open(a.policy))
    res = ChartGuard(Repo(a.repo), pol, a.base, a.head).run()
    out = {"verdict": res.verdict, "mode": pol.get("mode", "report"), "charts": sorted(res.charts),
           "findings": [f.__dict__ for f in res.findings]}
    if a.json:
        json.dump(out, open(a.json, "w"), indent=2)
    if a.md:
        open(a.md, "w").write(report_md(res, out["mode"]))
    print(json.dumps({k: out[k] for k in ("verdict", "mode", "charts")}))


if __name__ == "__main__":
    sys.exit(main())
