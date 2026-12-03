"""T059: static manifest/partition rendering assertions
(plan.md "Kubernetes / Multi-Replica Operating Model", SC-020).

These tests never apply manifests or touch a cluster — they parse the
checked-in YAML/Jinja2 text directly (syntax/static evidence class only).
"""

from __future__ import annotations

import re
from pathlib import Path

import pytest
import yaml

REPO_ROOT = Path(__file__).resolve().parents[2]
DEPLOYMENT_TEMPLATE = REPO_ROOT / "deployment.yaml.j2"
SHARD_TEMPLATE = REPO_ROOT / "deploy" / "redfish-exporter-shard.yaml.j2"

# The example values the manifest previously hard-coded — used here only to
# reproduce the exact same rendered manifest for the existing assertions
# below; the template itself has no default and fails to render without them.
_DEFAULT_PROMETHEUS_NAMESPACE_LABEL = "monitoring"
_DEFAULT_PROMETHEUS_POD_LABEL = "prometheus"


def _load_all_docs(text: str) -> list[dict]:
    return [d for d in yaml.safe_load_all(text) if d]


def _render_template(path: Path, **params):
    jinja2 = pytest.importorskip("jinja2")
    env = jinja2.Environment(undefined=jinja2.StrictUndefined)
    template = env.from_string(path.read_text(encoding="utf-8"))
    return template.render(**params), jinja2


def _render_shard_template(**params) -> str:
    rendered, _ = _render_template(SHARD_TEMPLATE, **params)
    return rendered


def _render_default_deployment_template(**params) -> str:
    rendered, _ = _render_template(DEPLOYMENT_TEMPLATE, **params)
    return rendered


class TestDefaultDeploymentManifest:
    def setup_method(self) -> None:
        self.rendered_text = _render_default_deployment_template(
            prometheus_namespace_label=_DEFAULT_PROMETHEUS_NAMESPACE_LABEL,
            prometheus_pod_label=_DEFAULT_PROMETHEUS_POD_LABEL,
        )
        self.docs = _load_all_docs(self.rendered_text)
        self.by_kind = {d.get("kind"): d for d in self.docs}

    def test_rendering_without_prometheus_selector_fails_not_silently_defaults(self) -> None:
        """An operator who forgets to pass the real Prometheus selector must
        see rendering fail, not get a manifest that quietly opens ingress to
        an example `monitoring`/`prometheus` label pair that may not exist,
        or may belong to something else, in their cluster."""
        jinja2 = pytest.importorskip("jinja2")
        env = jinja2.Environment(undefined=jinja2.StrictUndefined)
        template = env.from_string(DEPLOYMENT_TEMPLATE.read_text(encoding="utf-8"))
        with pytest.raises(jinja2.UndefinedError):
            template.render()

    def test_deployment_is_single_replica(self) -> None:
        assert self.by_kind["Deployment"]["spec"]["replicas"] == 1

    def test_worker_arg_is_exactly_one(self) -> None:
        container = self.by_kind["Deployment"]["spec"]["template"]["spec"]["containers"][0]
        args = container["args"]
        idx = args.index("--workers")
        assert args[idx + 1] == "1"

    def test_resources_are_bounded_with_expected_defaults(self) -> None:
        container = self.by_kind["Deployment"]["spec"]["template"]["spec"]["containers"][0]
        resources = container["resources"]
        assert resources["requests"] == {"cpu": "100m", "memory": "128Mi"}
        assert resources["limits"] == {"cpu": "1", "memory": "1Gi"}

    def test_readiness_and_liveness_probes_are_tcp_on_service_port(self) -> None:
        container = self.by_kind["Deployment"]["spec"]["template"]["spec"]["containers"][0]
        assert container["readinessProbe"]["tcpSocket"]["port"] == 9814
        assert container["livenessProbe"]["tcpSocket"]["port"] == 9814

    def test_profile_is_secret_mounted_read_only_mode_0440(self) -> None:
        volume = self.by_kind["Deployment"]["spec"]["template"]["spec"]["volumes"][0]
        assert "secret" in volume
        assert volume["secret"]["defaultMode"] == 0o440
        mount = self.by_kind["Deployment"]["spec"]["template"]["spec"]["containers"][0]["volumeMounts"][0]
        assert mount["readOnly"] is True

    def test_container_security_context_is_hardened(self) -> None:
        container = self.by_kind["Deployment"]["spec"]["template"]["spec"]["containers"][0]
        security_context = container["securityContext"]
        assert security_context["runAsNonRoot"] is True
        assert security_context["allowPrivilegeEscalation"] is False
        assert security_context["readOnlyRootFilesystem"] is True
        assert security_context["capabilities"]["drop"] == ["ALL"]
        # Fixed, verifiable identity matching the image's Dockerfile `USER`,
        # never an arbitrary UID/GID chosen only to satisfy a scanner.
        assert security_context["runAsUser"] == 10001
        assert security_context["runAsGroup"] == 10001

    def test_pod_fsgroup_matches_container_runas_group_for_secret_read_access(self) -> None:
        pod_spec = self.by_kind["Deployment"]["spec"]["template"]["spec"]
        container = pod_spec["containers"][0]
        assert pod_spec["securityContext"]["fsGroup"] == container["securityContext"]["runAsGroup"]

    def test_tmp_emptydir_mounted_for_writable_paths(self) -> None:
        container = self.by_kind["Deployment"]["spec"]["template"]["spec"]["containers"][0]
        mounts = {m["mountPath"]: m for m in container["volumeMounts"]}
        assert "/tmp" in mounts
        volumes = {v["name"]: v for v in self.by_kind["Deployment"]["spec"]["template"]["spec"]["volumes"]}
        tmp_volume_name = mounts["/tmp"]["name"]
        assert "emptyDir" in volumes[tmp_volume_name]

    def test_no_inline_secret_data_anywhere_in_manifest(self) -> None:
        text = self.rendered_text
        for doc in self.docs:
            if doc.get("kind") == "Secret":
                pytest.fail("deployment.yaml.j2 must not define an inline Secret with data/stringData")
        assert "stringData" not in text
        assert re.search(r"^\s*data:\s*$", text, re.MULTILINE) is None

    def test_network_policy_restricts_ingress_to_prometheus_selector(self) -> None:
        policy = self.by_kind["NetworkPolicy"]
        rule = policy["spec"]["ingress"][0]
        peer = rule["from"][0]
        assert "namespaceSelector" in peer
        assert "podSelector" in peer
        assert rule["ports"] == [{"protocol": "TCP", "port": 9814}]

    def test_network_policy_selector_reflects_the_rendered_parameters(self) -> None:
        """The rendered selector must actually be the value passed at render
        time — not a value the template happens to fall back to on its own —
        proving the parameterization is real, not cosmetic."""
        rendered = _render_default_deployment_template(
            prometheus_namespace_label="a-totally-different-namespace",
            prometheus_pod_label="a-totally-different-pod-label",
        )
        docs = _load_all_docs(rendered)
        policy = {d.get("kind"): d for d in docs}["NetworkPolicy"]
        peer = policy["spec"]["ingress"][0]["from"][0]
        assert peer["namespaceSelector"]["matchLabels"]["name"] == "a-totally-different-namespace"
        assert peer["podSelector"]["matchLabels"]["app"] == "a-totally-different-pod-label"

    def test_network_policy_rejects_other_ingress_peers_by_omission(self) -> None:
        policy = self.by_kind["NetworkPolicy"]
        # Exactly one `from` peer entry (the Prometheus selector) — no
        # wildcard/empty peer that would admit arbitrary ingress.
        rule = policy["spec"]["ingress"][0]
        assert len(rule["from"]) == 1

    def test_service_exposes_only_the_metrics_port(self) -> None:
        service = self.by_kind["Service"]
        ports = service["spec"]["ports"]
        assert len(ports) == 1
        assert ports[0]["port"] == 9814
        assert ports[0]["targetPort"] == 9814

    def test_egress_policy_permits_arbitrary_bmc_ips_on_tcp_443_only(self) -> None:
        policy = self.by_kind["NetworkPolicy"]
        assert "Egress" in policy["spec"]["policyTypes"]
        egress_rules = policy["spec"]["egress"]
        assert len(egress_rules) == 1
        rule = egress_rules[0]
        assert rule["ports"] == [{"protocol": "TCP", "port": 443}]
        cidrs = {peer["ipBlock"]["cidr"] for peer in rule["to"]}
        assert cidrs == {"0.0.0.0/0", "::/0"}  # any literal IP target, no CIDR allow-list

    def test_egress_policy_does_not_permit_other_ports(self) -> None:
        policy = self.by_kind["NetworkPolicy"]
        for rule in policy["spec"]["egress"]:
            for port_spec in rule["ports"]:
                assert port_spec["port"] == 443


class TestShardTemplateRenderingN1:
    def setup_method(self) -> None:
        rendered = _render_shard_template(
            generation="g2",
            shard_index=0,
            namespace="exporter",
            image="ghcr.io/example/redfish-exporter:g2",
            profile_secret="redfish-exporter-profile-g2",
            pull_secret="github-token",
            prometheus_namespace_label="monitoring",
            prometheus_pod_label="prometheus",
        )
        self.docs = _load_all_docs(rendered)
        self.by_kind = {d.get("kind"): d for d in self.docs}

    def test_names_are_generation_and_shard_qualified(self) -> None:
        assert self.by_kind["Deployment"]["metadata"]["name"] == "redfish-exporter-g2-shard-0"
        assert self.by_kind["Service"]["metadata"]["name"] == "redfish-exporter-g2-shard-0"

    def test_single_shard_instance_is_one_replica_one_worker(self) -> None:
        deployment = self.by_kind["Deployment"]
        assert deployment["spec"]["replicas"] == 1
        container = deployment["spec"]["template"]["spec"]["containers"][0]
        args = container["args"]
        assert args[args.index("--workers") + 1] == "1"

    def test_resources_match_exact_defaults(self) -> None:
        container = self.by_kind["Deployment"]["spec"]["template"]["spec"]["containers"][0]
        assert container["resources"]["requests"] == {"cpu": "100m", "memory": "128Mi"}
        assert container["resources"]["limits"] == {"cpu": "1", "memory": "1Gi"}

    def test_profile_secret_is_parameterized_and_read_only(self) -> None:
        volume = self.by_kind["Deployment"]["spec"]["template"]["spec"]["volumes"][0]
        assert volume["secret"]["secretName"] == "redfish-exporter-profile-g2"
        assert volume["secret"]["defaultMode"] == 0o440

    def test_shard_container_security_context_is_hardened(self) -> None:
        container = self.by_kind["Deployment"]["spec"]["template"]["spec"]["containers"][0]
        security_context = container["securityContext"]
        assert security_context["runAsNonRoot"] is True
        assert security_context["allowPrivilegeEscalation"] is False
        assert security_context["readOnlyRootFilesystem"] is True
        assert security_context["capabilities"]["drop"] == ["ALL"]
        pod_spec = self.by_kind["Deployment"]["spec"]["template"]["spec"]
        assert pod_spec["securityContext"]["fsGroup"] == security_context["runAsGroup"]

    def test_ingress_restricted_to_parameterized_prometheus_selector(self) -> None:
        policy = self.by_kind["NetworkPolicy"]
        peer = policy["spec"]["ingress"][0]["from"][0]
        assert peer["namespaceSelector"]["matchLabels"]["name"] == "monitoring"
        assert peer["podSelector"]["matchLabels"]["app"] == "prometheus"

    def test_egress_policy_permits_arbitrary_bmc_ips_on_tcp_443_only(self) -> None:
        policy = self.by_kind["NetworkPolicy"]
        assert "Egress" in policy["spec"]["policyTypes"]
        egress_rules = policy["spec"]["egress"]
        assert len(egress_rules) == 1
        rule = egress_rules[0]
        assert rule["ports"] == [{"protocol": "TCP", "port": 443}]
        cidrs = {peer["ipBlock"]["cidr"] for peer in rule["to"]}
        assert cidrs == {"0.0.0.0/0", "::/0"}

    def test_omitted_prometheus_selector_fails_rendering_not_silently_defaults(self) -> None:
        """The template must not silently fall back to a placeholder
        Prometheus namespace/pod label — an operator who forgets to pass
        the real selector must see rendering fail, not get a manifest that
        quietly opens ingress to a `monitoring`/`prometheus` label pair that
        may not exist or may belong to something else in their cluster."""
        jinja2 = pytest.importorskip("jinja2")
        env = jinja2.Environment(undefined=jinja2.StrictUndefined)
        template = env.from_string(SHARD_TEMPLATE.read_text(encoding="utf-8"))
        with pytest.raises(jinja2.UndefinedError):
            template.render(
                generation="g2", shard_index=0, namespace="exporter",
                image="ghcr.io/example/redfish-exporter:g2",
                profile_secret="redfish-exporter-profile-g2", pull_secret="github-token",
                # prometheus_namespace_label / prometheus_pod_label deliberately omitted
            )


class TestShardTemplateRenderingN3DistinctShards:
    def _render(self, shard_index: int, generation: str = "g3") -> dict:
        rendered = _render_shard_template(
            generation=generation,
            shard_index=shard_index,
            namespace="exporter",
            image="ghcr.io/example/redfish-exporter:g3",
            profile_secret=f"redfish-exporter-profile-{generation}",
            pull_secret="github-token",
            prometheus_namespace_label="monitoring",
            prometheus_pod_label="prometheus",
        )
        docs = _load_all_docs(rendered)
        return {d.get("kind"): d for d in docs}

    def test_three_shards_produce_three_distinct_names(self) -> None:
        names = {self._render(i)["Deployment"]["metadata"]["name"] for i in range(3)}
        assert names == {
            "redfish-exporter-g3-shard-0",
            "redfish-exporter-g3-shard-1",
            "redfish-exporter-g3-shard-2",
        }

    def test_each_shard_owns_exactly_one_deployment_and_service(self) -> None:
        for i in range(3):
            by_kind = self._render(i)
            assert by_kind["Deployment"]["spec"]["replicas"] == 1
            assert by_kind["Service"]["metadata"]["name"] == f"redfish-exporter-g3-shard-{i}"

    def test_two_generations_of_the_same_shard_index_are_distinct(self) -> None:
        g2 = self._render(0, generation="g2")
        g3 = self._render(0, generation="g3")
        assert g2["Deployment"]["metadata"]["name"] != g3["Deployment"]["metadata"]["name"]
        assert g2["Service"]["metadata"]["name"] != g3["Service"]["metadata"]["name"]


class TestWorkerCountRejection:
    def test_main_hard_rejects_non_one_worker_count(self) -> None:
        main_source = (REPO_ROOT / "src" / "redfish_collector" / "main.py").read_text(encoding="utf-8")
        assert "args.workers != 1" in main_source
        assert "sys.exit(2)" in main_source
