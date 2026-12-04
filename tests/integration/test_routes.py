#!/usr/bin/env python3
# Copyright 2025 Canonical Limited
# See LICENSE file for licensing details.

import json
import logging
from pathlib import Path

import jubilant
import lightkube
import pytest
import yaml
from lightkube.resources.core_v1 import Pod, Service

from constants import SPARK_UI_PORT

from .helpers.ingress import (
    assert_route_attached_to_gateway,
    deploy_ingress_setup,
    get_http_routes,
)
from .helpers.integration_hub import (
    assert_eventually,
    deploy_integration_hub_setup,
    integration_hub_secret_exists,
)
from .helpers.istio import (
    client_application_authorization_policy_exists,
    deploy_istio_mesh_setup,
)
from .helpers.spark import (
    SPARK_DRIVER_UI_PORT,
    cleanup_workload_pods,
    get_spark_driver_pods,
    run_long_spark_job,
    wait_for_running_spark_workloads,
)
from .types import IntegrationTestsCharms, S3Info

logger = logging.getLogger(__name__)

METADATA = yaml.safe_load(Path("./metadata.yaml").read_text())
APP_NAME = METADATA["name"]
CONTAINER_NAME = "test-container"
SECRET_NAME_PREFIX = "integrator-hub-conf-"


def test_deploy_minimal_hub_setup(
    juju: jubilant.Juju,
    charm_versions: IntegrationTestsCharms,
    hub_charm: str | Path,
    s3_credentials: S3Info,
) -> None:
    """Deploy integration hub along with S3 setup."""
    logger.info("Deploying the Integration Hub setup...")
    deploy_integration_hub_setup(
        juju=juju,
        hub_charm=hub_charm,
        charm_versions=charm_versions,
        s3_credentials=s3_credentials,
        trust=True,
    )
    juju.wait(jubilant.all_active)


def test_deploy_ingress_setup(
    juju: jubilant.Juju,
    charm_versions: IntegrationTestsCharms,
) -> None:
    """Deploy and integrate the ingress setup."""
    logger.info("Deploying the ingress setup...")
    deploy_ingress_setup(
        juju=juju,
        charm_versions=charm_versions,
    )
    juju.wait(jubilant.all_active)


def test_route_from_ingress_to_hub(
    juju: jubilant.Juju,
    charm_versions: IntegrationTestsCharms,
    lightkube_client: lightkube.Client,
) -> None:
    """Check that a route from ingress to hub exists."""
    logger.info("Checking the HTTPRoute from the ingress to the Hub...")
    routes = get_http_routes(lightkube_client=lightkube_client)
    assert len(routes) == 1
    route = routes[0]
    assert route.metadata is not None
    assert route.spec is not None

    hub_namespace = juju.status().model.name
    assert route.metadata.namespace == hub_namespace
    assert_route_attached_to_gateway(
        route, charm_versions.istio_ingress.application_name, hub_namespace
    )

    assert any(
        backend.get("kind", "Service") == "Service"
        and backend["name"] == APP_NAME
        and backend.get("namespace", route.metadata.namespace) == hub_namespace
        and backend.get("port") == SPARK_UI_PORT
        for rule in route.spec.get("rules", [])
        for backend in rule.get("backendRefs", [])
    ), "HTTPRoute must forward traffic to the Integration Hub UI Service"


def test_no_ui_routes_exist_initially(
    lightkube_client: lightkube.Client,
) -> None:
    """Check that no UI routes exist initially."""
    logger.info("Checking that no UI routes exist before any job is submitted...")
    routes = get_http_routes(lightkube_client=lightkube_client, ui_routes_only=True)
    assert len(routes) == 0


def test_running_spark_job_creates_ui_route(
    juju: jubilant.Juju,
    charm_versions: IntegrationTestsCharms,
    service_account: tuple[str, str],
    lightkube_client: lightkube.Client,
) -> None:
    service_account_name, namespace = service_account
    logger.info("Monitoring service account %s:%s...", namespace, service_account_name)
    juju.config(APP_NAME, {"monitored-service-accounts": f"{namespace}:{service_account_name}"})
    juju.wait(lambda status: jubilant.all_active(status) and jubilant.all_agents_idle(status))
    logger.info("Waiting for the Hub configuration secret in namespace %s...", namespace)
    assert_eventually(
        lambda: integration_hub_secret_exists(lightkube_client, namespace, service_account_name),
        message="Integration Hub configuration was not created for the Spark service account",
    )
    try:
        logger.info("Submitting a long-running Spark job...")
        run_long_spark_job(namespace=namespace, service_account=service_account_name)
        logger.info("Waiting for the Spark workloads to be running...")
        wait_for_running_spark_workloads(lightkube_client, namespace=namespace)
        logger.info("Checking the UI route created for the Spark job...")
        routes = get_http_routes(
            lightkube_client=lightkube_client, namespace=namespace, ui_routes_only=True
        )
        assert len(routes) == 1, "UI route should be created after running a Spark job"
        route = routes[0]
        assert route.metadata is not None
        assert route.metadata.namespace == namespace
        assert route.spec is not None

        drivers = get_spark_driver_pods(lightkube_client, namespace=namespace)
        assert len(drivers) == 1, "There should be exactly one Spark driver pod"
        driver = lightkube_client.get(Pod, drivers[0], namespace=namespace)

        assert driver.metadata is not None
        assert driver.metadata.labels is not None
        app_id = driver.metadata.labels["spark-app-selector"]
        assert route.metadata.labels is not None
        assert route.metadata.labels["spark-app-selector"] == app_id
        assert route.metadata.labels["app.kubernetes.io/managed-by"] == "integration-hub"

        hub_namespace = juju.status().model.name
        assert_route_attached_to_gateway(
            route, charm_versions.istio_ingress.application_name, hub_namespace
        )

        rules = route.spec["rules"]
        assert len(rules) == 1
        rule = rules[0]
        matches = rule["matches"]
        assert len(matches) == 1
        assert matches[0]["path"]["type"] == "PathPrefix"
        path = matches[0]["path"]["value"]
        assert path.endswith(f"/{namespace}/{app_id}"), (
            "UI route path must identify the running Spark application"
        )
        assert any(
            route_filter.get("type") == "URLRewrite"
            and route_filter.get("urlRewrite", {}).get("path")
            == {"type": "ReplacePrefixMatch", "replacePrefixMatch": "/"}
            for route_filter in rule.get("filters", [])
        ), "UI route must strip the external path prefix"
        assert any(
            route_filter.get("type") == "RequestHeaderModifier"
            and {"name": "X-Forwarded-Context", "value": path}
            in route_filter.get("requestHeaderModifier", {}).get("set", [])
            for route_filter in rule.get("filters", [])
        ), "UI route must forward the external path prefix to Spark"

        backends = rule["backendRefs"]
        assert len(backends) == 1
        backend = backends[0]
        assert backend.get("kind", "Service") == "Service"
        assert backend.get("namespace", namespace) == namespace
        assert backend["port"] == SPARK_DRIVER_UI_PORT
        service = lightkube_client.get(Service, backend["name"], namespace=namespace)
        assert service.metadata is not None
        assert any(
            owner.kind == "Pod" and owner.uid == driver.metadata.uid
            for owner in service.metadata.ownerReferences or []
        ), "UI route backend must be owned by the running Spark driver"
        assert any(
            owner.kind == "Service" and owner.uid == service.metadata.uid
            for owner in route.metadata.ownerReferences or []
        ), "UI route must be garbage-collected with its driver Service"
    finally:
        logger.info("Cleaning up Spark workloads in namespace %s...", namespace)
        cleanup_workload_pods(lightkube_client, namespace=namespace)

    # Assert that the routes have been cleaned up and no longer there
    logger.info("Waiting for the UI routes to be cleaned up...")
    assert_eventually(
        lambda: (
            not get_http_routes(
                lightkube_client=lightkube_client, namespace=namespace, ui_routes_only=True
            )
        ),
        message="UI routes were not cleaned up",
    )


def test_auth_policy_for_ingress_is_created_in_meshed_setup(
    juju: jubilant.Juju,
    charm_versions: IntegrationTestsCharms,
    service_account: tuple[str, str],
    lightkube_client: lightkube.Client,
    platform: str,
) -> None:
    if platform == "arm64":
        pytest.skip("Ambient mesh is not available on arm64 yet")

    logger.info("Deploying the Istio mesh setup...")
    deploy_istio_mesh_setup(
        juju=juju,
        charm_versions=charm_versions,
        deploy_istio=False,  # At this point istio has already been deployed
    )
    service_account_name, namespace = service_account
    logger.info("Monitoring service account %s:%s...", namespace, service_account_name)
    juju.config(APP_NAME, {"monitored-service-accounts": f"{namespace}:{service_account_name}"})
    juju.wait(lambda status: jubilant.all_active(status) and jubilant.all_agents_idle(status))
    logger.info("Waiting for the Hub configuration secret in namespace %s...", namespace)
    assert_eventually(
        lambda: integration_hub_secret_exists(lightkube_client, namespace, service_account_name),
        message="Integration Hub configuration was not created for the Spark service account",
    )
    unit_name = f"{APP_NAME}/0"
    unit = json.loads(juju.cli("show-unit", unit_name, "--format=json"))[unit_name]
    gateway_relation = next(
        relation
        for relation in unit["relation-info"]
        if relation["endpoint"] == "gateway-metadata"
    )
    gateway = json.loads(gateway_relation["application-data"]["metadata"])
    logger.info("Waiting for the authorization policy for the ingress Gateway...")
    assert_eventually(
        lambda: client_application_authorization_policy_exists(
            lightkube_client=lightkube_client,
            workload_namespace=namespace,
            workload_service_account=service_account_name,
            client_app_namespace=gateway["namespace"],
            client_app_service_account=gateway["service_account"],
        ),
        message="Authorization policy allowing the ingress Gateway to reach Spark drivers was not created",
    )

    # Remove the istio mesh relation
    logger.info("Removing the service-mesh integration...")
    juju.remove_relation(
        f"{APP_NAME}:service-mesh", f"{charm_versions.istio_beacon.application_name}:service-mesh"
    )
    juju.wait(lambda status: jubilant.all_active(status, APP_NAME), delay=5)

    # Assert that the authorization policy for the ingress Gateway has been removed
    logger.info("Waiting for the authorization policy for the ingress Gateway to be removed...")
    assert_eventually(
        lambda: (
            not client_application_authorization_policy_exists(
                lightkube_client=lightkube_client,
                workload_namespace=namespace,
                workload_service_account=service_account_name,
                client_app_namespace=gateway["namespace"],
                client_app_service_account=gateway["service_account"],
            )
        ),
        message="Authorization policy allowing the ingress Gateway to reach Spark drivers was not removed",
    )
