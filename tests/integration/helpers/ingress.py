#!/usr/bin/env python3
# Copyright 2026 Canonical Limited
# See LICENSE file for licensing details.

import json
import logging
from pathlib import Path
from typing import Any

import jubilant
import yaml
from lightkube import Client
from lightkube.generic_resource import GenericNamespacedResource

from common.types import HTTPRoute

from ..types import IntegrationTestsCharms

METADATA = yaml.safe_load(Path("./metadata.yaml").read_text())
APP_NAME = METADATA["name"]


logger = logging.getLogger(__name__)
logging.getLogger("jubilant.wait").setLevel(logging.WARNING)


def get_ingress_url(juju: jubilant.Juju) -> str:
    """Retrieve the Hub's URL from the ingress relation's application data."""
    unit_name = f"{APP_NAME}/0"
    unit = json.loads(juju.cli("show-unit", unit_name, "--format=json"))[unit_name]
    relations = [item for item in unit["relation-info"] if item["endpoint"] == "ingress"]
    if len(relations) != 1:
        raise ValueError(f"Expected one ingress relation, found {len(relations)}")
    data = relations[0]["application-data"]
    if not data.get("ingress"):
        raise ValueError("No ingress URL found for the Integration Hub")
    return json.loads(data["ingress"])["url"]


def deploy_ingress_setup(
    juju: jubilant.Juju,
    charm_versions: IntegrationTestsCharms,
) -> None:

    logger.info("Deploying istio-k8s charm (necessary for istio-ingress-k8s)...")
    juju.deploy(**charm_versions.istio.deploy_dict())
    juju.wait(
        lambda status: jubilant.all_active(status, charm_versions.istio.application_name), delay=5
    )

    logger.info("Deploying istio-ingress-k8s charm...")
    juju.deploy(**charm_versions.istio_ingress.deploy_dict())
    juju.wait(
        lambda status: jubilant.all_active(status, charm_versions.istio_ingress.application_name),
        delay=5,
    )

    logger.info("Integrating Integration hub charm with istio ingress charm")
    juju.integrate(
        f"{APP_NAME}:ingress", f"{charm_versions.istio_ingress.application_name}:ingress"
    )
    juju.integrate(
        f"{APP_NAME}:gateway-metadata",
        f"{charm_versions.istio_ingress.application_name}:gateway-metadata",
    )
    juju.wait(lambda status: jubilant.all_active(status, APP_NAME), delay=5)


def get_http_routes(
    lightkube_client: Client,
    namespace: str = "*",
    ui_routes_only: bool = False,
) -> list[GenericNamespacedResource]:
    """Return all HTTPRoutes across all namespaces in the cluster.

    Args:
        lightkube_client: The Lightkube client to use for querying.
        namespace: The namespace to query, defaults to all namespaces.
        ui_routes_only: If True, filter for UI routes only.

    Returns:
        A list of HTTPRoute resources.
    """
    kwargs: dict[str, Any] = {
        "namespace": namespace,
    }
    if ui_routes_only:
        kwargs["labels"] = {"spark.canonical.com/ui-integration-hub": None}
    return list(lightkube_client.list(HTTPRoute, **kwargs))


def assert_route_attached_to_gateway(
    route: GenericNamespacedResource, gateway_name: str, gateway_namespace: str
) -> None:
    """Assert that an HTTPRoute references the expected ingress Gateway."""
    assert route.metadata is not None
    assert route.spec is not None
    assert any(
        parent.get("group", "gateway.networking.k8s.io") == "gateway.networking.k8s.io"
        and parent.get("kind", "Gateway") == "Gateway"
        and parent["name"] == gateway_name
        and parent.get("namespace", route.metadata.namespace) == gateway_namespace
        for parent in route.spec.get("parentRefs", [])
    ), "HTTPRoute must attach to the integrated ingress Gateway"


def job_route_exists(
    lightkube_client: Client,
    namespace: str,
    app_id: str,
) -> bool:
    """Check if a job route exists for the given application ID in the specified namespace.

    Args:
        lightkube_client: The Lightkube client to use for querying.
        namespace: The namespace to check for the route.
        app_id: The application ID to match against the route's labels.

    Returns:
        True if a matching route exists, False otherwise.
    """
    routes = get_http_routes(
        lightkube_client=lightkube_client, namespace=namespace, ui_routes_only=True
    )
    return (
        len(routes) == 1
        and routes[0].metadata is not None
        and (routes[0].metadata.labels or {}).get("spark-app-selector") == app_id
    )
