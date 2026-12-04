#!/usr/bin/env python3
# Copyright 2024 Canonical Limited
# See LICENSE file for licensing details.

"""Module containing all business logic related to the workload."""

import json
from typing import cast

from ops import Container, ModelError
from ops.pebble import ConnectionError, LayerDict

from common.k8s import K8sWorkload
from common.utils import WithLogging
from core.domain import User
from core.workload import IntegrationHubPaths, IntegrationHubWorkloadBase


class IntegrationHub(IntegrationHubWorkloadBase, K8sWorkload, WithLogging):
    """Class representing Workload implementation for the Integration Hub charm on K8s."""

    CONTAINER = "integration-hub"
    CONTAINER_LAYER = "integration-hub"

    INTEGRATION_HUB_SERVICE = "integration-hub"
    UI_ROUTE_CONTROLLER_SERVICE = "spark-ui-route-controller"
    UI_INDEX_SERVER_SERVICE = "spark-ui-index-server"

    SERVICES = (INTEGRATION_HUB_SERVICE, UI_ROUTE_CONTROLLER_SERVICE, UI_INDEX_SERVER_SERVICE)

    CONFS_PATH = "/etc/hub/conf"
    ENV_FILE = "/etc/hub/environment"

    def __init__(self, container: Container, user: User):
        self.container = container
        self.user = user

        self.paths = IntegrationHubPaths(conf_path=self.CONFS_PATH, keytool="keytool")
        self._envs: dict[str, str] | None = None

    @property
    def envs(self):
        """Return current environment."""
        if self._envs is not None:
            return self._envs

        self._envs = self.from_env(self.read(self.ENV_FILE)) if self.exists(self.ENV_FILE) else {}

        return self._envs

    @property
    def _spark_integration_hub_layer(self) -> dict:
        """Return a dictionary representing a Pebble layer."""
        layer = {
            "summary": "spark integration hub layer",
            "description": "pebble config layer for spark integration hub",
            "services": {
                self.INTEGRATION_HUB_SERVICE: {
                    "startup": "enabled",
                    "environment": self.envs,
                },
                # The charm explicitly starts UI services when exposure is configured.
                self.UI_ROUTE_CONTROLLER_SERVICE: {
                    "startup": "disabled",
                    "environment": self.envs,
                },
                self.UI_INDEX_SERVER_SERVICE: {
                    "startup": "disabled",
                    "environment": self.envs,
                },
            },
        }
        self.logger.info(f"Layer: {json.dumps(layer)}")
        return layer

    def start(self) -> None:
        """Execute business-logic for starting the workload."""
        ui_config = json.loads("\n".join(self.read(str(self.paths.ui_config))))
        layer: dict = dict(self.container.get_plan().to_dict())
        overrides = self._spark_integration_hub_layer

        for service in self.SERVICES:
            layer["services"][service] = (
                layer["services"][service] | overrides["services"][service]
            )

        # Temporal fix to restart the container when the watch process fails
        layer["services"][self.INTEGRATION_HUB_SERVICE]["on-failure"] = "restart"

        self.container.add_layer(self.CONTAINER_LAYER, cast(LayerDict, layer), combine=True)

        if not self.exists(str(self.paths.spark_properties)):
            self.logger.error(f"{self.paths.spark_properties} not found")
            raise FileNotFoundError(self.paths.spark_properties)

        # Start UI related services only when both external URL and gateway metadata are available
        if ui_config["external_url"] and ui_config["gateway"]:
            self.container.start(*self.SERVICES)
        else:
            self.container.start(self.INTEGRATION_HUB_SERVICE)

    def stop(self) -> None:
        """Execute business-logic for stopping the workload."""
        self.container.stop(*self.SERVICES)

    def ready(self) -> bool:
        """Check whether the service is ready to be used."""
        return self.container.can_connect()

    def active(self, *, ui_enabled: bool) -> bool:
        """Return whether required workload services are running."""
        if not self.ready():
            return False
        try:
            service = self.container.get_service(self.INTEGRATION_HUB_SERVICE)
        except (ConnectionError, ModelError):
            self.logger.debug(f"Service {self.INTEGRATION_HUB_SERVICE} not running")
            return False

        if not service.is_running():
            return False
        if not ui_enabled:
            return True
        try:
            ui_related_services = [self.UI_ROUTE_CONTROLLER_SERVICE, self.UI_INDEX_SERVER_SERVICE]
            return all(
                self.container.get_service(name).is_running() for name in ui_related_services
            )
        except (ConnectionError, ModelError):
            self.logger.debug("Spark UI service has not been configured yet")
            return False

    def set_environment(self, env: dict[str, str | None]) -> None:
        """Set environment for workload."""
        merged_envs = self.envs | env

        self._envs = {k: v for k, v in merged_envs.items() if v is not None}

        self.write("\n".join(self.to_env(self.envs)), self.ENV_FILE)

    def create_service_account(self, namespace: str, username: str) -> None:
        """Create service account in given namespace."""
        try:
            self.exec(
                [
                    "python3",
                    "-m",
                    "spark8t.cli.service_account_registry",
                    "create",
                    f"--username={username}",
                    f"--namespace={namespace}",
                ]
            )
        except Exception as e:
            self.logger.error(e)
            raise RuntimeError(
                f"Impossible to create service account: {username} in namespace: {namespace}"
            )

    def delete_service_account(self, namespace: str, username: str):
        """Delete service account in given namespace."""
        try:
            self.exec(
                [
                    "python3",
                    "-m",
                    "spark8t.cli.service_account_registry",
                    "delete",
                    f"--username={username}",
                    f"--namespace={namespace}",
                ]
            )
        except Exception as e:
            self.logger.error(e)
            raise RuntimeError(
                f"Failed to delete service account: {username} in namespace: {namespace}"
            )

    def get_spark8t_manifest(self, namespace: str, username: str) -> str:
        """Return the K8s resource manifest for the resources that are to be created."""
        try:
            manifest = self.exec(
                [
                    "python3",
                    "-m",
                    "spark8t.cli.service_account_registry",
                    "get-manifest",
                    f"--username={username}",
                    f"--namespace={namespace}",
                ]
            )
            return manifest
        except Exception as e:
            self.logger.error(e)
            raise RuntimeError(
                f"Failed to fetch manifest for the service account: {username} in namespace: {namespace}"
            )
