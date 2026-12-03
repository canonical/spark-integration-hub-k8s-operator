#!/usr/bin/env python3
# Copyright 2026 Canonical Limited
# See LICENSE file for licensing details.

import json
import logging
import subprocess
import uuid
from typing import TypedDict, cast

from lightkube import ApiError, Client
from lightkube.core.client import LabelSelector
from lightkube.resources.core_v1 import Pod
from tenacity import retry, stop_after_attempt, wait_fixed

CURL_IMAGE = "curlimages/curl:8.10.1"

logger = logging.getLogger(__name__)


class ContainerSecurityContext(TypedDict):
    """TypedDict representing Kubernetes container security context settings."""

    runAsUser: int | None  # noqa N815
    runAsGroup: int | None  # noqa N815


def get_pods_by_label(
    lightkube_client: Client, labels: dict[str, str], namespace: str | None = None
) -> list[str]:
    """Return the names of all pods that carry the given set of labels.

    Args:
        lightkube_client: the Lightkube client instance.
        labels: label key/value pairs a pod must all match.
        namespace: namespace to search in. If None, searches all namespaces.

    Returns:
        A list of pod names matching the given labels.
    """
    try:
        pods = lightkube_client.list(Pod, labels=cast(LabelSelector, labels), namespace=namespace)
        return [pod.metadata.name for pod in pods if pod.metadata and pod.metadata.name]
    except ApiError as e:
        logger.error(f"Error retrieving pods for labels {labels}: {e}")
        return []


def pod_has_labels(
    lightkube_client: Client, pod_name: str, namespace: str, labels: dict[str, str]
) -> bool:
    """Check if a pod has the given set of labels.

    Args:
        lightkube_client: the Lightkube client instance.
        pod_name: name of the pod to check.
        namespace: namespace of the pod.
        labels: label key/value pairs the pod must all match.

    Returns:
        True if the pod has all the given labels, False otherwise.
    """
    try:
        pod = lightkube_client.get(Pod, name=pod_name, namespace=namespace)
        if not pod.metadata or not pod.metadata.labels:
            return False
        return all(pod.metadata.labels.get(k) == v for k, v in labels.items())
    except ApiError as e:
        logger.error(f"Error retrieving pod {pod_name} in namespace {namespace}: {e}")
        return False


def get_pod_phase(lightkube_client: Client, pod_name: str, namespace: str) -> str | None:
    """Return the lifecycle phase of a pod (e.g. "Running", "Succeeded", "Failed").

    A pod that finished successfully reports the phase "Succeeded"; this is what
    `kubectl` displays as "Completed" in its STATUS column.

    Args:
        lightkube_client: the Lightkube client instance.
        pod_name: name of the pod to check.
        namespace: namespace of the pod.

    Returns:
        The lifecycle phase of the pod, or None if not available.
    """
    pod = lightkube_client.get(Pod, name=pod_name, namespace=namespace)
    return pod.status.phase if pod.status else None


def get_pod_logs(lightkube_client: Client, pod_name: str, namespace: str) -> str:
    """Return the full logs of a pod's (only) container.

    Args:
        lightkube_client: the Lightkube client instance.
        pod_name: name of the pod to read logs from.
        namespace: namespace of the pod.

    Returns:
        The full logs of the pod's container as a string.
    """
    return "".join(lightkube_client.log(pod_name, namespace=namespace))


def get_pod_ip(lightkube_client: Client, pod_name: str, namespace: str) -> str | None:
    """Return the cluster IP address of a pod, or None if not yet assigned.

    Args:
        lightkube_client: the Lightkube client instance.
        pod_name: name of the pod.
        namespace: namespace of the pod.
    """
    pod = lightkube_client.get(Pod, name=pod_name, namespace=namespace)
    return pod.status.podIP if pod.status else None


@retry(stop=stop_after_attempt(200), wait=wait_fixed(3), reraise=True)
def wait_for_pod_phase(
    lightkube_client: Client, pod_name: str, namespace: str, phase: str = "Running"
) -> None:
    """Wait roughly ten minutes for a pod to reach the given lifecycle phase.

    Args:
        lightkube_client: the Lightkube client instance.
        pod_name: name of the pod to wait for.
        namespace: namespace of the pod.
        phase: target phase, e.g. "Running" or "Succeeded".
    """
    current = get_pod_phase(lightkube_client, pod_name, namespace=namespace)
    assert current == phase, f"Pod {pod_name} is in phase {current}, waiting for {phase}"


def delete_pod(lightkube_client: Client, pod_name: str, namespace: str) -> None:
    """Delete a pod, ignoring the case where it no longer exists.

    Args:
        lightkube_client: the Lightkube client instance.
        pod_name: name of the pod to delete.
        namespace: namespace of the pod.
    """
    try:
        lightkube_client.delete(Pod, name=pod_name, namespace=namespace)
        logger.info(f"Deleted pod {pod_name} in namespace {namespace}")
    except ApiError as e:
        if e.status.code == 404:
            logger.info(f"Pod {pod_name} in namespace {namespace} already gone")
            return
        logger.error(f"Error deleting pod {pod_name} in namespace {namespace}: {e}")
        raise


def curl_using_pod(
    namespace: str,
    url: str,
    labels: dict[str, str] | None = None,
) -> subprocess.CompletedProcess[str]:
    """Run a curl command from a temporary pod in the specified namespace."""
    pod_name = f"curl-{uuid.uuid4()}"

    labels_args = []
    if labels:
        # kubectl run --labels accepts a single comma-separated k=v list.
        labels_value = ",".join(f"{key}={value}" for key, value in labels.items())
        labels_args = ["--labels", labels_value]

    return subprocess.run(
        [
            "kubectl",
            "-n",
            namespace,
            "run",
            pod_name,
            "--rm",
            "-i",
            "--quiet",
            "--restart=Never",
            f"--image={CURL_IMAGE}",
            *labels_args,
            "--",
            "curl",
            "-sS",
            "--max-time",
            "10",
            "-o",
            "/dev/null",
            "-w",
            "%{http_code}",
            url,
        ],
        check=False,
        capture_output=True,
        text=True,
    )


def generate_container_securitycontext_map(
    metadata_yaml: dict, juju_user_id: int = 170
) -> dict[str, ContainerSecurityContext]:
    """Generate a mapping of container names to their security context UID/GID settings."""
    c_uid_map = {}
    for k, v in metadata_yaml.get("containers", {}).items():
        c_uid_map[k] = ContainerSecurityContext(
            runAsUser=v["uid"],
            runAsGroup=v["gid"],
        )
    c_uid_map["charm"] = {"runAsUser": juju_user_id, "runAsGroup": juju_user_id}
    return c_uid_map


def assert_security_context(
    lightkube_client: Client,
    pod_name: str,
    container_name: str,
    container_securitycontext_map: dict[str, ContainerSecurityContext],
    model_name: str,
) -> None:
    """Assert that a container's security context matches expected UID/GID settings."""
    pod_spec = lightkube_client.get(Pod, pod_name, namespace=model_name).spec
    assert pod_spec is not None
    containers: list = pod_spec.containers
    container = next((c for c in containers if c.name == container_name), None)
    assert container is not None
    security_context = container.securityContext
    for key, value in container_securitycontext_map.get(container_name, {}).items():
        assert getattr(security_context, key) == value


def get_secret_data(namespace: str, secret_name: str):
    """Retrieve secret data for a given namespace and secret."""
    command = ["kubectl", "get", "secret", "-n", namespace, "--output", "json"]
    try:
        output = subprocess.run(command, check=True, capture_output=True)
        # output.stdout.decode(), output.stderr.decode(), output.returncode
        result = output.stdout.decode()
        logger.info(f"Command: {command}")
        logger.info(f"Secrets for namespace: {namespace}")
        logger.info(f"Request secret: {secret_name}")
        logger.info(f"results: {str(result)}")
        secrets = json.loads(result)
        data = {}
        for secret in secrets["items"]:
            name = secret["metadata"]["name"]
            logger.info(f"\t secretName: {name}")
            if name == secret_name:
                data = {}
                if "data" in secret:
                    data = secret["data"]
        return data
    except subprocess.CalledProcessError as e:
        return e.stdout.decode(), e.stderr.decode(), e.returncode
