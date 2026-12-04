#!/usr/bin/env python3
# Copyright 2026 Canonical Limited
# See LICENSE file for licensing details.

import logging
import subprocess

import lightkube
from lightkube.resources.core_v1 import Pod
from tenacity import retry, stop_after_attempt, wait_fixed

from .k8s import (
    delete_pod,
    get_pod_ip,
    get_pod_logs,
    get_pod_phase,
    get_pods_by_label,
    wait_for_pod_phase,
)

logger = logging.getLogger(__name__)

# Default port the Spark driver UI binds to; a stable HTTP endpoint to probe.
SPARK_DRIVER_UI_PORT = 4040


def setup_spark_job(
    namespace: str,
    service_account: str,
):
    """Set up a service account for running Spark jobs."""
    logger.info("Setting up Spark job...")
    setup_spark_output = subprocess.check_output(
        f"./tests/integration/setup/setup_spark.sh {service_account} {namespace}",
        shell=True,
        stderr=None,
    ).decode("utf-8")
    logger.info("Spark job setup output:\n%s", setup_spark_output)
    return setup_spark_output


def run_spark_job(
    namespace: str,
    service_account: str,
) -> str:
    """Run a Spark job."""
    logger.info("Executing Spark job...")
    output = subprocess.check_output(
        f"./tests/integration/setup/run_spark_job.sh {service_account} {namespace}",
        shell=True,
        stderr=None,
    ).decode("utf-8")
    return output


def spark_service_account_exists(namespace: str, service_account: str) -> bool:
    """Check whether a `namespace:service-account` Spark service account exists.

    Args:
        namespace: namespace of the Spark service account.
        service_account: name of the Spark service account.

    Returns:
        True if the service account exists, False otherwise.
    """
    out, err, retcode = run_service_account_registry("list")
    if retcode != 0:
        return False
    return f"{namespace}:{service_account}" in out.split()


def run_service_account_registry(*args):
    """Run service_account_registry CLI command with given set of args.

    Returns:
        Tuple: A tuple with the content of stdout, stderr and the return code
            obtained when the command is run.
    """
    command = ["python3", "-m", "spark8t.cli.service_account_registry", *args]
    try:
        output = subprocess.run(command, check=True, capture_output=True)
        return output.stdout.decode(), output.stderr.decode(), output.returncode
    except subprocess.CalledProcessError as e:
        return e.stdout.decode(), e.stderr.decode(), e.returncode


def run_long_spark_job(
    namespace: str,
    service_account: str,
) -> str:
    """Submit a driver that stays alive until killed via `cleanup_workload_pods`.

    Submits in cluster mode with waitAppCompletion=false, so this returns as soon
    as the job is accepted; the driver and executor pods keep running until the
    driver pod is deleted.
    """
    logger.info("Submitting long-running Spark job...")
    output = subprocess.check_output(
        f"./tests/integration/setup/run_long_spark_job.sh {service_account} {namespace}",
        shell=True,
        stderr=None,
    ).decode("utf-8")
    return output


def wait_for_running_spark_workloads(
    lightkube_client: lightkube.Client, namespace: str
) -> tuple[str, str]:
    """Wait until the driver and one executor pod are Running; return their IPs.

    Returns:
        A tuple of (driver_ip, executor_ip).
    """
    driver_pod = _wait_for_driver_pod(lightkube_client, namespace)
    logger.info("Waiting for driver pod %s to be Running...", driver_pod)
    wait_for_pod_phase(lightkube_client, driver_pod, namespace=namespace, phase="Running")

    executor_pod = _wait_for_executor_pod(lightkube_client, namespace)
    logger.info("Waiting for executor pod %s to be Running...", executor_pod)
    wait_for_pod_phase(lightkube_client, executor_pod, namespace=namespace, phase="Running")

    driver_ip = get_pod_ip(lightkube_client, driver_pod, namespace=namespace)
    executor_ip = get_pod_ip(lightkube_client, executor_pod, namespace=namespace)
    assert driver_ip and executor_ip, "Driver/executor pod has no IP yet"
    return driver_ip, executor_ip


def submit_job_and_get_app_id(
    lightkube_client: lightkube.Client, namespace: str, service_account: str
) -> str:
    """Submit a long-running job and return its running driver's application ID."""
    run_long_spark_job(namespace=namespace, service_account=service_account)
    wait_for_running_spark_workloads(lightkube_client, namespace=namespace)
    drivers = get_spark_driver_pods(lightkube_client, namespace=namespace)
    assert len(drivers) == 1
    driver = lightkube_client.get(Pod, drivers[0], namespace=namespace)
    assert driver.metadata and driver.metadata.labels
    app_id = driver.metadata.labels["spark-app-selector"]
    logger.info("Spark job is running with application ID %s", app_id)
    return app_id


@retry(stop=stop_after_attempt(20), wait=wait_fixed(3), reraise=True)
def _wait_for_driver_pod(lightkube_client: lightkube.Client, namespace: str) -> str:
    """Wait until exactly one driver pod exists and return its name."""
    driver_pods = get_spark_driver_pods(lightkube_client, namespace=namespace)
    assert len(driver_pods) == 1, f"Expected exactly one driver pod, found: {driver_pods}"
    return driver_pods[0]


@retry(stop=stop_after_attempt(20), wait=wait_fixed(3), reraise=True)
def _wait_for_executor_pod(lightkube_client: lightkube.Client, namespace: str) -> str:
    """Wait until at least one executor pod exists and return its name."""
    executor_pods = get_spark_executor_pods(lightkube_client, namespace=namespace)
    assert executor_pods, "No executor pod scheduled yet"
    return executor_pods[0]


def get_spark_driver_pods(
    lightkube_client: lightkube.Client, namespace: str | None = None
) -> list[str]:
    """Return the names of all Spark driver pods in the given namespace.

    Args:
        lightkube_client: the Lightkube client object
        namespace: namespace to search in. If None, searches all namespaces.
    """
    return get_pods_by_label(
        lightkube_client, labels={"spark-role": "driver"}, namespace=namespace
    )


def get_spark_executor_pods(
    lightkube_client: lightkube.Client, namespace: str | None = None
) -> list[str]:
    """Return the names of all Spark executor pods in the given namespace.

    Args:
        lightkube_client: the Lightkube client object
        namespace: namespace to search in. If None, searches all namespaces.
    """
    return get_pods_by_label(
        lightkube_client, labels={"spark-role": "executor"}, namespace=namespace
    )


@retry(stop=stop_after_attempt(5), wait=wait_fixed(3), reraise=True)
def assert_spark_job_successful(
    lightkube_client: lightkube.Client, namespace: str, expected_output: str = "Pi is roughly"
) -> None:
    """Assert the SparkPi job completed successfully in the given namespace.

    Must be called after `run_spark_job` returns: spark-submit runs with
    waitAppCompletion, so the driver pod is already in a terminal phase. Requires
    cluster mode so that a driver pod exists.

    Args:
        lightkube_client: the Lightkube client object
        namespace: namespace the driver pod runs in.
        expected_output: substring the driver logs must contain. SparkPi prints
            "Pi is roughly <value>".
    """
    driver_pods = get_spark_driver_pods(lightkube_client, namespace=namespace)
    assert len(driver_pods) == 1, f"Expected exactly one driver pod, found: {driver_pods}"
    driver_pod = driver_pods[0]

    phase = get_pod_phase(lightkube_client, driver_pod, namespace=namespace)
    assert phase == "Succeeded", f"Driver pod {driver_pod} is in phase {phase}, expected Succeeded"

    logs = get_pod_logs(lightkube_client, driver_pod, namespace=namespace)
    assert expected_output in logs, f"'{expected_output}' not found in driver logs of {driver_pod}"


def cleanup_workload_pods(
    lightkube_client: lightkube.Client, namespace: str, pod_names: list[str] | None = None
) -> None:
    """Delete Spark workload (driver/executor) pods.

    Args:
        lightkube_client: lightkube.Client,
        namespace: namespace the pods live in.
        pod_names: names of the pods to delete. If None, deletes every Spark
            driver and executor pod found in the namespace.
    """
    if pod_names is None:
        pod_names = get_spark_driver_pods(
            lightkube_client, namespace=namespace
        ) + get_spark_executor_pods(lightkube_client, namespace=namespace)

    for pod_name in pod_names:
        logger.info("Cleaning up workload pod %s in namespace %s...", pod_name, namespace)
        delete_pod(lightkube_client, pod_name, namespace=namespace)
