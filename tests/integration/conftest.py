#!/usr/bin/env python3
# Copyright 2024 Canonical Ltd.
# See LICENSE file for licensing details.
import logging
import os
import shutil
import subprocess
import uuid
from pathlib import Path
from platform import machine
from typing import Iterable

import boto3.session
import jubilant
import lightkube
import pytest
import yaml
from botocore.client import Config
from dotenv import load_dotenv
from playwright.sync_api import Browser, BrowserContext, Page, sync_playwright

from .helpers.spark import run_service_account_registry
from .types import AzureInfo, CharmVersion, IntegrationTestsCharms, S3Info

METADATA = yaml.safe_load(Path("./metadata.yaml").read_text())
APP_NAME = METADATA["name"]
BUCKET_NAME = "test-bucket"
PATH_NAME = "spark-events"

load_dotenv()
logger = logging.getLogger(__name__)
logging.getLogger("jubilant.wait").setLevel(logging.WARNING)


def pytest_addoption(parser):
    parser.addoption(
        "--keep-models",
        action="store_true",
        default=False,
        help="keep temporarily-created models",
    )
    parser.addoption(
        "--model",
        action="store",
        help="Juju model to use; if not provided, a new model "
        "will be created for each test which requires one",
    )


@pytest.fixture(scope="module")
def charm_versions() -> IntegrationTestsCharms:
    return IntegrationTestsCharms(
        s3=CharmVersion(name="s3-integrator", channel="2/edge", base="ubuntu@24.04", alias="s3"),
        azure_storage=CharmVersion(
            name="azure-storage-integrator",
            channel="1/edge",
            base="ubuntu@22.04",
            alias="azure-storage",
        ),
        pushgateway=CharmVersion(
            name="prometheus-pushgateway-k8s",
            channel="1/stable",
            base="ubuntu@22.04",
            alias="pushgateway",
        ),
        grafana_agent=CharmVersion(
            name="grafana-agent-k8s", channel="1/stable", base="ubuntu@22.04"
        ),
        istio=CharmVersion(
            name="istio-k8s",
            channel="2/stable",
            base="ubuntu@24.04",
            alias="istio-k8s",
            trust=True,
        ),
        istio_beacon=CharmVersion(
            name="istio-beacon-k8s",
            channel="2/stable",
            base="ubuntu@22.04",
            alias="istio-beacon-k8s",
            trust=True,
        ),
        istio_ingress=CharmVersion(
            name="istio-ingress-k8s",
            channel="2/stable",
            base="ubuntu@24.04",
            alias="istio-ingress-k8s",
            trust=True,
        ),
        oauth2_proxy=CharmVersion(
            name="oauth2-proxy-k8s",
            channel="latest/edge",
            base="ubuntu@22.04",
            alias="oauth2-proxy",
        ),
    )


@pytest.fixture(scope="module")
def namespace():
    """A temporary K8S namespace gets cleaned up automatically."""
    namespace_name = str(uuid.uuid4())
    create_command = ["kubectl", "create", "namespace", namespace_name]
    subprocess.run(create_command, check=True)
    yield namespace_name
    destroy_command = ["kubectl", "delete", "namespace", namespace_name]
    subprocess.run(destroy_command, check=True)


@pytest.fixture(scope="module", autouse=True)
def copy_hub_library_into_charm():
    """Copy the data_interfaces library to the different charm folder."""
    library_path = "lib/charms/spark_integration_hub_k8s/v0/spark_service_account.py"
    install_path = "tests/integration/app-charm/" + library_path
    shutil.copyfile(f"{library_path}", install_path)


@pytest.fixture(scope="module", autouse=True)
def copy_data_interfaces_library_into_charm():
    """Copy the data_interfaces library to the different charm folder."""
    library_path = "lib/charms/data_platform_libs/v0/data_interfaces.py"
    install_path = "tests/integration/app-charm/" + library_path
    shutil.copyfile(f"{library_path}", install_path)


@pytest.fixture(scope="module")
def azure_credentials() -> AzureInfo:
    return {
        "container": "test-container",
        "path": "spark-events",
        "storage-account": "test-storage-account",
        "connection-protocol": "abfss",
        "secret-key": "i-am-secret",
    }


@pytest.fixture(scope="module")
def s3_credentials(request: pytest.FixtureRequest) -> Iterable[S3Info]:
    keep_models = bool(request.config.getoption("--keep-models"))
    access_key = os.environ["S3_ACCESS_KEY"]
    secret_key = os.environ["S3_SECRET_KEY"]
    endpoint_url = os.environ["S3_SERVER_URL"]

    session = boto3.session.Session(aws_access_key_id=access_key, aws_secret_access_key=secret_key)
    s3 = session.resource(
        service_name="s3",
        endpoint_url=endpoint_url,
        verify=False,
        config=Config(
            connect_timeout=60,
            retries={"max_attempts": 4},
            request_checksum_calculation="when_supported",
            response_checksum_validation="when_supported",
        ),
    )
    test_bucket = s3.Bucket(BUCKET_NAME)

    # Delete test bucket if it exists
    if test_bucket in s3.buckets.all():
        logger.info(f"The bucket {BUCKET_NAME} already exists. Deleting it...")
        for obj in test_bucket.objects.all():
            # We need to iterate over keys because delete_objects (plural) has mandatory checksum
            obj.delete()
        test_bucket.delete()

    # Create the test bucket
    s3.create_bucket(Bucket=BUCKET_NAME)
    logger.info(f"Created bucket: {BUCKET_NAME}")
    test_bucket.put_object(Key=os.path.join(PATH_NAME, "touch"))
    yield {
        "endpoint": str(endpoint_url),
        "access_key": str(access_key),
        "secret_key": str(secret_key),
        "bucket": BUCKET_NAME,
        "path": PATH_NAME,
        "ca_bundle_path": os.environ.get("S3_CA_BUNDLE_PATH", ""),
    }

    if not keep_models:
        logger.info("Tearing down test bucket...")
        for obj in test_bucket.objects.all():
            # We need to iterate over keys because delete_objects (plural) has mandatory checksum
            obj.delete()

        test_bucket.delete()


@pytest.fixture()
def service_account(namespace) -> tuple[str, str]:
    """A fixture that creates a service account that has the permission to run spark jobs."""
    username = str(uuid.uuid4())

    stdout, stderr, retcode = run_service_account_registry(
        "create",
        "--username",
        username,
        "--namespace",
        namespace,
    )
    if retcode != 0:
        logger.error(f"Error in creation of service account, stdout={stdout}, stderr={stderr}")
    logger.info(f"Service account: {username} created in namespace: {namespace}")
    return username, namespace


@pytest.fixture(scope="module")
def platform() -> str:
    """Fixture to provide the platform architecture for testing."""
    platforms = {
        "x86_64": "amd64",
        "aarch64": "arm64",
    }
    return platforms.get(machine(), "amd64")


@pytest.fixture(scope="module")
def hub_charm(platform: str) -> Path:
    """Path to the packed integration hub charm."""
    if not (path := next(iter(Path.cwd().glob(f"*-{platform}.charm")), None)):
        raise FileNotFoundError("Could not find packed integration hub charm.")

    return path


@pytest.fixture(scope="module")
def test_charm(platform: str) -> Path:
    if not (
        path := next(
            iter((Path.cwd() / "tests/integration/app-charm").glob(f"*-{platform}.charm")), None
        )
    ):
        raise FileNotFoundError("Could not find packed test charm.")

    return path


@pytest.fixture(scope="module")
def juju(request: pytest.FixtureRequest, platform: str):
    keep_models = bool(request.config.getoption("--keep-models"))
    model = request.config.getoption("--model")
    model_name = str(model)

    if model is None:
        with jubilant.temp_model(keep=keep_models) as juju:
            juju.wait_timeout = 10 * 60
            juju.cli("set-model-constraints", f"arch={platform}")
            yield juju

    else:
        juju = jubilant.Juju()
        juju.model = model_name
        try:
            juju.status()
        except jubilant.CLIError:
            juju.add_model(model_name)

        juju.wait_timeout = 10 * 60
        juju.cli("set-model-constraints", f"arch={platform}")
        yield juju

    if model is not None and not keep_models:
        juju.destroy_model(model_name, destroy_storage=True, force=True)


@pytest.fixture(scope="module")
def lightkube_client() -> lightkube.Client:
    return lightkube.Client()


@pytest.fixture(scope="session")
def browser() -> Iterable[Browser]:
    """Provide a headless browser for UI tests."""
    with sync_playwright() as playwright:
        browser = playwright.chromium.launch(headless=True)
        yield browser
        browser.close()


@pytest.fixture
def context(browser: Browser) -> Iterable[BrowserContext]:
    """Provide a fresh browser context for each UI test."""
    context = browser.new_context(ignore_https_errors=True)
    yield context
    context.close()


@pytest.fixture
def page(context: BrowserContext) -> Iterable[Page]:
    """Provide a browser page for each UI test."""
    page = context.new_page()
    yield page
    page.close()
