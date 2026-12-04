#!/usr/bin/env python3
# Copyright 2025 Canonical Limited
# See LICENSE file for licensing details.

import logging
import re
from pathlib import Path
from typing import Iterator

import jubilant
import lightkube
import pytest
import yaml
from playwright.sync_api import Error as PlaywrightError
from playwright.sync_api import Page, expect
from tenacity import Retrying, retry_if_exception_type, stop_after_attempt, wait_fixed

from .helpers.auth import (
    create_test_user,
    deploy_identity_setup,
    login_test_user,
    teardown_identity_setup,
)
from .helpers.ingress import (
    deploy_ingress_setup,
    get_http_routes,
    get_ingress_url,
    job_route_exists,
)
from .helpers.integration_hub import (
    assert_eventually,
    deploy_integration_hub_setup,
    integration_hub_secret_exists,
)
from .helpers.istio import (
    deploy_istio_mesh_setup,
)
from .helpers.spark import (
    cleanup_workload_pods,
    get_spark_driver_pods,
    get_spark_executor_pods,
    submit_job_and_get_app_id,
)
from .helpers.ui import assert_job_ui_accessible
from .types import IntegrationTestsCharms, S3Info

logger = logging.getLogger(__name__)

METADATA = yaml.safe_load(Path("./metadata.yaml").read_text())
APP_NAME = METADATA["name"]
CONTAINER_NAME = "test-container"
SECRET_NAME_PREFIX = "integrator-hub-conf-"

TEST_USER_EMAIL = "bikalpa.dhakal@canonical.com"
TEST_USERNAME = "bikalpa"
TEST_PASSWORD = "Password123"
SPARK_UI_AUTH_FILTER = "com.canonical.charmedspark.history.AuthorizationServletFilter"
SPARK_UI_AUTHORIZED_ENTITIES = f"spark.{SPARK_UI_AUTH_FILTER}.param.authorizedEntities"


@pytest.fixture(scope="module")
def hub_and_ingress_setup(
    juju: jubilant.Juju,
    charm_versions: IntegrationTestsCharms,
    hub_charm: str | Path,
    s3_credentials: S3Info,
) -> bool:
    deploy_integration_hub_setup(
        juju=juju,
        hub_charm=hub_charm,
        charm_versions=charm_versions,
        s3_credentials=s3_credentials,
        trust=True,
    )
    deploy_ingress_setup(
        juju=juju,
        charm_versions=charm_versions,
    )
    juju.wait(jubilant.all_active)
    return True


@pytest.fixture(scope="module")
def identity_platform(
    request: pytest.FixtureRequest,
    tmp_path_factory: pytest.TempPathFactory,
) -> Iterator[None]:
    """Deploy IAM and destroy its Terraform resources after authentication tests."""
    work_dir = tmp_path_factory.mktemp("identity")
    checkout_dir = work_dir / "iam-bundle-integration"
    tutorial_dir = checkout_dir / "examples" / "tutorial"
    try:
        logger.info("Deploying the Identity Platform...")
        deploy_identity_setup(checkout_dir)
        yield
    finally:
        if (
            not request.config.getoption("--keep-models")
            and (tutorial_dir / ".terraform").is_dir()
        ):
            logger.info("Tearing down the Identity Platform...")
            teardown_identity_setup(checkout_dir)


@pytest.fixture(scope="module")
def authenticated_hub_setup(
    juju: jubilant.Juju,
    charm_versions: IntegrationTestsCharms,
    request: pytest.FixtureRequest,
    hub_and_ingress_setup: bool,
    identity_platform: None,
) -> Iterator[None]:
    """Integrate the Hub with IAM and remove those integrations afterward."""
    if not juju.model:
        raise ValueError("An explicit Juju model is required for the Integration Hub")
    offers: list[str] = []
    relations: list[tuple[str, str]] = []
    proxy = charm_versions.oauth2_proxy.application_name
    ingress = charm_versions.istio_ingress.application_name
    istio = charm_versions.istio.application_name

    try:
        logger.info("Waiting for the Hub setup to be active and idle...")
        juju.wait(
            lambda status: jubilant.all_active(status) and jubilant.all_agents_idle(status),
            delay=20,
            timeout=2000,
        )
        logger.info("Deploying the OAuth2 proxy charm...")
        juju.deploy(**charm_versions.oauth2_proxy.deploy_dict())
        for offer in ("iam.oauth-offer", "core.send-ca-cert", "core.certificates"):
            alias = offer.split(".", 1)[1]
            logger.info("Consuming offer %s...", offer)
            juju.consume(offer, alias=alias)
            offers.append(alias)

        for relation in (
            (f"{proxy}:oauth", "oauth-offer"),
            (f"{istio}:istio-ingress-config", f"{ingress}:istio-ingress-config"),
            (f"{ingress}:ingress-unauthenticated", f"{proxy}:ingress"),
            (f"{ingress}:forward-auth", f"{proxy}:forward-auth"),
            (f"{APP_NAME}:oauth2-proxy", proxy),
        ):
            logger.info("Integrating %s with %s...", *relation)
            juju.integrate(*relation)
            relations.append(relation)

        logger.info("Waiting for the charm agents to be idle...")
        juju.wait(lambda status: jubilant.all_agents_idle(status), delay=20, timeout=2000)

        for relation in (
            (f"{ingress}:certificates", "certificates"),
            (f"{proxy}:receive-ca-cert", "send-ca-cert"),
        ):
            logger.info("Integrating %s with %s...", *relation)
            juju.integrate(*relation)
            relations.append(relation)

        logger.info("Waiting for the charm to be active and idle...")
        juju.wait(
            lambda status: jubilant.all_active(status) and jubilant.all_agents_idle(status),
            delay=20,
            timeout=2000,
        )
        yield
    finally:
        if not request.config.getoption("--keep-models"):
            for app1, app2 in reversed(relations):
                logger.info("Removing the integration between %s and %s...", app1, app2)
                juju.remove_relation(app1, app2)
            if offers:
                logger.info("Removing the consumed offers: %s", ", ".join(reversed(offers)))
                juju.cli("remove-saas", *reversed(offers))
            logger.info("Waiting for the charm agents to be idle after cleanup...")
            juju.wait(jubilant.all_agents_idle, delay=20, timeout=2000)


def test_deploy_minimal_hub_setup_with_ingress(
    juju: jubilant.Juju,
    hub_and_ingress_setup,
) -> None:
    """Deploy integration hub along with S3 setup."""
    assert hub_and_ingress_setup
    juju.wait(jubilant.all_active)


def test_browse_index_page(juju: jubilant.Juju, page: Page) -> None:
    """The index is accessible and shows no routes before jobs are submitted."""
    ingress_url = get_ingress_url(juju)
    logger.info("Opening the index page at %s...", ingress_url)
    for attempt in Retrying(stop=stop_after_attempt(5), wait=wait_fixed(3), reraise=True):
        with attempt:
            response = page.goto(ingress_url)
            assert response is not None
            assert response.status == 200, f"Index returned HTTP {response.status}"
            expect(page.get_by_role("heading", name="Running Spark applications")).to_be_visible()
            expect(page.get_by_text("0 active application routes")).to_be_visible()
            expect(page.get_by_role("heading", name="No running applications")).to_be_visible()
            expect(page.get_by_role("region", name="Application list")).to_be_hidden()


def test_run_spark_job_and_access_job_ui(
    juju: jubilant.Juju,
    page: Page,
    service_account: tuple[str, str],
    lightkube_client: lightkube.Client,
) -> None:
    """Run a Spark job and open its UI from the index."""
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
        logger.info("Submitting a Spark job...")
        app_id = submit_job_and_get_app_id(
            lightkube_client, namespace=namespace, service_account=service_account_name
        )

        ingress_url = get_ingress_url(juju)
        assert_job_ui_accessible(page, ingress_url, namespace, app_id)
    finally:
        logger.info("Cleaning up Spark workloads in namespace %s...", namespace)
        cleanup_workload_pods(lightkube_client, namespace=namespace)


@pytest.mark.usefixtures("authenticated_hub_setup")
def test_enable_authentication(page: Page) -> None:
    """Create a test user for the authenticated UI tests."""
    logger.info("Creating the test user for the authenticated UI tests...")
    create_test_user(
        page=page,
        email=TEST_USER_EMAIL,
        username=TEST_USERNAME,
        password=TEST_PASSWORD,
    )


@pytest.mark.usefixtures("authenticated_hub_setup")
def test_access_job_ui_unauthenticated(
    juju: jubilant.Juju,
    page: Page,
    service_account: tuple[str, str],
    lightkube_client: lightkube.Client,
) -> None:
    """Unauthenticated requests to the index and a live job redirect to login."""
    service_account_name, namespace = service_account
    logger.info("Monitoring service account %s:%s...", namespace, service_account_name)
    juju.config(APP_NAME, {"monitored-service-accounts": f"{namespace}:{service_account_name}"})
    juju.wait(lambda status: jubilant.all_active(status) and jubilant.all_agents_idle(status))
    logger.info("Waiting for the Hub configuration secret in namespace %s...", namespace)
    assert_eventually(
        lambda: integration_hub_secret_exists(lightkube_client, namespace, service_account_name),
        message="Integration Hub configuration was not created for the Spark service account",
    )

    ingress_url = get_ingress_url(juju).rstrip("/")
    try:
        logger.info("Submitting a Spark job...")
        app_id = submit_job_and_get_app_id(
            lightkube_client, namespace=namespace, service_account=service_account_name
        )
        job_url = f"{ingress_url}/{namespace}/{app_id}/"

        logger.info("Waiting for the UI route of application %s...", app_id)
        assert_eventually(
            lambda: job_route_exists(
                lightkube_client=lightkube_client, namespace=namespace, app_id=app_id
            ),
            message="Spark job UI route was not created",
        )
        for url in (ingress_url, job_url):
            logger.info("Checking that %s redirects to the login page...", url)
            page.context.clear_cookies()
            page.goto(url)
            expect(page).to_have_url(re.compile(r"/ui/login(?:[?#]|$)"), timeout=30000)
            expect(page.get_by_role("heading", name=re.compile(r"^Sign in\b"))).to_be_visible()
            expect(page.get_by_label("Email", exact=True)).to_be_visible()
    finally:
        logger.info("Cleaning up Spark workloads in namespace %s...", namespace)
        cleanup_workload_pods(lightkube_client, namespace=namespace)


@pytest.mark.usefixtures("authenticated_hub_setup")
def test_access_ui_when_authenticated_but_unauthorized(
    juju: jubilant.Juju,
    page: Page,
    service_account: tuple[str, str],
    lightkube_client: lightkube.Client,
) -> None:
    """A signed-in user who is not authorized cannot access the index or job UI."""
    service_account_name, namespace = service_account
    excluded_user = "another-user@example.invalid"
    logger.info("Authorizing only %s to view Spark UIs...", excluded_user)
    juju.config(
        APP_NAME,
        {
            "monitored-service-accounts": f"{namespace}:{service_account_name}",
            "authorized-users": excluded_user,
        },
    )
    juju.wait(lambda status: jubilant.all_active(status) and jubilant.all_agents_idle(status))
    logger.info("Waiting for the authorization configuration to be propagated...")
    assert_eventually(
        lambda: integration_hub_secret_exists(
            lightkube_client,
            namespace,
            service_account_name,
            with_properties={
                "spark.ui.filters": SPARK_UI_AUTH_FILTER,
                SPARK_UI_AUTHORIZED_ENTITIES: excluded_user,
            },
        ),
        message="Spark UI authorization configuration was not propagated",
    )

    ingress_url = get_ingress_url(juju).rstrip("/")
    try:
        logger.info("Submitting a Spark job...")
        app_id = submit_job_and_get_app_id(
            lightkube_client, namespace=namespace, service_account=service_account_name
        )
        job_url = f"{ingress_url}/{namespace}/{app_id}/"

        logger.info("Waiting for the UI route of application %s...", app_id)
        assert_eventually(
            lambda: any(
                route.metadata
                and (route.metadata.labels or {}).get("spark-app-selector") == app_id
                for route in get_http_routes(lightkube_client, namespace, ui_routes_only=True)
            ),
            message="Spark job UI route was not created",
        )
        login_test_user(page, url=ingress_url, email=TEST_USER_EMAIL, password=TEST_PASSWORD)
        logger.info("Checking that the index returns 403 for the unauthorized user...")
        response = page.goto(ingress_url)
        assert response is not None and response.status == 403
        expect(page.get_by_text("User is not authorized to view Spark UIs")).to_be_visible()

        logger.info("Checking that the job UI returns 401 for the unauthorized user...")
        for attempt in Retrying(
            stop=stop_after_attempt(12),
            wait=wait_fixed(5),
            retry=retry_if_exception_type((AssertionError, PlaywrightError)),
            reraise=True,
        ):
            with attempt:
                response = page.goto(job_url)
                assert response is not None and response.status == 401
                assert response.header_value("Authorized") == "False"
    finally:
        logger.info("Cleaning up Spark workloads in namespace %s...", namespace)
        cleanup_workload_pods(lightkube_client, namespace=namespace)


@pytest.mark.usefixtures("authenticated_hub_setup")
def test_access_ui_when_authenticated_and_authorized(
    juju: jubilant.Juju,
    page: Page,
    service_account: tuple[str, str],
    lightkube_client: lightkube.Client,
) -> None:
    """A signed-in authorized user can access the index and job UI."""
    service_account_name, namespace = service_account
    logger.info("Authorizing %s to view Spark UIs...", TEST_USER_EMAIL)
    juju.config(
        APP_NAME,
        {
            "monitored-service-accounts": f"{namespace}:{service_account_name}",
            "authorized-users": TEST_USER_EMAIL,
        },
    )
    juju.wait(lambda status: jubilant.all_active(status) and jubilant.all_agents_idle(status))
    logger.info("Waiting for the authorization configuration to be propagated...")
    assert_eventually(
        lambda: integration_hub_secret_exists(
            lightkube_client,
            namespace,
            service_account_name,
            with_properties={
                "spark.ui.filters": SPARK_UI_AUTH_FILTER,
                SPARK_UI_AUTHORIZED_ENTITIES: TEST_USER_EMAIL,
            },
        ),
        message="Spark UI authorization configuration was not propagated",
    )
    logger.info("Waiting for previous Spark workloads and UI routes to be cleaned up...")
    assert_eventually(
        lambda: (
            not get_spark_driver_pods(lightkube_client, namespace=namespace)
            and not get_spark_executor_pods(lightkube_client, namespace=namespace)
            and not get_http_routes(lightkube_client, namespace, ui_routes_only=True)
        ),
        message="Previous Spark workloads and UI routes were not cleaned up",
    )

    try:
        logger.info("Submitting a Spark job...")
        app_id = submit_job_and_get_app_id(
            lightkube_client, namespace=namespace, service_account=service_account_name
        )
        ingress_url = get_ingress_url(juju).rstrip("/")
        login_test_user(page, url=ingress_url, email=TEST_USER_EMAIL, password=TEST_PASSWORD)
        assert_job_ui_accessible(page, ingress_url, namespace, app_id)
    finally:
        logger.info("Cleaning up Spark workloads in namespace %s...", namespace)
        cleanup_workload_pods(lightkube_client, namespace=namespace)


@pytest.mark.usefixtures("authenticated_hub_setup")
def test_access_ui_in_meshed_setup(
    juju: jubilant.Juju,
    charm_versions: IntegrationTestsCharms,
    page: Page,
    service_account: tuple[str, str],
    lightkube_client: lightkube.Client,
    platform: str,
) -> None:
    """Open an authenticated Spark job UI with ambient mesh enabled."""
    if platform == "arm64":
        pytest.skip("Ambient mesh is not available on arm64 yet")

    logger.info("Deploying the Istio mesh setup...")
    deploy_istio_mesh_setup(
        juju=juju,
        charm_versions=charm_versions,
        deploy_istio=False,  # At this point istio has already been deployed
    )
    service_account_name, namespace = service_account
    logger.info("Authorizing %s to view Spark UIs...", TEST_USER_EMAIL)
    juju.config(
        APP_NAME,
        {
            "monitored-service-accounts": f"{namespace}:{service_account_name}",
            "authorized-users": TEST_USER_EMAIL,
        },
    )
    juju.wait(lambda status: jubilant.all_active(status) and jubilant.all_agents_idle(status))
    logger.info("Waiting for the Hub configuration secret in namespace %s...", namespace)
    assert_eventually(
        lambda: integration_hub_secret_exists(lightkube_client, namespace, service_account_name),
        message="Integration Hub configuration was not created for the Spark service account",
    )
    logger.info("Waiting for previous Spark workloads and UI routes to be cleaned up...")
    assert_eventually(
        lambda: (
            not get_spark_driver_pods(lightkube_client, namespace=namespace)
            and not get_spark_executor_pods(lightkube_client, namespace=namespace)
            and not get_http_routes(lightkube_client, namespace, ui_routes_only=True)
        ),
        message="Previous Spark workloads and UI routes were not cleaned up",
    )

    try:
        logger.info("Submitting a Spark job...")
        app_id = submit_job_and_get_app_id(
            lightkube_client, namespace=namespace, service_account=service_account_name
        )
        ingress_url = get_ingress_url(juju).rstrip("/")
        login_test_user(page, url=ingress_url, email=TEST_USER_EMAIL, password=TEST_PASSWORD)

        assert_job_ui_accessible(page, ingress_url, namespace, app_id)
    finally:
        logger.info("Cleaning up Spark workloads in namespace %s...", namespace)
        cleanup_workload_pods(lightkube_client, namespace=namespace)
