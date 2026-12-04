#!/usr/bin/env python3
# Copyright 2026 Canonical Limited
# See LICENSE file for licensing details.

"""Helpers for testing the Spark UI index and job UI."""

import logging

from playwright.sync_api import Error as PlaywrightError
from playwright.sync_api import Page, expect
from tenacity import Retrying, retry_if_exception_type, stop_after_attempt, wait_fixed

logger = logging.getLogger(__name__)


def assert_job_ui_accessible(page: Page, ingress_url: str, namespace: str, app_id: str) -> None:
    """Check that the index lists the job and its Spark UI opens."""
    logger.info("Checking that the index at %s lists application %s...", ingress_url, app_id)
    rows = page.locator("tbody tr")
    for attempt in Retrying(
        stop=stop_after_attempt(12),
        wait=wait_fixed(5),
        retry=retry_if_exception_type((AssertionError, PlaywrightError)),
        reraise=True,
    ):
        with attempt:
            response = page.goto(ingress_url)
            assert response is not None and response.status == 200
            expect(page.get_by_text("1 active application routes")).to_be_visible(timeout=3000)
            expect(rows).to_have_count(1, timeout=3000)
            expect(rows.first.get_by_text(namespace, exact=True)).to_be_visible()
            expect(rows.first.get_by_text(app_id, exact=True)).to_be_visible()

    logger.info("Opening the Spark UI of application %s from the index...", app_id)
    with page.expect_popup() as popup:
        rows.first.get_by_role("link", name="Open UI for").click()
    spark_ui = popup.value
    for attempt in Retrying(
        stop=stop_after_attempt(12),
        wait=wait_fixed(5),
        retry=retry_if_exception_type((AssertionError, PlaywrightError)),
        reraise=True,
    ):
        with attempt:
            if attempt.retry_state.attempt_number > 1:
                spark_ui.reload()
            expect(spark_ui).to_have_title("long-running-test-job - Spark Jobs", timeout=3000)
            expect(spark_ui.get_by_role("heading", name="Spark Jobs")).to_be_visible()
            expect(spark_ui.get_by_role("link", name="Executors", exact=True)).to_be_visible()
