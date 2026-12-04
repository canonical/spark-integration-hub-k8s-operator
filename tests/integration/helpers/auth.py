#!/usr/bin/env python3
# Copyright 2026 Canonical Limited
# See LICENSE file for licensing details.

"""Deploy the Canonical Identity Platform tutorial."""

import logging
import re
import subprocess
from pathlib import Path

import jubilant
from playwright.sync_api import Page, expect

logger = logging.getLogger(__name__)


def deploy_identity_setup(checkout_dir: Path) -> None:
    """Deploy the Identity Platform tutorial and disable MFA for the test user.

    The documentation for the Identity Platform tutorial can be found at
    https://canonical-identity.readthedocs-hosted.com/identity-platform/tutorial/canonical-identity-platform/.

    """
    if checkout_dir.exists():
        raise FileExistsError(f"Identity Platform checkout already exists: {checkout_dir}")

    logger.info("Cloning the Identity Platform tutorial into %s", checkout_dir)
    subprocess.run(
        [
            "git",
            "clone",
            "--branch",
            "v1.0.2",
            "--single-branch",
            "https://github.com/canonical/iam-bundle-integration.git",
            str(checkout_dir),
        ],
        check=True,
    )
    tutorial_dir = checkout_dir / "examples" / "tutorial"
    logger.info("Initializing Terraform for the Identity Platform...")
    subprocess.run(["terraform", "init"], cwd=tutorial_dir, check=True)
    logger.info("Applying the Identity Platform Terraform plan...")
    subprocess.run(
        ["terraform", "apply", "-auto-approve", "-var", 'kratos={config={enforce_mfa="false"}}'],
        cwd=tutorial_dir,
        check=True,
    )

    logger.info("Waiting for the Identity Platform to become active and idle...")
    iam = jubilant.Juju(model="iam")
    iam.wait(
        lambda status: jubilant.all_active(status) and jubilant.all_agents_idle(status),
        delay=20,
        timeout=2000,
    )


def teardown_identity_setup(checkout_dir: Path) -> None:
    """Teardown the identity setup that was deployed using Terraform."""
    tutorial_dir = checkout_dir / "examples" / "tutorial"
    logger.info("Tearing down the Identity Platform setup...")
    subprocess.run(
        ["terraform", "state", "rm", "juju_offer.send_ca_certificate"],
        cwd=tutorial_dir,
        check=True,
    )  # Upstream has duplicate resource for send_ca_cert, so "terraform destroy" crashes
    logger.info("Destroying the Identity Platform Terraform resources...")
    subprocess.run(
        ["terraform", "destroy", "-auto-approve"],
        cwd=tutorial_dir,
        check=True,
    )


def create_test_user(page: Page, *, email: str, username: str, password: str) -> None:
    """Create a local Kratos admin account and set its password using the recovery UI."""
    if not password:
        raise ValueError("A password is required for the test user")

    iam = jubilant.Juju(model="iam")
    logger.info(f"Creating admin user {email}...")
    task = iam.run(
        "kratos/0",
        "create-admin-account",
        {"email": email, "username": username},
    )
    recovery_link = task.results.get("recovery-link")
    recovery_code = task.results.get("recovery-code")
    if not isinstance(recovery_link, str) or not recovery_link:
        raise ValueError("Kratos did not return a recovery link")
    if not isinstance(recovery_code, str) or not recovery_code:
        raise ValueError("Kratos did not return a recovery code")

    logger.info(f"Setting the password for {email} through the recovery link...")
    page.goto(recovery_link)
    page.get_by_label("Recovery code").fill(recovery_code)
    page.get_by_role("button", name="Submit", exact=True).click()
    page.get_by_label("New password", exact=True).fill(password)
    page.get_by_label("Confirm New password", exact=True).fill(password)
    page.get_by_role("button", name="Reset password", exact=True).click()
    expect(page.get_by_role("heading", name="Sign in")).to_be_visible()


def login_test_user(page: Page, *, url: str, email: str, password: str) -> None:
    """Sign in a local user with MFA disabled in the test Identity Platform."""
    logger.info(f"Signing in {email} at {url}...")
    page.goto(url)
    expect(page).to_have_url(re.compile(r"/ui/login(?:[?#]|$)"), timeout=30000)
    page.get_by_label("Email", exact=True).fill(email)
    page.get_by_role("textbox", name="Password Reset password").fill(password)
    page.get_by_role("button", name="Sign in", exact=True).click()

    logger.info("Waiting to be redirected back to %s after sign in...", url)
    expect(page).to_have_url(
        re.compile(rf"^{re.escape(url.rstrip('/'))}/?(?:[?#].*)?$"), timeout=30000
    )
