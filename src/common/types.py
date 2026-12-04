# Copyright 2026 Canonical Limited
# See LICENSE file for licensing details.

"""Shared resource types."""

from lightkube.generic_resource import create_namespaced_resource

HTTPRoute = create_namespaced_resource(
    group="gateway.networking.k8s.io",
    version="v1",
    kind="HTTPRoute",
    plural="httproutes",
)
