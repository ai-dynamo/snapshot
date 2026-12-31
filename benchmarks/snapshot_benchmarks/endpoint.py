# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

"""Sends one HTTP request to a pod port through the Kubernetes API server.

`compare` stops its clock at the first correct answer from the replica. The
request goes through a port-forward of the Python Kubernetes client, so the
tool needs no `kubectl` and no route into the cluster network.
"""

from __future__ import annotations

import http.client
import json

from kubernetes import client
from kubernetes.stream import portforward


class EndpointUnavailable(Exception):
    """The port-forward or the HTTP exchange failed before a response."""


class PortForwardEndpoint:
    def __init__(self, namespace: str, pod: str, port: int):
        self.namespace = namespace
        self.pod = pod
        self.port = port

    def post_json(
        self, path: str, body: dict, timeout: float
    ) -> tuple[int, dict | None]:
        """Opens a new port-forward, sends one POST, and closes it again. A
        new forward for each request keeps a broken stream from a starting
        container out of the next poll. The call can block for the forward
        setup plus up to `timeout` for the response."""
        try:
            forward = portforward(
                client.CoreV1Api().connect_get_namespaced_pod_portforward,
                self.pod,
                self.namespace,
                ports=str(self.port),
            )
        except Exception as exc:  # noqa: BLE001 - ApiException(status=0) and socket errors
            raise EndpointUnavailable(f"port-forward to {self.pod}: {exc}") from exc
        try:
            sock = forward.socket(self.port)
            sock.settimeout(timeout)
            connection = http.client.HTTPConnection("localhost", self.port)
            # The forwarded socket is already connected; HTTPConnection uses
            # it as is and does not open its own.
            connection.sock = sock
            payload = json.dumps(body).encode()
            connection.request(
                "POST",
                path,
                body=payload,
                headers={"Content-Type": "application/json", "Connection": "close"},
            )
            response = connection.getresponse()
            status = response.status
            data = response.read()
        except (OSError, http.client.HTTPException) as exc:
            error = forward.error(self.port)
            detail = f"{exc}; port-forward error: {error}" if error else str(exc)
            raise EndpointUnavailable(f"POST {path} to {self.pod}: {detail}") from exc
        finally:
            forward.close()
        try:
            parsed = json.loads(data)
        except ValueError:
            parsed = None
        return status, parsed if isinstance(parsed, dict) else None
