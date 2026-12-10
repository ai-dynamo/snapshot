# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

"""One fixed KServe v2 inference, built from the model's metadata.

inference.kserve_infer runs this file inside the framework Pod with the Pod's
own python3, so it may import only the standard library. Arguments: the
server's base URL, the model name, and the request timeout in seconds.
"""

from __future__ import annotations

import json
import math
import sys
import urllib.request
from typing import Any

MARKER = "__snapshot_e2e_kserve__"


def call(base: str, path: str, timeout: float, body: dict[str, Any] | None = None) -> Any:
    data = None if body is None else json.dumps(body).encode()
    request = urllib.request.Request(base + path, data=data, headers={"Content-Type": "application/json"})
    with urllib.request.urlopen(request, timeout=timeout) as response:
        return json.loads(response.read())


def main() -> None:
    base, model, timeout = sys.argv[1], sys.argv[2], float(sys.argv[3])
    inputs = []
    for tensor in call(base, f"/v2/models/{model}", timeout)["inputs"]:
        shape = [1 if dim < 0 else dim for dim in tensor["shape"]]
        data = [(index % 251) / 251 for index in range(math.prod(shape))]
        inputs.append({"name": tensor["name"], "shape": shape, "datatype": tensor["datatype"], "data": data})
    outputs = call(base, f"/v2/models/{model}/infer", timeout, {"inputs": inputs})["outputs"]
    print(MARKER + json.dumps({output["name"]: output["data"] for output in outputs}))


if __name__ == "__main__":
    main()
