# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

# vLLM with the ModelExpress client.
#
# vLLM 0.35.0 is the first release with the model loader hooks that
# ModelExpress uses to release and reload weights.
FROM vllm/vllm-openai:v0.35.0@sha256:d1fdd7c61c747b95f00d537e5209733025e207e32b6af81ab3028ccf424cbef0

# --no-deps keeps the NCCL build that the vLLM image ships. A normal install
# replaces it with an older one.
RUN python3 -m pip install --no-cache-dir --no-deps modelexpress==0.8.0 zstandard
