# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

# vLLM with the ModelExpress client.
#
# vLLM 0.35.0 is the first release with the model loader hooks that
# ModelExpress uses to release and reload weights.
FROM vllm/vllm-openai:v0.35.0@sha256:626d4b152473e627bf5e90e91e4e37a654e9e3701c27926e89acec55a6cc3c56

# --no-deps keeps the NCCL build that the vLLM image ships. A normal install
# replaces it with an older one.
RUN python3 -m pip install --no-cache-dir --no-deps modelexpress==0.8.0 zstandard
