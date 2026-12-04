# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

# vLLM with the ModelExpress client.
#
# This vLLM nightly image has the model loader hooks that ModelExpress uses to
# release and reload weights. vLLM 0.34.0 and older releases do not.
FROM vllm/vllm-openai:nightly-94e09ea83c2bc6fcdf169fe80694dfb9b97f14c1@sha256:3f80650e404965216b36042caca709598d4163342366d86c4247a06541eca81d

# --no-deps keeps the NCCL build that the vLLM image ships. A normal install
# replaces it with an older one.
RUN python3 -m pip install --no-cache-dir --no-deps modelexpress==0.8.0 zstandard
