// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package maintenance

import "fmt"

// testUID returns a name of the form that a sweep accepts: a content UID.
func testUID(n int) string {
	return fmt.Sprintf("00000000-0000-4000-8000-%012d", n)
}
