/*
 * SPDX-FileCopyrightText: © 2017-2025 Istari Digital, Inc.
 * SPDX-License-Identifier: Apache-2.0
 */

package tenantclear

import "os"

func readFileAll(path string) ([]byte, error) {
	return os.ReadFile(path)
}
