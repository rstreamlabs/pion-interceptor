// SPDX-FileCopyrightText: 2026 rstream
// SPDX-License-Identifier: MIT

package twcc_test

import "github.com/pion/interceptor/pkg/twcc"

// SenderInterceptor was comparable before the clock options were added.
var _ map[twcc.SenderInterceptor]struct{}
