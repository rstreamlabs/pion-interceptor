// SPDX-FileCopyrightText: 2026 rstream
// SPDX-License-Identifier: MIT

package ccfb_test

import (
	"testing"
	"time"

	"github.com/pion/interceptor/pkg/ccfb"
	"github.com/pion/interceptor/pkg/rfc8888"
	"github.com/pion/logging"
	"github.com/stretchr/testify/require"
)

func TestFeedbackPackagesShareOptionsAndTypes(t *testing.T) {
	options := []ccfb.Option{
		rfc8888.WithLoggerFactory(logging.NewDefaultLoggerFactory()),
		ccfb.SendInterval(time.Second),
	}

	factory, err := ccfb.NewSenderInterceptor(options...)
	require.NoError(t, err)
	var legacy *rfc8888.SenderInterceptorFactory = factory
	sender, err := legacy.NewInterceptor("")
	require.NoError(t, err)
	require.IsType(t, &ccfb.SenderInterceptor{}, sender)
	require.NoError(t, sender.Close())

	var recorder *rfc8888.Recorder = ccfb.NewRecorder()
	now := time.Unix(1, 0)
	recorder.AddPacket(now, 123, 1, 0)
	require.NotNil(t, recorder.BuildReport(now, 1200))
}
