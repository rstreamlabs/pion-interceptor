// SPDX-FileCopyrightText: 2026 The Pion community <https://pion.ly>
// SPDX-License-Identifier: MIT

// Package ccfb provides congestion control feedback as specified in RFC 8888.
// Both import paths share the same sender, recorder and option types.
package ccfb

import (
	"time"

	"github.com/pion/interceptor/pkg/rfc8888"
	"github.com/pion/logging"
)

// TickerFactory is a factory to create new tickers.
type TickerFactory = rfc8888.TickerFactory

// SenderInterceptorFactory is an interceptor.Factory for a SenderInterceptor.
type SenderInterceptorFactory = rfc8888.SenderInterceptorFactory

// NewSenderInterceptor returns a factory configured with the supplied options.
func NewSenderInterceptor(opts ...Option) (*SenderInterceptorFactory, error) {
	return rfc8888.NewSenderInterceptor(opts...)
}

// SenderInterceptor sends congestion control feedback as specified in RFC 8888.
type SenderInterceptor = rfc8888.SenderInterceptor

// An Option is a function that can be used to configure a SenderInterceptor.
type Option = rfc8888.Option

// SenderTicker sets the feedback ticker factory.
func SenderTicker(f TickerFactory) Option {
	return rfc8888.SenderTicker(f)
}

// SenderNow sets the clock used to record packet arrival times.
func SenderNow(f func() time.Time) Option {
	return rfc8888.SenderNow(f)
}

// SendInterval sets the interval between feedback reports.
func SendInterval(interval time.Duration) Option {
	return rfc8888.SendInterval(interval)
}

// WithLoggerFactory sets the logger factory for the interceptor.
func WithLoggerFactory(factory logging.LoggerFactory) Option {
	return rfc8888.WithLoggerFactory(factory)
}

// Recorder records incoming RTP packets and their arrival times. Recorder can
// be used to create feedback reports as defined by RFC 8888.
type Recorder = rfc8888.Recorder

// NewRecorder creates a feedback recorder.
func NewRecorder() *Recorder {
	return rfc8888.NewRecorder()
}
