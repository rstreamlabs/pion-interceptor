<!-- SPDX-FileCopyrightText: 2026 rstream -->
<!-- SPDX-License-Identifier: MIT -->

# Feedback API compatibility

Keep both feedback import paths available. Existing callers can use
`pkg/rfc8888`, including `WithLoggerFactory`. New WebRTC clients use
`pkg/ccfb`. They share the original types, so a recorder, sender or option
can cross the package boundary.

The TWCC sender remains comparable. Configure its clock and ticker before
binding streams. Avoid copying a sender after use because it owns a mutex.

Before updating the fork, compare the exported API with the previous revision
and test the video producer and distributor with the matching WebRTC module.
