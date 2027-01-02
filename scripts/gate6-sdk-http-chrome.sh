#!/bin/sh
# The Chrome of the gate's browser image, for a container without user namespaces.
exec /ms-playwright/chromium-1248/chrome-linux-arm64/chrome --no-sandbox "$@"
