---
"@credo-ts/didcomm-transport-queue-postgres": patch
---

fix: store a queued message with the `receivedAt` it was added with (e.g. a message migrated from another mediator), and return messages taken for delivery oldest first
