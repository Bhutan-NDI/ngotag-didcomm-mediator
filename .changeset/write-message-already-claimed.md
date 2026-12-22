---
"@credo-ts/didcomm-transport-queue-dynamodb": patch
---

feat: `addMessage` accepts a `messageId` (from the new `createMessageId`) and a `claimedUntil`, so a mediator that delivers a message itself while it is written can write it already claimed, and `announce: false` to skip the `DidCommMessageQueued` event for such a message
