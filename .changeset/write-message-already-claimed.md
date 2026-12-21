---
"@credo-ts/didcomm-transport-queue-dynamodb": patch
---

feat: `addMessage` accepts a `messageId` (from the new `createMessageId`) and a `claimedUntil`, so a mediator that delivers a message itself while it is written can write it already claimed
