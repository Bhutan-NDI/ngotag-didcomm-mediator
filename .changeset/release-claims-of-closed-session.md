---
"@credo-ts/didcomm-transport-queue-dynamodb": patch
---

fix: return each taken message's `claimedUntil`, and add `releaseClaims` so a mediator can give back the claims of a delivery whose live session closed before the recipient acknowledged it, instead of waiting for them to lapse
