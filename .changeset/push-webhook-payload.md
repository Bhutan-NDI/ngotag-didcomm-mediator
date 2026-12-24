---
"didcomm-mediator-service": patch
---

fix: send `messageType` and the new `webhookClientCode` setting (as `clientCode`) with a push webhook, and do not call it for a wallet without a device token. The webhook is now also called when Firebase is not configured
