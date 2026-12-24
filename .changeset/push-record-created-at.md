---
"@credo-ts/didcomm-push-notifications": patch
---

fix: give a new `DidCommPushNotificationsFcmRecord` a creation time (and accept one in its props), so it can be stored in a Drizzle table whose `created_at` column is required
