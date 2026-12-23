-- Indexes for the lookups the mediator makes for every message. Credo's 0.6 migrations only create primary keys, so
-- without these each lookup reads the whole table. The names start with "mediator_" so they cannot clash with the
-- indexes later Credo versions create themselves.
CREATE INDEX "mediator_push_connection_id_idx" ON "PushNotificationsFcm" USING btree ("context_correlation_id","connection_id");--> statement-breakpoint
CREATE INDEX "mediator_mediation_connection_id_idx" ON "DidcommMediation" USING btree ("context_correlation_id","connection_id");--> statement-breakpoint
CREATE INDEX "mediator_mediation_recipient_keys_idx" ON "DidcommMediation" USING gin ("recipient_keys") WITH (fastupdate = off);--> statement-breakpoint
CREATE INDEX "mediator_connection_did_idx" ON "DidcommConnection" USING btree ("context_correlation_id","did");--> statement-breakpoint
CREATE INDEX "mediator_connection_their_did_idx" ON "DidcommConnection" USING btree ("context_correlation_id","their_did");--> statement-breakpoint
CREATE INDEX "mediator_did_did_idx" ON "Did" USING btree ("context_correlation_id","did");--> statement-breakpoint
CREATE INDEX "mediator_did_alternative_dids_idx" ON "Did" USING gin ("alternative_dids") WITH (fastupdate = off);--> statement-breakpoint
CREATE INDEX "mediator_did_recipient_key_fingerprints_idx" ON "Did" USING gin ("recipient_key_fingerprints" jsonb_path_ops) WITH (fastupdate = off);
