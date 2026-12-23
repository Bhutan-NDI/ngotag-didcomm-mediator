# Mediator Askar to Drizzle Migration Runbook

This guide moves a running mediator from Askar storage to Drizzle storage without losing a connection, a
mediation, a push registration or a queued message. It is written for ECS, but every step is a plain command that
works anywhere the mediator image runs.

## What the migration guarantees

- **Nothing is dropped silently.** Every record in the Askar store either gets a place in the target or is left
  out by name in an exclusions list you write. Record types without a Drizzle table, records that point at a
  connection that does not exist, and queued messages that cannot be delivered are all reported. The migration
  does not start while one of them is undecided.
- **Queued messages move too.** Messages the old mediator accepted but had not delivered yet (`MessageRecord`) go
  to the message queue the new mediator uses (DynamoDB or Postgres), with the time they were received, in order
  per connection.
- **The target keeps its foreign keys.** Connections are written before the records that reference them, so no
  constraint is dropped and no "orphan" is deleted afterwards.
- **One run, into an empty target.** A run claims the target before it writes. A second run started against the
  same target, at the same time or later, stops before writing anything.
- **Every record is checked afterwards.** The migration ends by comparing the target with the Askar store record
  by record, checking that every recipient key still leads to its mediation, and that every queued message was
  queued. It reports success only when there are no differences.
- **The Askar store is only read.** It stays as it was, so it remains the fallback.

## Placeholders

```text
<DRIZZLE_DATABASE_URL>           Target Drizzle Postgres URL
<ASKAR_STORE_ID>                 Existing Askar store id
<ASKAR_STORE_KEY>                Existing Askar store key
<ASKAR_DATABASE_HOST>            Existing Askar Postgres host:port
<ASKAR_DATABASE_USER>            Existing Askar Postgres user
<ASKAR_DATABASE_PASSWORD>        Existing Askar Postgres password
<ASKAR_DATABASE_ADMIN_USER>      Existing Askar Postgres admin user
<ASKAR_DATABASE_ADMIN_PASSWORD>  Existing Askar Postgres admin password
```

Pass secrets the way your platform passes them to the mediator (for example a secrets manager reference), not as
plain values in a task definition.

## Before you start

1. **Stop every mediator that uses the Askar store, and keep it stopped.** Scale its service to zero and wait until
   no task is running. Do not start it again after the migration: anything it accepts after the copy is lost.
2. **Back up the Askar database** (for example a snapshot). The migration does not write to it, but the backup is
   your fallback.
3. **Create an empty target database** for Drizzle.
4. **Configure the message queue the new mediator will use** (`MESSAGE_PICKUP__STORAGE__*`), and pass the same
   settings to every migration task. Queued messages are written there.
5. **Run each task as a one-off task, one at a time.** In ECS use **Cluster -> Tasks -> Run task** with one task.
   Never run a migration as a service, and never start a second task while one is running.

## Environment for every task

The migration reads the same configuration as the mediator. Every task below uses:

```json
[
  { "name": "KMS__TYPE", "value": "askar" },
  { "name": "ASKAR__STORE_ID", "value": "<ASKAR_STORE_ID>" },
  { "name": "ASKAR__STORE_KEY", "value": "<ASKAR_STORE_KEY>" },
  { "name": "ASKAR__KEY_DERIVATION_METHOD", "value": "kdf:argon2i:mod" },
  { "name": "ASKAR__DATABASE__TYPE", "value": "postgres" },
  { "name": "ASKAR__DATABASE__HOST", "value": "<ASKAR_DATABASE_HOST>" },
  { "name": "ASKAR__DATABASE__USER", "value": "<ASKAR_DATABASE_USER>" },
  { "name": "ASKAR__DATABASE__PASSWORD", "value": "<ASKAR_DATABASE_PASSWORD>" },
  { "name": "ASKAR__DATABASE__ADMIN_USER", "value": "<ASKAR_DATABASE_ADMIN_USER>" },
  { "name": "ASKAR__DATABASE__ADMIN_PASSWORD", "value": "<ASKAR_DATABASE_ADMIN_PASSWORD>" },
  { "name": "STORAGE__TYPE", "value": "drizzle" },
  { "name": "STORAGE__DIALECT", "value": "postgres" },
  { "name": "STORAGE__DATABASE_URL", "value": "<DRIZZLE_DATABASE_URL>" },
  { "name": "DRIZZLE_DATABASE_URL", "value": "<DRIZZLE_DATABASE_URL>" }
]
```

plus the `MESSAGE_PICKUP__STORAGE__*` settings of the new mediator.

Migration settings, all optional:

| Variable | Meaning |
| --- | --- |
| `MIGRATION__EXCLUSIONS` | Records you decided to leave out, one per line or separated by `;` (see below) |
| `MIGRATION__EXCLUSIONS_FILE` | The same decisions, read from a file instead |
| `MIGRATION__RESUME_MESSAGES` | `true` to finish a run that stopped while queueing messages |
| `MIGRATION__CONCURRENCY` | Writes and lookups in flight at once, default `8` |

## Step 1: create the target schema

```json
{
  "entryPoint": ["sh", "-c"],
  "command": ["pnpm --filter didcomm-mediator-service run drizzle:migrate:postgres"]
}
```

Expected log:

```text
migrations applied successfully
```

Do not change the schema by hand afterwards. Earlier versions of this guide dropped foreign keys and added column
defaults before the data step; that is no longer needed and must not be done.

## Step 2: check (reads only)

```json
{
  "entryPoint": ["sh", "-c"],
  "command": ["pnpm --filter didcomm-mediator-service run migrate-askar-to-drizzle:check"]
}
```

The check reads the Askar store, the target and the message queue, and writes nothing. It logs, per record type,
how many records it found, how many are left out and where the rest go:

```text
ConnectionRecord: 1200 found, 0 left out, 1200 to drizzle
MediationRecord: 1150 found, 0 left out, 1150 to drizzle
MessageRecord: 35 found, 0 left out, 35 to queue
...
Check passed: the migration can start
```

The task exits with `0` when the migration can start and `1` when it cannot. Every reason is logged as an error:

| Reported | What to do |
| --- | --- |
| `... have no place in the target` | A record type with no Drizzle table. Add an adapter for it, or leave the type out with `<type> *` if the new mediator has no use for it. |
| `... points at connection ..., which is not in the Askar store` | A record whose connection no longer exists. Look at the record; leave it out by id if it is dead. |
| `... is queued for connection ..., which is not in the Askar store` | A queued message nobody can collect. Leave it out by id. |
| `... have the same threadId, which the target allows only once` | Records the target would refuse as duplicates, such as two connections from a request a phone sent twice. Look at each; keep the one in use and leave the others out by id, with any record or queued message that points at them. |
| `... cannot be read` | A queued message that is not a DIDComm packed message. Leave it out by id. |
| `Exclusion ... names a record that is not in the Askar store` | A typo in your exclusions. Fix it. |
| `The Askar store holds no connections` | The store id or host points at the wrong (or a new, empty) store. Fix the settings. |
| `The target already holds ...` | The target is not empty. Reset it (see below). |
| `The message queue already holds messages for connection ...` | An earlier attempt queued messages. Clear them from the queue first. |

Warnings (logged as `warn`) do not block. For example, a recipient key that belongs to two mediations already
failed on the old mediator and fails the same way after the migration.

### Leaving records out

Nothing is left out unless you name it. Write one decision per line, with the reason after `#`:

```text
MediationRecord 3f6c0d0e-0000-0000-0000-000000000000  # connection deleted, phone gone
LegacyRecord *                                        # type not used by the new mediator
```

Pass it as `MIGRATION__EXCLUSIONS` (lines separated by `;` if your platform cannot pass newlines; then do not use
`;` inside a reason), or as a file with `MIGRATION__EXCLUSIONS_FILE`. Use the same decisions for every later task.
Run the check again until it passes.

## Step 3: migrate

```json
{
  "entryPoint": ["sh", "-c"],
  "command": ["pnpm --filter didcomm-mediator-service run migrate-askar-to-drizzle"]
}
```

The task claims the target, runs the check again, writes the records, queues the messages and verifies the
result. Expected log:

```text
Check passed: the migration can start
Migrated 1200 ConnectionRecord record(s)
...
Queued 35 message(s)
Verification: 4800 record(s) compared, 1900 routing key(s) checked, 35 message(s) queued, 0 difference(s)
Migration complete and verified
```

Record types that the old mediator stored without a creation time (its push notification registrations) are given
the time of the run, and the log says how many.

If the task fails:

- **Before or while writing records** (anything before `Queueing ... message(s)`): reset the target (see below) and
  start again from step 1.
- **While queueing messages:** run step 3 again with `MIGRATION__RESUME_MESSAGES=true`. It queues only the messages
  not queued yet. A task stopped at exactly the wrong moment may queue one message twice; nothing else repeats.
- **In the verification:** do not start the new mediator. Read the listed differences; reset and start again once
  the cause is fixed.

Do not start the new mediator until the log says `Migration complete and verified` and its record cache is empty
(step 5).

## Step 4: verify again (optional, reads only)

```json
{
  "entryPoint": ["sh", "-c"],
  "command": ["pnpm --filter didcomm-mediator-service run migrate-askar-to-drizzle:verify"]
}
```

Repeats the record-by-record comparison and the routing check at any time before you switch traffic. It exits with
`0` only when there are no differences.

## Step 5: start the new mediator

**Start it with an empty record cache.** With `CACHE__TYPE=redis` the mediator keeps the connection, mediation and
routing records it has read in Redis, with no expiry, and reads them from there before the database. The migration
writes only to the database. If the Redis at `CACHE__REDIS_URL` has ever been used by a mediator (a test run, a
rehearsal, or a run against a target you have since reset), delete the cached records while the new mediator is
stopped:

```sh
redis-cli -u "$CACHE__REDIS_URL" --scan --pattern 'default:*' | xargs -r -n 100 redis-cli -u "$CACHE__REDIS_URL" del
redis-cli -u "$CACHE__REDIS_URL" --scan --pattern 'default:*' | wc -l   # must print 0
```

Only the cache writes `default:*` keys (`default` is the agent's context id). The keys used for delivery between
instances (`server:*`) are left alone.

Start the new mediator with Drizzle storage and the same message queue settings. Leave the old mediator stopped and
keep the Askar store. Do not run `migrate-askar-to-drizzle-delete-storage-records` until the new mediator has run
in production long enough that you no longer need the old store as a fallback.

## Reset the target before starting again

Run this on the target Drizzle database only, never on the Askar database:

```sql
DROP SCHEMA IF EXISTS public CASCADE;
DROP SCHEMA IF EXISTS drizzle CASCADE;

CREATE SCHEMA public;
GRANT ALL ON SCHEMA public TO postgres;
GRANT ALL ON SCHEMA public TO public;
```

This also removes the migration's own bookkeeping (`MediatorMigrationRun`, `MediatorMigrationQueuedMessage`).
Messages already written to the message queue are not removed by it; the next check lists the connections that
have some.

## Optional counts after the migration

```sql
SELECT count(*) FROM public."DidcommConnection";
SELECT count(*) FROM public."DidcommMediation";
SELECT count(*) FROM public."PushNotificationsFcm";
SELECT * FROM public."MediatorMigrationRun";
SELECT count(*) FROM public."MediatorMigrationQueuedMessage";
```

The counts match the check's `to drizzle` and `to queue` numbers. The foreign keys stay in place, so there are no
orphan rows to look for.
