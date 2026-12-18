# 🔖 Changelog

## Unreleased

## v4.1.0 (2026-12-18)

Features:

- Support the `IDENTITY_PLATFORM_STRATEGY_ALLOW_BODY_TOKEN` and `IDENTITY_PLATFORM_STRATEGY_ALLOW_QUERY_TOKEN` configuration keys in the `IdentityPlatformStrategy`. When set to `false`, the `access_token` body property or query parameter is ignored, and the token is only read from the remaining sources (e.g. the `Authorization` header).

Fixes:

- Setting `IDENTITY_PLATFORM_STRATEGY_CHECK_REVOKED_TOKEN` to `false` no longer enables the revocation check in the `IdentityPlatformStrategy`. The check is only enabled when the value is `true`.

## v4.0.0 (2026-11-10)

See the changelog of the beta releases.

## v4.0.0-beta.1 (2026-10-27)

Breaking changes:

- Declare most dependencies as peer dependencies.
- Remove the `idColumn` and `leaseExpirationColumn` options of the `SpannerOutboxSender` and `SpannerOutboxTransactionModule`, along with the `SPANNER_OUTBOX_ID_COLUMN` and `SPANNER_OUTBOX_LEASE_EXPIRATION_COLUMN` environment variables. The column names are now obtained from the `@SpannerColumn` decorators of the outbox event type's `id` and `leaseExpiration` properties, and an `InvalidEntityDefinitionError` is thrown at startup if either decorator is missing.
- `SpannerOutboxSender` requires the `id` column to be the only column in the primary key of the outbox table, and throws an `InvalidEntityDefinitionError` otherwise. The `successfulUpdateSql` property is removed.
- `CloudTasksInfo` and `CloudSchedulerInfo` no longer have `class-transformer` and `class-validator` decorators, and can no longer be parsed from request headers using `parseObject`. They now have a constructor accepting all their properties.
- Remove the `FirestoreAdminClient` provider from the `FirebaseModule`, along with its export. Creating the client at startup was costly, and it was not used by the runtime. Services needing it should create it themselves.
- Remove the `poolOptions` option of `SpannerModule.forRoot`, the `SPANNER_SESSION_POOL_OPTIONS_FOR_SERVICE` and `SPANNER_SESSION_POOL_OPTIONS_FOR_CLOUD_FUNCTIONS` constants, the conversion of session pool errors (`SessionPoolExhaustedError` and session acquisition timeouts) to `TemporarySpannerError`, the `spannerLeaks` field logged when closing the Spanner client fails, and `catchSpannerDatabaseErrors`. Since `@google-cloud/spanner` 9.1, the client only uses multiplexed sessions, the session pool is never used, and the `Database` no longer emits `error` events.
- `SpannerStateTransaction.delete` no longer reads the entity before deleting it, and no longer throws an `EntityNotFoundError` if the entity does not exist, consistently with the `FirestoreStateTransaction`. This saves a Spanner read, e.g. when releasing a lock using the `LockManager`.
- `convertFirestoreTimestampsToDates` converts `Timestamp`s in place in arrays and plain objects, rather than returning a copy. The Firestore converter uses it on the object returned by `snapshot.data()`, which avoids copying the document data before `plainToInstance`.
- Rows returned by `SpannerEntityManager.query`, `queryStream`, and `queryBatches` without an `entityType` contain `Date`s rather than `PreciseDate`s for `TIMESTAMP` values (top-level values and elements of top-level arrays), consistently with typed rows. This ensures they are serialized with millisecond precision by `JSON.stringify`, e.g. in responses and events. The `preciseDates` option can be set to `true` to keep `PreciseDate`s. `DATE` values are not converted, and are serialized as `YYYY-MM-DD`.
- Pub/Sub messages whose data is not valid Base64 are no longer rejected with a `400` error, which caused them to be redelivered or dead-lettered. They now fail the deserialization of the event, which is logged as an invalid event, and are acknowledged.

Features:

- Implement `SpannerEntityManager.blindDelete`, which deletes an entity without reading it first.
- Support the `sequentialSoftDeleteLookups` option in `FirestorePubSubTransactionModule.forRoot`, also read from the `FIRESTORE_SEQUENTIAL_SOFT_DELETE_LOOKUPS` environment variable. When enabled, state transactions only read the soft-deleted version of a document if the active one does not exist, in a second request. This avoids looking up the soft-deleted document when the active one exists, at the cost of an additional round trip when it does not.
- Implement `SpannerEntityManager.upsert`, which inserts or updates entities using an `insert_or_update` mutation, without reading them first. Contrary to `replace`, interleaved child rows are kept, and columns for `undefined` properties keep their current value.

Chores:

- Depend on `google-gax` rather than `@grpc/grpc-js`, and import gRPC status codes from it.

Fixes:

- Delete successfully published events from the outbox using blind delete mutations committed with `writeAtLeastOnce`, rather than DML in a read-write transaction.
- Check the Pub/Sub push payload and the Cloud Tasks and Cloud Scheduler headers manually rather than using `parseObject`.
- Retry transactions failing with a `TransactionOldTimestampError` in the `SpannerOutboxTransactionRunner`, outside of the Spanner transaction.
- Do not wait for the rollback response before rethrowing an error in `SpannerEntityManager.transaction`, which saves one Spanner round trip for failed transactions. An error during the rollback no longer replaces the original error.
- Map pino levels to Cloud Logging severities using a level formatter in `googlePinoConfiguration`, rather than a `logMethod` hook.
- Read the active and soft-deleted versions of a document in a single request in `FirestoreReadOnlyStateTransaction.get` and `FirestoreStateTransaction.get`, rather than reading the soft-deleted document after the active one. `FirestoreStateTransaction.set` and `delete` no longer delete documents that were read in the transaction and are known not to exist.
- Remove the filtering of `undefined` rows in `SpannerEntityManager.queryStream`.

## v3.0.0 (2026-09-07)

See the changelog of the beta releases.

## v3.0.0-beta.1 (2026-09-07)

Breaking changes:

- Upgrade to NestJS 12 and `@causa/runtime` 3.
- Upgrade the minimum Node.js version to `22.12`, as required by NestJS 12.
- The `SpannerHealthIndicator`, `PubSubHealthIndicator`, and `FirestoreHealthIndicator` no longer extend the (removed) `BaseHealthIndicatorService`.
- Remove the deprecated `SpannerEntityManager.sqlTableName` method, in favor of `SpannerEntityManager.sqlTable`.

Features:

- Export the `SnapshotFunction` and `SpannerTransactionFunction` types.

Chores:

- Set most logs to debug level.

Fixes:

- Map the pino `trace` level to the `DEBUG` Cloud Logging severity, instead of `CRITICAL`.
- Ensure `CloudTasksScheduler.schedule` does not mutate the HTTP request passed by the caller.

## v2.0.1 (2026-07-31)

Fixes:

- Ensure `PubSubFixture.expectNoMessage` and `PubSubFixture.clear()` wait for all the published messages, and do not wait for messages that failed to be published.
- Make `FirestoreFixture.clear()` a no-op when the application does not provide a `Firestore` instance, such that the fixture (and `createGoogleFixtures`) can be used with applications that do not rely on Firestore.
- Ensure the `PubSubFixture` deletes the temporary topic it created when the corresponding subscription cannot be created.
- Make the `SpannerFixture` create its temporary database from the factory replacing the `Database` provider, rather than eagerly during initialization. No database is created for applications that do not provide a `Database`.

## v2.0.0 (2026-06-12)

See the changelog of the beta releases.

## v2.0.0-beta.1 (2026-06-10)

Breaking changes:

- Upgrade the minimum Node.js version to `22`.
- Remove the `getDefaultFirebaseApp` utility in favor of `initializeApp`.
- The `@FirestoreCollection` decorator no longer accepts a `name`. Instead, the `path` function returns the full path of a document from the root of the database, as an array of segments.
- Remove the `FirestoreCollectionsModule`, the `@InjectFirestoreCollection` decorator, and the `FirestoreCollectionResolver`. Document and collection references can be obtained from the `Firestore` instance using `getReferenceForFirestoreDocument` and the new `getFirestoreCollection` utility.
- The `FirestoreFixture` no longer creates temporary collections. Instead, it makes the application use a separate Firestore database with a random ID, which is entirely cleared between tests using the Firestore emulator REST API.
- Remove the `firestoreTypes` option from `createGoogleFixtures`.

Features:

- Support the `databaseId` setting in the `FirebaseModule` Firestore options, to use a named database.
- Implement the `clearFirestoreDatabase` testing utility, which clears all documents in a database using the Firestore emulator REST API.

Chores:

- Upgrade dependencies.

## v1.8.0 (2026-04-02)

Features:

- Implement the `SpannerOutboxFixture`, which disables outbox polling and updates during tests.

## v1.7.0 (2026-03-10)

Features:

- Allow Spanner SQL statement parameter type to be specified as a simple string.
- Wait for all messages to have been received in `PubSubFixture.expectNoMessage` and `PubSubFixture.clear()`.

## v1.6.2 (2026-02-06)

Chore:

- Upgrade dependencies.

## v1.6.1 (2026-02-04)

Fixes:

- Export Cloud Tasks and Cloud Scheduler fixtures.

## v1.6.0 (2026-01-27)

Features:

- Export the `SqlParamFieldType` type for Spanner SQL parameters.
- Provide the `SpannerEntityManager.ParamTypeStructArray` utility.
- Implement the `CloudTasksEventHandlerInterceptor` for Cloud Tasks event handlers.
- Implement the `CloudSchedulerEventHandlerInterceptor` for Cloud Scheduler event handlers.
- Make the `PubSubEventHandlerInterceptor` accept `EventHandlerInterceptorOptions`.
- Implement `expectMessages`, `expectEvents`, and `getReceivedMessages` in the `PubSubFixture`.

Chores:

- Make error handling more robust for the Spanner client retry logic.

## v1.5.3 (2026-01-23)

Fixes:

- Always convert Spanner errors in `SpannerEntityManager.queryStream`.

## v1.5.2 (2026-01-12)

Chores:

- Use the `HealthIndicatorService` in existing health indicators.

Fixes:

- Ensure a Spanner column value stored as an integer will not lose precision.
- Convert `getSnapshot` Spanner errors when streaming a query.

## v1.5.1 (2026-01-08)

Fixes:

- Work around Spanner client bug by always using a transaction (or snapshot) when streaming query results.

## v1.5.0 (2025-11-19)

Features:

- Define additional SQL statement types.

Fixes:

- Ignore `undefined` rows when streaming query results from Spanner.

Chores:

- Work around Spanner bugs in tests and fixtures.

## v1.4.1 (2025-11-18)

Fixes:

- Rollback usage of Node.js 22, and update the Spanner features accordingly.

## v1.4.0 (2025-11-06)

Features:

- Support an array of elements in `FirestoreCollection` `path` function.
- Support nested primary keys in Spanner entities.
- Implement asynchronous iterables for Spanner queries with `queryBatches` and `queryStream`.

Fixes:

- Adapt to base runtime type constraints for transactions to implement the corresponding readonly transaction.

## v1.3.0 (2025-10-20)

Features:

- Export the `SqlStatement` type.

Fixes:

- Ensure the soft-deleted Firestore collection suffix is appended to the child collection.

## v1.2.0 (2025-10-01)

Features:

- Add the `forProperties` and `alias` options to `SpannerEntityManager.sqlColumns`.

Chores:

- `SpannerEntityManager.sqlTableName` has been renamed to `SpannerEntityManager.sqlTable`. The previous method is still available but deprecated.

## v1.1.0 (2025-08-05)

Features:

- Expose request options for `SpannerEntityManager` `query` and `find` methods.
- Support the `tag` option for `SpannerEntityManager.transaction`, and expose it through the `SpannerOutboxTransactionRunner` as well.
- Update the `DEFAULT_PUBLISH_OPTIONS` for Pub/Sub, to allow for minimal batching of messages.
- Implement shard round-robin querying in the `SpannerOutboxSender`.

## v1.0.0 (2025-07-18)

See the changelog of the release candidates.

## v1.0.0-rc.2 (2025-07-16)

Chores:

- Use `throwHttpErrorResponse` rather than throwing error classes that have been removed.
- Adapt to breaking change for state transactions to return `null`.

## v1.0.0-rc.1 (2025-07-15)

Breaking changes:

- Upgrade the minimum Node.js version to `20`.
- Remove the `SpannerPubSubTransactionRunner` in favor of the `SpannerOutboxTransactionRunner`.
- Adapt and define the `SpannerStateTransaction` and `SpannerReadOnlyStateTransaction` to new transaction semantics.
- Replace the `SpannerTransaction` by the `SpannerOutboxTransaction`.
- Adapt the `SpannerOutboxTransactionRunner` to the new `OutboxTransactionRunner` base class.
- Adapt and define the `FirestoreStateTransaction` and `FirestoreReadOnlyStateTransaction` to new transaction semantics.
- Adapt the `FirestorePubSubTransactionRunner` to the new `OutboxTransactionRunner` base class.
- Replace the `overrideFirebaseApp` test utility with `FirebaseFixture`.
- Replace the `overrideFirestoreCollections` and `getFirestoreCollectionFromModule` by the `FirestoreFixture`.
- Adapt the `AuthUsersFixture` to the `Fixture` interface.
- Adapt the `PubSubFixture` to the `Fixture` and `EventFixture` interfaces.
- Replace the `overrideAppCheck` test utility with the `AppCheckFixture`.
- Replace the `GoogleAppFixture` with `createGoogleFixtures`.
- Remove the nested type feature from the `SpannerEntityManager`.
- Remove `runInExistingOrNew[ReadOnly]Transaction` in favor of options in `transaction` and `snapshot`.

Features:

- Create the `SpannerFixture` using the existing `createDatabase` utility.

## v0.40.0 (2025-05-28)

Breaking changes:

- Set `ignoreUndefinedProperties: true` as the default in Firestore settings.

Features:

- Expose Firestore settings through the `FirebaseModule`.

## v0.39.1 (2025-03-05)

Chores:

- Upgrade dependencies.

## v0.39.0 (2025-02-27)

Breaking changes:

- Revert inefficient Spanner outbox optimization part of the previous release.

## v0.38.0 (2025-02-27)

Breaking changes:

- Require the Spanner outbox table to have a `publishedAt` column. This optimizes the fetching of events by avoiding the scan of recently deleted rows (kept by Spanner before garbage collection). The `publishedAt` is used as a TTL column, instead of directly deleting the rows.

## v0.37.1 (2025-02-18)

Fixes:

- Fix `SpannerReadWriteTransactionOption` name.

## v0.37.0 (2025-02-17)

Features:

- Define common types for functions that optionally accept a transaction.

Fixes:

- Avoid locking the entire `OutboxEvent` table when fetching events.

## v0.36.0 (2025-02-14)

Features:

- Accept `nestApplicationOptions` when creating a `GoogleAppFixture`.

## v0.35.4 (2025-01-06)

Chores:

- Upgrade dependencies.

## v0.35.3 (2024-12-04)

Fixes:

- Adapt to the Causa runtime breaking changes and avoid `OutboxEventTransaction` reuse.

## v0.35.2 (2024-12-03)

Chores:

- Use the Causa `Logger` and set the context in the `PubSubEventHandlerInterceptor`.
- Change `PubSubPublisher` logs to avoid conflicting with the `PubSubEventHandlerInterceptor`.
- Catch and log errors when closing the Spanner client during shutdown.

## v0.35.1 (2024-12-02)

Chores:

- Overwrite the default outbox lease duration when the publisher is Pub/Sub.

## v0.35.0 (2024-11-29)

Breaking changes:

- Configure the `PubSubPublisher` using a Causa `(Pino)Logger`.

Chores:

- Set the context for all loggers.

Fixes:

- Fix suggested DDL for `SpannerOutboxEvent`.

## v0.34.0 (2024-11-27)

Breaking changes:

- Move and rename the `SpannerTransaction` (from `SpannerPubSubTransaction`) for reuse.

Features:

- Implement new `PreparedEvent` feature for the `PubSubPublisher`.
- Define the `SpannerReadWriteTransaction` type to avoid relying directly on the Spanner client.
- Implement the `SpannerOutboxTransactionRunner`.

## v0.33.1 (2024-11-18)

Fixes:

- Export `HttpMethod` as value and not just type.

## v0.33.0 (2024-11-14)

Features:

- Officially support Node.js 22.

Chores:

- Upgrade dependencies.

## v0.32.1 (2024-09-19)

Fix:

- Revert the `FirestoreHealthIndicator` getting the database, as this is counted as a database operation with an extremely low quota.

## v0.32.0 (2024-09-19)

Features:

- Make the `FirebaseModule` provide the `FirestoreAdminClient`.
- Make the `FirestoreHealthIndicator` get the database instead of listing collections.

## v0.31.0 (2024-09-13)

Features:

- Implement `CloudTasksScheduler.getQueuePath`, to get the full resource name for a queue from the configuration.

## v0.30.0 (2024-09-04)

Features:

- Export `getFirestoreCollectionInjectionName` to get the injection token for a Firestore collection.

## v0.29.0 (2024-07-19)

Features:

- Support testing Pub/Sub attributes in higher-level test functions (`PubSubFixture.expectEventInTopic` and `GoogleAppFixture.expectMutatedVersionedEntity`).

## v0.28.0 (2024-07-04)

Features:

- Redact the `X-Firebase-AppCheck` header by default in the `googlePinoConfiguration`.

## v0.27.1 (2024-05-30)

Fixes:

- Add `RESOURCE_EXHAUSTED` to the list of retryable statuses for Spanner errors.
- Close the Pub/Sub client after having deleted all topic fixtures.

## v0.27.0 (2024-05-24)

Features:

- Provide the `overrideAppCheck` testing utility.
- Disable the `AppCheckGuard` by default in the `GoogleAppFixture`.

## v0.26.0 (2024-05-06)

Features:

- Provide Firebase `Messaging` in the `FirebaseModule`.

## v0.25.0 (2024-05-03)

Breaking changes:

- Remove the `PubSubEventHandlerModule`, as "interceptors are not providers". Prefer using `APP_INTERCEPTOR` or `@UseInterceptors` instead.

Features:

- Add the `withSerializer` static method to the `PubSubEventHandlerInterceptor`.

## v0.24.1 (2024-04-02)

Fixes:

- Loosen type constraint on `GoogleAppFixture.expectNonMutatedVersionedEntity`.

## v0.24.0 (2024-04-02)

Breaking changes:

- Change types for versioned entity tests in the `GoogleAppFixture`.

Fixes:

- Do not remove interleaved rows when updating an entity using `SpannerEntityManager.update`.

## v0.23.0 (2024-04-01)

Features:

- Support Firestore documents/collections which are not decorated with `@SoftDeletedFirestoreCollection` in the `FirestoreStateTransaction`.

## v0.22.0 (2024-03-19)

Breaking changes:

- `PubSubHealthIndicator` and `SpannerHealthIndicator` now extend the `BaseHealthIndicatorService`.
- Remove the `GoogleHealthcheckModule`.

Features:

- Implement the `FirestoreHealthIndicator`.

## v0.21.0 (2024-03-15)

Features:

- Support an optional `code` parameter for `TemporarySpannerError` and `TemporaryFirestoreError`, and provide a `retryableInTransaction` utility for both of them.

Fixes:

- Ensure all retryable errors cases are handled for Firestore and Spanner.

## v0.20.0 (2024-03-06)

Chores:

- Upgrade dependencies to keep in sync with `@causa/runtime`.

## v0.19.0 (2024-02-08)

Features:

- Implement the `PubSubEventPublishTime` decorator, to retrieve the `publishTime` for the message.

## v0.18.0 (2024-01-22)

Breaking changes:

- Use new `supertest` types, which makes the main object a `TestAgent`.

Chores:

- Upgrade dependencies to keep in sync with `@causa/runtime`.

## v0.17.0 (2023-12-11)

Breaking changes:

- Adapt the `PubSubEventHandlerInterceptor` and the `PubSubPublisher` to breaking changes in the Causa runtime.

Features:

- Add option for the `PubSubEventHandlerModule` not to set the interceptor globally.

## v0.16.0 (2023-11-28)

Features:

- Loosen `makePubSubRequester`'s `EventRequester` to allow testing arbitrary events, which don't conform to the `Event` interface.

## v0.15.0 (2023-11-24)

Features:

- Rethrow transient errors as `RetryableError`s in the `CloudTasksScheduler`.
- Implement the `convertFirestoreError` and `wrapFirestoreOperation` utilities.
- Use `wrapFirestoreOperation` in the `FirestorePubSubTransactionRunner` to catch and rethrow Firestore errors as entity errors or `RetryableError`s.

## v0.14.0 (2023-11-08)

Breaking changes:

- Make the Pub/Sub `EventRequester` accept an options object. In addition to the previous `expectedStatus` argument, it also supports passing message attributes in the request.

## v0.13.0 (2023-10-02)

Breaking changes:

- Use NestJS `Type` for all references to class types.

Features:

- Expose the `Spanner` client from the `SpannerModule`.
- Manage the `Spanner` client in the `GoogleAppFixture`.
- Make the failed `PubSubFixture` event expectation clearer.
- Add a default delay before checking that no message has been published to a topic in `PubSubFixture.expectNoMessageInTopic`.

Fix:

- Close the `Spanner` client and `Database` when the application terminates.

## v0.12.0 (2023-09-19)

Breaking changes:

- Entities returned by the `SpannerEntityManager` are now created by `class-transformer`. This means `@Transform` and `@Type` decorators can be used (e.g. to process the objects JSON columns, like dates).

## v0.11.0 (2023-09-13)

Features:

- Disable batching in the `PubSubPublisher` by default, and allow per topic configuration.
- Support `MakeTestAppFactoryOptions` when creating a `GoogleAppFixture`.

Fixes:

- Exclude the Google healthcheck endpoint from the OpenAPI documentation.

## v0.10.0 (2023-09-12)

Features:

- Log main steps of Spanner Pub/Sub and Firestore Pub/Sub transactions.

## v0.9.0 (2023-09-11)

Breaking changes:

- Remove unnecessary generic for the `EventRequester`.

Features:

- Implement the `GoogleAppFixture`.
- Export the `SpannerKey` type.

Fixes:

- Remove users from the `AuthUsersFixture` when calling `deleteAll`.

## v0.8.1 (2023-09-08)

Fixes:

- Correctly format Cloud Tasks tasks names.

## v0.8.0 (2023-09-08)

Features:

- Implement the `CloudTasksScheduler` and `CloudTasksModule`.

## v0.7.0 (2023-08-31)

Breaking changes:

- Upgrade `@google-cloud` dependencies (e.g. Pub/Sub, Spanner) to latest major versions.

## v0.6.0 (2023-07-26)

Breaking changes:

- Accept a permission denied error as a healthy check for Pub/Sub.

## v0.5.0 (2023-07-21)

Features:

- Handle multiple inserts and replacements at once in `SpannerEntityManager.insert` and `SpannerEntityManager.replace`.
- Define query parameters type hints for the Spanner client `SpannerEntityManager.ParamType*Array`.

## v0.4.0 (2023-07-17)

Features:

- Support `index` and `disableQueryNullFilteredIndexEmulatorCheck` options in `SpannerEntityManager.sqlTableName`.

## v0.3.0 (2023-07-12)

Breaking changes:

- Make the `overrideFirestoreCollections` testing utility return a `NestJsModuleOverrider`, for consistency with other overrides.

## v0.2.0 (2023-07-12)

Features:

- Implement the `overrideFirebaseApp`, `PubSubFixture`, `overrideDatabase` overrider utilities for testing.
- Implement the `PubSubFixture.expectEventInTopic` testing utility.
- Support a soft delete column in the `SpannerColumn` decorator and `SpannerEntityManager`.
- Implement `sqlTableName` and `sqlColumns` utilities in the `SpannerEntityManager`.
- Implement the `GoogleHealthcheckModule`.

Fixes:

- Export the `FirestorePubSubTransactionModule`.
- Ensure the project ID is populated in the `PubSubFixture`.

## v0.1.0 (2023-07-10)

Features:

- Implement the `IsValidFirestoreId` decorator.
- Implement the NestJS `FirebaseModule`.
- Implement the `getDefaultFirebaseApp()` function.
- Implement the `IdentityPlatformStrategy`.
- Implement Identity Platform-related testing utilities.
- Define the logger configuration for GCP.
- Implement the `PubSubPublisher`, the `PubSubEventHandlerInterceptor`, and the corresponding modules.
- Implement the `PubSubHealthIndicator`.
- Implement the `AppCheckGuard`.
- Implement the Firestore utilities, including testing and dependency injection for NestJS.
- Implement the `SpannerEntityManager` and related utilities.
- Implement the `SpannerModule` and `SpannerHealthIndicator`.
- Implement the `SpannerPubSubTransactionRunner` and the `SpannerPubSubTransactionModule`.
- Implement the `FirestorePubSubTransactionRunner` and the `FirestorePubSubTransactionModule`.
