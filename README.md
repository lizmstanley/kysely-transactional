# kysely-transactional

Spring-style declarative transaction boundaries for Kysely.

You mark a unit of work as transactional, and any code beneath it gets the open transaction from the library instead of a transaction object passed through every call. Propagation rules decide whether a boundary joins, opens, demands, refuses, or nests a transaction, the same way Spring's `@Transactional` does. If you know Spring, the [mapping table](#spring-to-kysely-transactional) is the fastest way in.

- [Requirements](#requirements)
- [Install](#install)
- [Setup](#setup)
- [Function form](#function-form)
- [Decorator form](#decorator-form)
- [Propagation](#propagation)
- [Options](#options)
- [Hooks](#hooks)
- [Guards](#guards)
- [Connections and pool sizing](#connections-and-pool-sizing)
- [Row-level security example](#row-level-security-example)
- [Order service example](#order-service-example)
- [Spring to kysely-transactional](#spring-to-kysely-transactional)
- [Errors](#errors)
- [Design decisions](#design-decisions)
- [Why I built this](#why-i-built-this)
- [Development](#development)
- [Releasing](#releasing)

## Requirements

- Node.js 22 or later.
- Kysely 0.28.19 or later, installed by your project. Earlier 0.28 releases resolve a commit that Postgres turned into a rollback, and keep the connection when a rollback fails.
- PostgreSQL. The library talks to Kysely's controlled transactions, but `statementTimeoutMs` uses Postgres's `set_config`, the isolation levels exclude Kysely's `'snapshot'` (Postgres rejects it), and every test runs on Postgres 17. Other dialects are untested.

There are no runtime dependencies besides Kysely.

## Install

```sh
npm install kysely-transactional kysely pg
```

`pg` is only there for the Postgres dialect. Use whichever driver your Kysely setup already uses.

## Setup

Create one transaction manager per database, from the root `Kysely` instance:

```ts
import { Kysely, PostgresDialect } from 'kysely';
import pg from 'pg';
import { createTransactionManager } from 'kysely-transactional';

const db = new Kysely<Database>({
    dialect: new PostgresDialect({ pool: new pg.Pool({ connectionString, connectionTimeoutMillis: 5_000 }) }),
});

export const { transactional, Transactional, getExecutor, afterCommit, neverInTransaction } =
    createTransactionManager(db);
```

`createTransactionManager<DB, Context>(db, options?)` returns a `TransactionManager`. Each manager keeps its own transaction context, so two managers for two databases never see each other's transactions. There is no global `init(db)`.

Manager options (`TransactionManagerOptions`):

| Option                   | What it does                                                                                                                      |
| ------------------------ | --------------------------------------------------------------------------------------------------------------------------------- |
| `onBegin`                | Default [begin hook](#begin-hook) for every boundary that opens a transaction and sets none of its own.                           |
| `onAfterCompletionError` | Receives each error thrown by after-commit, after-rollback, or after-completion work. Sync or async. Defaults to `console.error`. |

`Context` is the type of the per-boundary value the begin hook receives, such as a tenant id. It defaults to `undefined`.

## Function form

```ts
async function transferFunds(from: number, to: number, amount: number): Promise<void> {
    await transactional(async () => {
        await debit(from, amount);
        await credit(to, amount);
    });
}

async function debit(accountId: number, amount: number): Promise<void> {
    await getExecutor()
        .updateTable('accounts')
        .set((eb) => ({ balance: eb('balance', '-', amount) }))
        .where('id', '=', accountId)
        .execute();
}
```

- `transactional(fn, options?)` runs `fn` now under a boundary and resolves to what `fn` resolves to.
- `getExecutor()` returns the open transaction of the current async context, or the root `Kysely` instance when none is open. Its type is `Kysely<DB>` either way.
- A boundary that opened its transaction commits when `fn` returns, and rolls back and rethrows the original error when `fn` throws. A boundary that joined one leaves commit and rollback to the boundary that opened it.

> [!IMPORTANT]
> Queries only join the transaction when they go through `getExecutor()`. A query on `db` directly runs on its own pooled connection, outside the transaction.

A boundary's transaction counts as open only until `fn` and its before-commit work finish. Work `fn` started without awaiting gets the root instance after that, so `getExecutor()` returns `db` and a `REQUIRED` boundary there opens a new transaction. Await your work.

## Decorator form

```ts
class AccountService {
    @Transactional()
    async transfer(from: number, to: number, amount: number): Promise<void> {
        await this.debit(from, amount);
        await this.credit(to, amount);
    }

    @Transactional({ propagation: 'REQUIRES_NEW' })
    async audit(message: string): Promise<void> {
        await getExecutor().insertInto('audit_log').values({ message }).execute();
    }
}
```

- `manager.Transactional(options?)` is a standard (TC39) method decorator. Each call of the method runs under `transactional` with those options, so every propagation rule, option, and hook behaves the same as the function form.
- It comes from the manager, so it binds to one database.
- Only methods that return a promise can be decorated. Anything else does not compile. Parameter, return, and generic types are kept.
- Standard decorators only (TypeScript 5.0 or later). No `experimentalDecorators`, no extra compiler flags.
- Options are fixed per method. A value that changes per call, such as a tenant id passed as `context`, needs a function-form boundary around the call; decorated methods inside it join that transaction. The [row-level security example](#row-level-security-example) does this.
- The decorator replaces the method on the class, so `this.otherMethod()` calls go through the other method's boundary too. Spring's proxy-based `@Transactional` skips self-calls.

> [!NOTE]
> Only `tsc` output has been tested. If you run TypeScript through Vite or Vitest, their default transform lowers only legacy decorators. This repo's [`vitest.config.ts`](vitest.config.ts) lowers standard decorators with the TypeScript compiler instead; copy that plugin if your tests hit a syntax error on `@`.

## Propagation

Set with `propagation`. Defaults to `REQUIRED`.

| Propagation    | No transaction open               | Transaction open                                                                     |
| -------------- | --------------------------------- | ------------------------------------------------------------------------------------ |
| `REQUIRED`     | Opens one                         | Joins it                                                                             |
| `REQUIRES_NEW` | Opens one                         | Opens a separate transaction on another connection; commits or rolls back on its own |
| `MANDATORY`    | Throws `TransactionRequiredError` | Joins it                                                                             |
| `NEVER`        | Runs on the root instance         | Throws `TransactionNotAllowedError`                                                  |
| `NESTED`       | Opens one (acts as `REQUIRED`)    | Runs under a savepoint: a throw rolls back to it and rethrows, a return releases it  |

- `MANDATORY` and `NEVER` throw before `fn` runs.
- A joined boundary that throws does not mark the transaction rollback-only, as Spring does. The error propagates, and the boundary that opened the transaction rolls back if the error reaches it. If you catch the error in between, the transaction commits, unless a SQL statement failed: Postgres then turns the `COMMIT` into a rollback and the opening boundary rejects with Kysely's `AbortedTransactionError`.
- `REQUIRES_NEW` always starts from the root instance, since Kysely does not support starting a transaction from a transaction. The outer transaction keeps its connection meanwhile. See [pool sizing](#connections-and-pool-sizing).
- `NESTED` inside a transaction runs `SAVEPOINT`, then `fn`. A throw runs `ROLLBACK TO SAVEPOINT`, then `RELEASE SAVEPOINT` (so a later sibling's savepoint of the same name does not stack on it), and rethrows. The outer transaction stays usable, even when the database aborted a statement inside the boundary. A return runs `RELEASE SAVEPOINT`, so the work commits or rolls back with the outer transaction. A nested boundary inside another opens its own savepoint.
- Nested boundaries on one transaction must nest, not overlap. See [guards](#overlapping-nested-boundaries).
- `NESTED` assumes the dialect implements savepoints. Kysely skips savepoint commands on a driver that does not, so `NESTED` would act as a join there. All Kysely core dialects implement them.
- A value outside the union, from an untyped caller, throws `UnknownPropagationError`.

## Options

`TransactionalOptions`, for `transactional` and `Transactional`. Most options only apply when the boundary opens a transaction: `REQUIRED` with none open, `REQUIRES_NEW`, and `NESTED` with none open.

| Option               | Opening boundary                                                                                                     | Joining boundary                                         |
| -------------------- | -------------------------------------------------------------------------------------------------------------------- | -------------------------------------------------------- |
| `propagation`        | See [Propagation](#propagation)                                                                                      | Same                                                     |
| `onBegin`            | Replaces the manager's begin hook                                                                                    | Ignored                                                  |
| `context`            | Passed to the begin hook                                                                                             | Ignored                                                  |
| `isolationLevel`     | `'read uncommitted'`, `'read committed'`, `'repeatable read'`, or `'serializable'`. Unset keeps the database default | Must match, or throws `TransactionSettingsConflictError` |
| `readOnly`           | `true` opens `READ ONLY`, `false` opens `READ WRITE`. Unset keeps the database default                               | Must match, or throws `TransactionSettingsConflictError` |
| `statementTimeoutMs` | Limits each statement, begin hook included                                                                           | Ignored                                                  |
| `rollbackFor`        | Decides which throws roll back                                                                                       | Ignored                                                  |

"Joining" here means `REQUIRED` or `MANDATORY` inside a transaction, and `NESTED` under a savepoint. `NEVER` runs no transaction, so it ignores the rest.

### isolationLevel and readOnly

Isolation and access mode go through Kysely's transaction builder (`SET TRANSACTION ISOLATION LEVEL ...`, `READ ONLY`). A read-only transaction rejects writes with Postgres's read-only error.

A joining boundary that asks for different settings throws `TransactionSettingsConflictError`, with `setting`, `requested`, and `open` fields:

- An `isolationLevel` other than the opener's explicit level conflicts. As in Spring, an opener left at the database default conflicts with any explicit level, since the library does not know what that default is.
- A `readOnly` other than the open mode conflicts. The open mode is read write unless the opener set `readOnly: true`. That assumes your database default is read write.

### statementTimeoutMs

Bounds each statement through `set_config('statement_timeout', $1, true)`, the bound-parameter form of `SET LOCAL`. It is set before the begin hook, so it covers the hook's statements too, and it ends with the transaction, so the pooled connection goes back clean. A statement past the limit fails, and the transaction rolls back. Since it is a failed statement, `rollbackFor` cannot keep the work; it only changes which error the caller gets (see below).

It must be an integer from 1 to 2147483647 (Postgres's cap), else `InvalidStatementTimeoutError` before the transaction opens.

This is a per-statement limit, by the owner's choice. Postgres 17's `transaction_timeout` would bound the whole transaction, but it terminates the session, so the pool loses that connection, and it does not exist before Postgres 17. A transaction of many short statements can run longer than `statementTimeoutMs`.

### rollbackFor

A predicate, `(error: unknown) => boolean`. Unset, every throw rolls back.

```ts
await transactional(
    async () => {
        await saveOrder(order);
        await sendConfirmation(order); // throws EmailBouncedError
    },
    { rollbackFor: (error) => !(error instanceof EmailBouncedError) },
);
```

- Returning `false` takes the commit path: before-commit work, `COMMIT`, after-commit work, after-completion work with `'committed'`. Then the boundary still rethrows the error.
- After a failed statement, Postgres turns that `COMMIT` into a rollback. The boundary then rejects with Kysely's commit error (`AbortedTransactionError`) instead of yours, as Spring rejects with the commit exception. So an exempted database error cannot commit.
- It covers throws from the boundary's function. A begin-hook throw and a before-commit throw always roll back.
- A throw from `rollbackFor` itself rolls back and rejects with that throw.
- Class lists are one line in the predicate, so there is no separate `noRollbackFor`.

## Hooks

### Order

On commit:

1. begin hook
2. the boundary's function
3. before-commit work
4. `COMMIT`
5. after-commit work
6. after-completion work, with `'committed'`

On rollback:

1. begin hook
2. the boundary's function (or a before-commit throw)
3. `ROLLBACK`
4. after-rollback work
5. after-completion work, with `'rolledBack'`

All hooks belong to the real transaction. A `NESTED` boundary rolling back to its savepoint fires none of them.

### Begin hook

```ts
const manager = createTransactionManager<Database, string>(db, {
    onBegin: async (trx, tenantId) => {
        await sql`select set_config('app.tenant_id', ${tenantId}, true)`.execute(trx);
    },
});

await manager.transactional(work, { context: 'tenant-a' });
```

- `onBegin(trx, context)` runs once when a boundary opens a transaction, before its function. Joined boundaries do not run it again, and ignore their own `onBegin` and `context`.
- Set it on the manager as a default; a boundary's own `onBegin` replaces it.
- `context` comes from the opening boundary and is typed by the manager's `Context` parameter. The hook receives `Context | undefined`, since a boundary may omit it.
- A `REQUIRES_NEW` boundary runs the hook with its own `context`. It does not inherit the outer one.
- `trx` is a `Transaction<DB>`, so the hook cannot commit or roll back. It runs inside the transaction's context, so it can register other hooks and call joining boundaries.
- A setting applied with `set_config(name, value, true)` is visible to the first query. `SET LOCAL` takes no bind parameters, which is why `set_config` is the way to pass a per-call value.
- A hook that throws rolls the transaction back. The function does not run, and the caller gets the hook's error.

### Registering work

These are manager methods, called from code inside a transaction:

| Method                  | Runs                                                                                               |
| ----------------------- | -------------------------------------------------------------------------------------------------- |
| `beforeCommit(work)`    | Inside the transaction, after the opening boundary's function returns, before `COMMIT`             |
| `afterCommit(work)`     | After a successful commit                                                                          |
| `afterRollback(work)`   | After a rollback                                                                                   |
| `afterCompletion(work)` | After either outcome, after the after-commit or after-rollback work. Receives `TransactionOutcome` |

Called with no open transaction, each throws `TransactionNotOpenError`, whose `hook` field names the registration.

Work goes to the transaction the caller is in. Work registered in a joined boundary goes to the transaction it joined. Work registered under `REQUIRES_NEW` goes to that inner transaction, so its after-commit work runs after the inner commit, even if the outer transaction later rolls back.

**Before-commit work**

- Runs in registration order, one at a time, with `getExecutor()` returning the transaction. Work it registers runs in the same pass.
- A throw rolls the transaction back, the rollback hooks run, and the boundary rejects with that throw.
- Runs when `rollbackFor` returns `false`, since that path commits.

**After-commit, after-rollback, and after-completion work**

- Runs on the next macrotask (`setImmediate`) after the boundary settles, so the caller resumes first and the hooks never delay the commit.
- Runs in registration order, one at a time, outside any transaction. `getExecutor()` inside it returns the root instance, and work under `REQUIRES_NEW` does not join the still-open outer transaction.
- After-commit work never runs on rollback, including when `COMMIT` itself fails.
- A failed `COMMIT` reports `'rolledBack'`, even when a dropped connection leaves the real outcome unknown. There is no `'unknown'` outcome.
- An error goes to `onAfterCompletionError`, and the next work still runs. The caller's result is unaffected. A handler that throws or rejects is logged with `console.error`, so it cannot crash the process with an unhandled rejection.

**Under `NESTED` boundaries**

- Before-commit and after-commit work scheduled inside a nested boundary moves to the end of the enclosing list when the savepoint releases, and is dropped when it, or any boundary around it, rolls back. That work would describe writes that were undone.
- After-rollback and after-completion work belong to the transaction and stay registered through a savepoint rollback.
- Work scheduled from a nested boundary that already ended goes to the nearest enclosing scope still open, since that is where its writes land.

## Guards

### Clients that call other services

A call to a remote service inside a database transaction holds a pooled connection and its locks while it waits. `neverInTransaction(client)` wraps a client function or object so every call through it throws inside this manager's open transaction, and passes through unchanged outside one. Your tests catch the call.

```ts
const payments = neverInTransaction(new PaymentsClient(config));

await transactional(async () => {
    await saveOrder(order);
    await payments.charge(order); // throws TransactionNotAllowedError
});
```

- A refused call throws `TransactionNotAllowedError`, the same error `NEVER` propagation throws. Its `call` field names the function, or the method as `Class.method` (just `method` on a plain object).
- The check runs at call time, so reading a method inside a transaction and calling it outside is fine.
- The wrapper throws synchronously, before the wrapped call runs, so a sync function stays sync. An awaited call still rejects.
- Methods every object or function inherits (`toString`, `valueOf`, `call`, `bind`) and `constructor` pass through, since they make no remote call.
- A guarded method runs with the unwrapped object as `this`, so classes with private fields work. An explicit `this` passes through.
- A method that returns its own object returns the wrapper, so `client.withRetry().send()` keeps the guard.
- It checks only this manager's transactions. A transaction opened by another manager does not refuse the call.

It does not cover:

- Nested objects. `client.orders.create()` reads `orders` unguarded; wrap the inner object.
- Clients an async call resolves to. A returned promise passes through untouched, so clients that decorate their promises (such as a `.json()` helper) keep working. That also means a client returned by an awaited call, such as `await client.connect()`, is unguarded and must be wrapped again:

    ```ts
    const connection = neverInTransaction(await client.connect());
    ```

- Any other object a method returns, such as a child client from `client.child()`. Only a method that returns its own object gets the wrapper back.
- Frozen objects. A `Proxy` cannot replace a frozen object's own methods, so reading one throws a `TypeError`.

For a single call, `transactional(fn, { propagation: 'NEVER' })` does the same check, but it is easy to forget per call.

### Overlapping nested boundaries

Savepoints on one connection must nest. Two `NESTED` boundaries started concurrently on the same transaction, such as under `Promise.all`, would interleave `SAVEPOINT` and `RELEASE` commands and release them in the wrong order. The library refuses that with `ConcurrentNestedTransactionError`:

- A nested boundary started while a sibling is still running throws without running its function. The check happens before the first await, so siblings started in the same tick are caught.
- A nested boundary that returns while a child nested boundary it started is still running rolls back to its savepoint and throws the same error. Releasing would also release the child's savepoint; the child would then fail at the database and abort the outer transaction.

Concurrent queries that are not nested boundaries are not refused. Under `Promise.all` they share the transaction's one connection and run one at a time.

## Connections and pool sizing

Each transaction holds one pooled connection from `BEGIN` to `COMMIT` or `ROLLBACK`. Joined boundaries and `NESTED` savepoints use the same connection. `REQUIRES_NEW` inside an open transaction takes a second connection while the outer one keeps its first.

So a request needs one connection for each transaction it holds open at the same moment. Run serially, `n` nested `REQUIRES_NEW` boundaries need `n + 1`. Run under `Promise.all`, each parallel `REQUIRES_NEW` boundary adds one more. Size the pool for at least:

```
concurrent requests in transactions × peak transactions open at once per request
```

> [!CAUTION]
> If every connection is held by an outer transaction waiting on its own `REQUIRES_NEW` boundary, nothing can finish. With no connection timeout, that waits forever, the same as in Spring. Set a timeout on the pool (`connectionTimeoutMillis` for `pg.Pool`) so it fails instead.

A `REQUIRES_NEW` boundary with no transaction open needs only one connection, like `REQUIRED`.

## Row-level security example

[`examples/rls/notes.ts`](examples/rls/notes.ts) sets a Postgres row-level security tenant in the begin hook, and [`examples/rls/notes.spec.ts`](examples/rls/notes.spec.ts) shows two tenants each seeing only their own rows. It runs with `npm test`.

The schema gives each row a tenant, defaulted from a setting, and a policy that compares it to that setting. The policy adds its condition to every query, so the tenant column leads an index:

```sql
create table notes (
    id bigint generated always as identity primary key,
    tenant_id text not null default nullif(current_setting('app.tenant_id', true), ''),
    body text not null
);
alter table notes enable row level security;
create policy tenant_isolation on notes
    using (tenant_id = nullif(current_setting('app.tenant_id', true), ''))
    with check (tenant_id = nullif(current_setting('app.tenant_id', true), ''));
create index notes_tenant_id_idx on notes (tenant_id, id);
grant select, insert on notes to rls_example_app;
```

The `nullif` matters. Once a session has run `set_config('app.tenant_id', ..., true)`, the setting reads as `''` after the transaction ends, not as missing. Without `nullif`, a later query on that pooled connection outside any transaction would match rows with an empty `tenant_id`, and the default would happily write them.

> [!IMPORTANT]
> Postgres skips row-level security for superusers and roles with `BYPASSRLS`, and for the table owner unless the table has `FORCE ROW LEVEL SECURITY`. The application must connect as its own role that owns nothing. The Testcontainers default user is a superuser, so the example creates `rls_example_app` and connects as it.

The begin hook sets the tenant once per transaction, from the opening boundary's `context`:

```ts
const { transactional, getExecutor } = createTransactionManager<Database, string>(db, {
    onBegin: async (trx, tenantId) => {
        if (tenantId === undefined || tenantId === '') throw new MissingTenantError();
        await sql`select set_config('app.tenant_id', ${tenantId}, true)`.execute(trx);
    },
});

const withTenant = <T>(tenantId: string, fn: () => Promise<T>): Promise<T> => {
    // A joining boundary ignores its context, so a second tenant would silently run as the first.
    if (getExecutor() !== db) return Promise.reject(new TenantAlreadySetError());
    return transactional(fn, { context: tenantId });
};

const listNotes = (): Promise<string[]> =>
    transactional(async () => {
        const rows = await getExecutor().selectFrom('notes').select('body').orderBy('id').execute();
        return rows.map((row) => row.body);
    });

await withTenant('tenant-a', listNotes); // only tenant-a's notes
```

- `withTenant` opens the transaction with the tenant as `context`. `listNotes` and `addNote` join it, so they never pass the tenant around. This is also how decorated methods get a per-call tenant.
- The hook throws when a transaction has no tenant, so a forgotten `withTenant` fails instead of running with no tenant set. With no tenant set, the policy matches no row, so a query on the root instance sees nothing and an insert there is refused.
- `withTenant` inside an open transaction rejects with `TenantAlreadySetError`. Joining boundaries ignore their `context`, so without the check the inner call would run as the outer tenant.
- `set_config(..., true)` is transaction-local, so the tenant ends with the transaction and the pooled connection goes back clean. The spec checks this on a one-connection pool.
- Each `REQUIRES_NEW` boundary opens its own transaction and runs the hook with its own `context`, so pass the tenant again there.

## Order service example

[`examples/orders/`](examples/orders/) is an order service on Postgres, built the way a production backend would build it. Placing an order reserves stock and records the order in one transaction, charges payment through a client that calls an outside service, then confirms the order or releases its stock in a second transaction. [`orders.spec.ts`](examples/orders/orders.spec.ts) runs every scenario through the service's public methods and checks the database afterward. It runs with `npm test`.

| Scenario                                                                                                                                           | Feature                                                                                  | Where                                                  |
| -------------------------------------------------------------------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------- | ------------------------------------------------------ |
| An order whose second item is out of stock leaves no order, line, or stock change                                                                  | `REQUIRED`: writes that belong together commit or roll back together                     | [`order-service.ts`](examples/orders/order-service.ts) |
| The refused order's audit record stays after that rollback                                                                                         | `REQUIRES_NEW`                                                                           | [`audit-log.ts`](examples/orders/audit-log.ts)         |
| A coupon the customer already used, or one with no uses left, leaves the order at full price                                                       | `NESTED`: the savepoint undoes the coupon's writes and clears the failed statement       | [`coupons.ts`](examples/orders/coupons.ts)             |
| Stock changes only inside an order's transaction                                                                                                   | `MANDATORY` on a decorated method                                                        | [`inventory.ts`](examples/orders/inventory.ts)         |
| The confirmation goes out only after the order commits as paid, and not when payment is declined                                                   | `afterCommit`                                                                            | [`order-service.ts`](examples/orders/order-service.ts) |
| The sales report cannot write, and its two queries see the same orders                                                                             | `readOnly` and `isolationLevel`                                                          | [`sales-report.ts`](examples/orders/sales-report.ts)   |
| Each tenant's lock timeout applies when a transaction opens: one tenant gives up on a locked row while another waits. An unknown tenant is refused | `onBegin` with the tenant as `context`                                                   | [`database.ts`](examples/orders/database.ts)           |
| Placing an order inside a transaction the caller opened fails before the charge                                                                    | `neverInTransaction` on the payment and notification clients                             | [`order-service.ts`](examples/orders/order-service.ts) |
| Two customers order the last unit at the same moment: one order is placed, the other refused, and stock never goes negative                        | A conditional `UPDATE ... WHERE stock >= quantity`, with rows locked in product id order | [`inventory.ts`](examples/orders/inventory.ts)         |

- Payment runs between the two transactions, so the service holds no connection or row lock while the payment service answers. A throw from the payment client leaves the order pending with its stock reserved, since the charge may have gone through.
- The coupon step takes a use, then records the redemption. A customer's second use fails the insert on its primary key, which aborts the whole transaction in Postgres. The `NESTED` boundary's savepoint rolls that back along with the taken use, so the order continues.
- A refused order writes its audit record while its own transaction still holds a connection, so it needs two at once. The example's pool has 10; see [Connections and pool sizing](#connections-and-pool-sizing).
- Decorated methods join a transaction (`MANDATORY`, `NESTED`). Boundaries that open one use the function form, since the tenant is a per-call `context`.
- The spec fakes only the outside payment and notification services. It creates its own database, `orders_example`, from [`schema.sql`](examples/orders/schema.sql).

### Watch the order example run

With only Docker installed (no Node or Postgres), this starts Postgres and a demo runner from [`examples/demo/`](examples/demo/), from the repo root:

```sh
docker compose -f examples/demo/compose.yaml up --build --no-log-prefix --exit-code-from demo
```

The runner walks through seven scenarios: a successful order, a declined payment, an audit record that survives a rollback, a coupon that rolls back to a savepoint, a read-only report, the payment guard refusing a call inside a transaction, and two concurrent orders for the last poster. For each one it prints every statement sent to Postgres, including `begin`, `savepoint`, `rollback to`, `commit`, and `rollback`, so you can see where each transaction starts and ends. Then it checks the database and the transaction statements against what the scenario should do. The command exits 0 when all seven pass, and CI runs it on every pull request. Trimmed, the savepoint scenario looks like this:

```
== 4. An optional step rolls back to a savepoint

  begin
  select set_config('lock_timeout', $1, true)  -- ["5000"]
  insert into "orders" (...) values ($1, $2, $3, $4) returning "id"  -- ["shop","ada","pending",1200]
  update "products" set "stock" = "stock" - $1 where "id" = $2 and "stock" >= $3  -- [1,"1",1]
  savepoint "kysely_transactional_1"
  update "coupons" set "remaining_uses" = "remaining_uses" - $1 where ...  -- [1,"shop","SAVE10",0]
  insert into "coupon_redemptions" (...) values ($1, $2, $3, $4)  -- failed: error: duplicate key value violates unique constraint "coupon_redemptions_pkey"
  rollback to "kysely_transactional_1"
  release "kysely_transactional_1"
  commit
  payment service, outside any transaction: charge 1200 cents for order 4 -> approved
  begin
  update "orders" set "status" = $1, "payment_id" = $2 where "id" = $3  -- ["paid","pay-4","4"]
  commit
  => {"status":"paid","orderId":"4","totalCents":1200}
  email service, after commit: confirmation sent for order 4

PASS
```

And the two concurrent orders, with each statement tagged by customer. Statements print when they finish. Grace's stock update finished after Ada's commit, so it saw no poster left and matched no row.

```
  [ada] update "products" set "stock" = "stock" - $1 where "id" = $2 and "stock" >= $3  -- [1,"2",1]
  [grace] insert into "orders" (...) values ($1, $2, $3, $4) returning "id"  -- ["shop","grace","pending",800]
  [ada] commit
  [ada] payment service, outside any transaction: charge 800 cents for order 6 -> approved
  [ada] begin
  [grace] update "products" set "stock" = "stock" - $1 where "id" = $2 and "stock" >= $3  -- [1,"2",1]
  [ada] update "orders" set "status" = $1, "payment_id" = $2 where "id" = $3  -- ["paid","pay-6","6"]
  [ada] commit
  [ada] => {"status":"paid","orderId":"6","totalCents":800}
  [grace] begin
  [grace] insert into "audit_log" (...) values ($1, $2, $3, $4)  -- ["shop","order_refused","grace","poster"]
  [grace] commit
  [grace] rollback
  [grace] => OutOfStockError: orders example: not enough stock
```

- The statements come from Kysely's `log` option, which also sees the transaction statements Kysely sends. [`database.ts`](examples/orders/database.ts) publishes each one on a [diagnostics channel](https://nodejs.org/api/diagnostics_channel.html), and the runner prints only those sent inside a scenario, so setup and checks stay out of the output.
- Each run drops and recreates the schema, since `docker compose up` reuses the Postgres container from the last run. `docker compose -f examples/demo/compose.yaml down` removes the containers.

## Spring to kysely-transactional

| Spring                                                                                | kysely-transactional                                                                                                                                          |
| ------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `PlatformTransactionManager` (`DataSourceTransactionManager`)                         | `createTransactionManager(db)`, one per database                                                                                                              |
| `@Transactional` on a method                                                          | `@manager.Transactional(options)`                                                                                                                             |
| `TransactionTemplate.execute(callback)`                                               | `manager.transactional(fn, options)`                                                                                                                          |
| Thread-bound connection (`TransactionSynchronizationManager`)                         | `AsyncLocalStorage`, per manager                                                                                                                              |
| `DataSourceUtils.getConnection` / `JdbcTemplate` using it                             | `getExecutor()`                                                                                                                                               |
| `Propagation.REQUIRED`, `REQUIRES_NEW`, `MANDATORY`, `NEVER`, `NESTED`                | Same names as strings                                                                                                                                         |
| `Propagation.SUPPORTS`                                                                | No boundary; `getExecutor()` already returns the open transaction or the root instance                                                                        |
| `Propagation.NOT_SUPPORTED`                                                           | Not offered                                                                                                                                                   |
| `isolation = Isolation.SERIALIZABLE`                                                  | `isolationLevel: 'serializable'`; `Isolation.DEFAULT` is leaving it unset                                                                                     |
| `readOnly = true`                                                                     | `readOnly: true`, which always opens `READ ONLY` and Postgres enforces it                                                                                     |
| `timeout` (seconds, whole transaction)                                                | `statementTimeoutMs` (milliseconds, each statement)                                                                                                           |
| `rollbackFor` / `noRollbackFor` (classes; checked exceptions commit by default)       | `rollbackFor: (error) => boolean`; every throw rolls back by default                                                                                          |
| `validateExistingTransaction = true`                                                  | Always on, and stricter: a joining boundary with any other isolation or read-only setting throws, including `readOnly: true` joining a read-write transaction |
| Inner `REQUIRED` throw marks rollback-only, `UnexpectedRollbackException`             | Not implemented; the error propagates, and catching it lets the transaction commit unless a statement failed                                                  |
| `IllegalTransactionStateException` (`MANDATORY`, `NEVER`)                             | `TransactionRequiredError`, `TransactionNotAllowedError`                                                                                                      |
| `TransactionSynchronization.beforeCommit`                                             | `beforeCommit(work)`                                                                                                                                          |
| `TransactionSynchronization.afterCommit`, `@TransactionalEventListener(AFTER_COMMIT)` | `afterCommit(work)`                                                                                                                                           |
| `@TransactionalEventListener(AFTER_ROLLBACK)`                                         | `afterRollback(work)`                                                                                                                                         |
| `TransactionSynchronization.afterCompletion(status)`                                  | `afterCompletion((outcome) => ...)`; no `STATUS_UNKNOWN`                                                                                                      |
| `DataSourceTransactionManager.prepareTransactionalConnection` override                | `onBegin(trx, context)`                                                                                                                                       |
| Proxy-based `@Transactional` skips self-invocation                                    | The decorator wraps the method itself, so `this.method()` gets its boundary                                                                                   |

## Errors

All extend `Error`, are exported, and carry context on typed fields.

| Error                              | When                                                               | Fields                         |
| ---------------------------------- | ------------------------------------------------------------------ | ------------------------------ |
| `TransactionRequiredError`         | `MANDATORY` with no open transaction                               |                                |
| `TransactionNotAllowedError`       | `NEVER` inside an open transaction, or a `neverInTransaction` call | `call` (undefined for `NEVER`) |
| `TransactionNotOpenError`          | A hook registration with no open transaction                       | `hook`                         |
| `ConcurrentNestedTransactionError` | `NESTED` boundaries that overlap without nesting                   |                                |
| `TransactionSettingsConflictError` | A joining boundary with other isolation or read-only settings      | `setting`, `requested`, `open` |
| `InvalidStatementTimeoutError`     | `statementTimeoutMs` outside 1 to 2147483647, or not an integer    | `statementTimeoutMs`           |
| `UnknownPropagationError`          | A `propagation` value outside the union                            | `propagation`                  |

Errors from your own code, the begin hook, and before-commit work reach the caller unchanged. A failed commit rejects with Kysely's commit error.

## Design decisions

The choices behind the behavior above, with the issue each came from.

**Package and tooling** ([#1](https://github.com/lizmstanley/kysely-transactional/issues/1))

- `engines.node` is `>=22`, matching Kysely 0.29. `@types/node` 22 matches, so code that calls a newer Node API fails typecheck.
- `kysely` is a peer dependency with no upper bound. The floor is 0.28.19, for the commit and rollback fixes above.
- TypeScript `~6.0.3`, since `typescript-eslint` 8.74 does not support 7. `module` and `moduleResolution` are `nodenext`, so emitted imports resolve under Node without a bundler. `strict`, `exactOptionalPropertyTypes`, `noUncheckedIndexedAccess`, and `verbatimModuleSyntax` are on.
- ESM only, built to `dist/` with type declarations.
- Tests start one throwaway Postgres 17 server per run with Testcontainers, so local runs need no hand-started database. CI runs every check on Node 22 and 26.

**Core API** ([#2](https://github.com/lizmstanley/kysely-transactional/issues/2))

- A factory, `createTransactionManager(db)`, instead of a module-level singleton bound by `init(db)`, so two databases in one process do not share state.
- `transactional(fn, options)` runs `fn` now. Wrapping a method for reuse is the decorator's job.
- `Propagation` is a string union, not a `const` object.
- No `TransactionAdapter` interface. Nothing plans a second adapter, so the core calls Kysely's controlled transactions (`db.startTransaction()`) directly. Kysely's callback `db.transaction().execute()` was rejected because it has no savepoints.
- A joined boundary that throws does not mark the transaction rollback-only. Assumption: nothing asked for Spring's flag, and it is the larger change.
- A failed commit triggers a rollback, then rejects with the commit error. Kysely keeps the connection after a commit error that is not `AbortedTransactionError`, so without the rollback the pool loses a connection.
- A failed rollback after a throw is dropped, and the original error is rethrown. Kysely releases the connection either way.
- A transaction counts as open only until its boundary's function and before-commit work finish.

**Begin hook and after-commit work** ([#3](https://github.com/lizmstanley/kysely-transactional/issues/3))

- `onBegin` can be a manager default; each boundary passes its own `context`, and a boundary-level `onBegin` overrides the default.
- `context` is typed by a manager type parameter; the hook receives `Context | undefined`.
- The hook gets `Transaction<DB>`, so it cannot commit or roll back.
- A begin hook that throws rolls back, and the function does not run.
- `REQUIRES_NEW` does not inherit the outer `context`. Assumption: nothing asked for inheritance.
- After work runs after commit on `setImmediate`, one at a time, with the transaction context cleared.
- After work errors go to a handler that defaults to `console.error`. Swallowing hides failures, and a required handler adds setup to every manager.

**Savepoints** ([#4](https://github.com/lizmstanley/kysely-transactional/issues/4))

- Concurrent queries that are not nested boundaries are not refused; the savepoint guard does not need it.
- After-commit work from a nested boundary moves up on release and is dropped on rollback, since it must not describe writes that rolled back.
- A nested boundary that returns while its child is still running rolls back and throws, since releasing would release the child's savepoint too.
- Work scheduled from an ended nested boundary goes to the nearest enclosing scope still open.
- A rollback to a savepoint is followed by a release of it.
- Assumption: the dialect implements savepoints.

**Per-boundary settings** ([#5](https://github.com/lizmstanley/kysely-transactional/issues/5))

- The time limit bounds each statement (`statement_timeout`), by the owner's choice. It works on every supported Postgres and keeps the connection. A JavaScript timer with Kysely abort signals was rejected: Kysely 0.28 has none, and it adds a code path the database already provides.
- A joining boundary that asks for different isolation or read-only settings throws, by the owner's choice. Spring ignores the difference by default.
- `rollbackFor` is a predicate instead of class lists.
- `isolationLevel` excludes `'snapshot'` in its type.

**Hook order** ([#6](https://github.com/lizmstanley/kysely-transactional/issues/6))

- Before-commit work follows savepoint scope like after-commit work. After-rollback and after-completion work belong to the transaction.
- `rollbackFor` returning `false` takes the full commit path, then rethrows.
- A before-commit throw rolls back and the boundary rejects with it.
- A failed `COMMIT` ends `'rolledBack'`; no `'unknown'` outcome. Assumption: nothing asked for one.
- Before-commit work registered by earlier before-commit work runs in the same pass. Assumption.
- One error handler, `onAfterCompletionError`, for all after work. Assumption for the name.
- After work types are `TransactionWork` and `AfterCompletionWork`, which receives a `TransactionOutcome`.
- `TransactionNotOpenError` carries the called registration on a typed `hook` field.

**Client guard** ([#7](https://github.com/lizmstanley/kysely-transactional/issues/7))

- `neverInTransaction` is a manager method, since each manager keeps its own transaction context. Requiring `propagation: 'NEVER'` per call was rejected as easy to forget.
- A refused call throws `TransactionNotAllowedError` with a `call` field.
- The wrapper throws synchronously, so a sync function stays sync.
- Inherited built-ins and `constructor` pass through.
- Methods run with the unwrapped object as `this`; a method returning its own object returns the wrapper; a returned promise passes through untouched.
- Not covered: nested objects, a client an awaited call resolves to (such as `await client.connect()`), and frozen objects.

**Decorator** ([#8](https://github.com/lizmstanley/kysely-transactional/issues/8))

- Standard decorators only; legacy `experimentalDecorators` was rejected.
- The decorator comes from the manager, so it binds to one database.
- Only promise-returning methods can be decorated, since `transactional` takes `() => Promise<T>` and a sync method cannot keep its return type inside an async boundary.
- The decorator passes its options object to `transactional` unchanged, so new options apply without decorator changes.
- Tests lower standard decorators with the TypeScript compiler through a Vitest plugin.

**Docs and example** ([#9](https://github.com/lizmstanley/kysely-transactional/issues/9))

- The example imports from `../../src/index.js` so it runs without a build. In your code, import from `kysely-transactional`.
- The example connects as its own login role, as an application would, instead of `SET ROLE` from a superuser.
- The example's begin hook throws when a boundary has no tenant, so a missing tenant fails instead of running unscoped. Assumption.
- The example's policy wraps the setting in `nullif(..., '')`, so a pooled connection that once held a tenant reads as no tenant.
- `withTenant` refuses to run inside an open transaction, since a joined boundary would ignore the new tenant.
- `vitest.config.ts` and `tsconfig.json` include `examples/`, so the example is typechecked, linted, and tested with the library.

**Order service example** ([#21](https://github.com/lizmstanley/kysely-transactional/issues/21))

- The manager is exported from a module, as in [Setup](#setup), so services use `@Transactional` at class definition. The pool opens on the first query, so the spec sets `DATABASE_URL` after import.
- The race is settled by a conditional update, not `SELECT ... FOR UPDATE` then a check, since one statement both checks and takes the stock.
- The per-tenant setting is `lock_timeout`, since a row lock on stock is what an order waits on. Assumption: the issue names no setting.
- Refused orders are audited; declined payments are not, since the order row keeps `payment_failed`. Assumption.
- `beforeCommit`, `afterRollback`, `afterCompletion`, `statementTimeoutMs`, and `rollbackFor` are left out: no step of placing an order needs them, and the issue lists the features to show.
- Rejected: an HTTP server in the example. It adds a framework choice the library avoids.

**Release** ([#10](https://github.com/lizmstanley/kysely-transactional/issues/10))

- Publishing a GitHub release publishes to npm with npm trusted publishing (OIDC), which adds a provenance attestation. A long-lived `NPM_TOKEN` secret was rejected.
- Release notes live in GitHub releases; there is no `CHANGELOG.md`.
- The workflow refuses a release whose tag is not `v` plus the `package.json` version, so a tag cannot publish a different version than it names.
- The workflow refuses a prerelease version, since npm would publish it only with a dist-tag other than `latest` and nothing asks for prereleases yet.
- The workflow reruns typecheck, lint, and tests on the tagged commit before it publishes.
- CI builds with `npm pack --dry-run`, which runs `prepack` the way `npm publish` does, so the PR builds the package the same way the release will.

### Not verified

- Dialects other than Postgres, including whether a failed `ROLLBACK TO SAVEPOINT` on MySQL could let failed nested work commit.
- Compiling decorated classes with bundlers other than `tsc`.

## Why I built this

I'm Liz Stanley, a backend engineer. I spent 2006 to 2017 as an enterprise Java consultant building Spring and J2EE applications on Oracle for clients across media, retail, and defense. Later work added Spring Boot, Kotlin, and Micronaut.

On the JVM, `@Transactional` was a given: declare the boundary, pick a propagation, and the framework finds the open transaction. Moving to TypeScript and Node, I found every Kysely codebase passing `trx` through every call, hand-rolling AsyncLocalStorage, or adopting NestJS just to get transactions. This library brings Spring's model to Kysely without a framework.

## Development

Use the Node.js version in `.nvmrc` (`nvm use`). Tests start a throwaway Postgres server with Testcontainers, so Docker must be running.

```sh
npm install
npm run build
npm run typecheck
npm run lint
npm test
```

## Releasing

1. Run `npm version <version> --no-git-tag-version` to set the version in `package.json` and `package-lock.json`, and merge that to `main`.
2. Create a GitHub release on `main` with a new tag `v<version>` and the release notes.
3. Publishing the release runs [`.github/workflows/release.yml`](.github/workflows/release.yml), which checks the tag against `package.json`, runs the checks and tests, and publishes to npm.

npm trusted publishing must list this repository and `release.yml` as a trusted publisher for the package on npmjs.com.
