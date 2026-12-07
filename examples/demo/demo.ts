import { readFile } from 'node:fs/promises';
import { sql } from 'kysely';
import { db } from '../orders/database.js';
import { OrderService } from '../orders/order-service.js';
import { DemoNotifier, DemoPaymentGateway } from './outside-services.js';
import { type Scenario, scenarios, seed, type Shop } from './scenarios.js';
import { describe, printWatchedStatements } from './watch.js';

const demoDatabase = 'orders_demo';

class NotDemoDatabaseError extends Error {
    override name = 'NotDemoDatabaseError';
    readonly database: string;

    constructor(database: string) {
        super(`orders demo: refusing to reset a database other than ${demoDatabase}`);
        this.database = database;
    }
}

// Recreated on every run, since `docker compose up` reuses the database container of the last run.
async function resetDatabase(): Promise<void> {
    const { rows } = await sql<{ name: string }>`select current_database() as name`.execute(db);
    const database = rows[0]?.name ?? '';
    if (database !== demoDatabase) throw new NotDemoDatabaseError(database);
    const schema = await readFile(new URL('../orders/schema.sql', import.meta.url), 'utf8');
    await sql`drop schema if exists public cascade`.execute(db);
    await sql`create schema public`.execute(db);
    await sql.raw(schema).execute(db);
    await seed();
}

async function runScenario(scenario: Scenario, number: number, shop: Shop): Promise<boolean> {
    console.log(`\n== ${String(number)}. ${scenario.title}\n${scenario.story}\n`);
    try {
        await scenario.run(shop);
        console.log('\nPASS');
        return true;
    } catch (error) {
        console.log(`\nFAIL ${describe(error)}`);
        return false;
    }
}

async function main(): Promise<boolean> {
    printWatchedStatements();
    await resetDatabase();
    const payments = new DemoPaymentGateway(['linus']);
    const notifier = new DemoNotifier();
    const shop: Shop = { orders: new OrderService(payments, notifier), payments, notifier };
    const passed: boolean[] = [];
    for (const [index, scenario] of scenarios.entries()) {
        passed.push(await runScenario(scenario, index + 1, shop));
    }
    const passCount = passed.filter(Boolean).length;
    console.log(`\n${String(passCount)} of ${String(scenarios.length)} scenarios behaved as expected.`);
    return passCount === scenarios.length;
}

try {
    process.exitCode = (await main()) ? 0 : 1;
} finally {
    await db.destroy();
}
