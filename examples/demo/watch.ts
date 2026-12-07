import { AsyncLocalStorage } from 'node:async_hooks';
import type { LogEvent } from 'kysely';
import { subscribeToQueries } from '../orders/database.js';

interface Watch {
    readonly actor: string | undefined;
    readonly statements: string[];
}

export interface Watched<T> {
    readonly outcome: PromiseSettledResult<T>;
    /** The SQL of each statement sent, in the order each finished. */
    readonly statements: readonly string[];
}

const watching = new AsyncLocalStorage<Watch>();

const transactionControl = /^(begin|start transaction|commit|rollback|savepoint|release)\b/;

/** Prints each statement sent while `watch` runs. Statements sent outside it, such as setup and checks, stay quiet. */
export function printWatchedStatements(): void {
    subscribeToQueries((event) => {
        const current = watching.getStore();
        if (current === undefined) return;
        current.statements.push(event.query.sql);
        print(formatStatement(event));
    });
}

/**
 * Runs `fn`, printing and recording each statement it sends, then prints what `fn` returned or threw.
 * @param actor prefixes each printed line, to tell apart work that runs at the same time.
 */
export async function watch<T>(fn: () => Promise<T>, actor?: string): Promise<Watched<T>> {
    const statements: string[] = [];
    const outcome = await watching.run({ actor, statements }, async () => {
        const settled = await settle(fn);
        print(
            settled.status === 'fulfilled' ? `=> ${JSON.stringify(settled.value)}` : `=> ${describe(settled.reason)}`,
        );
        return settled;
    });
    return { outcome, statements };
}

/** Prints `text` as a step of the running `watch`, under its actor. */
export function print(text: string): void {
    const actor = watching.getStore()?.actor;
    console.log(actor === undefined ? `  ${text}` : `  [${actor}] ${text}`);
}

/** The statements that start, end, or mark a point in a transaction. */
export function controlStatements(statements: readonly string[]): string[] {
    return statements.filter((statement) => transactionControl.test(statement));
}

export function describe(error: unknown): string {
    return error instanceof Error ? `${error.name}: ${error.message}` : String(error);
}

async function settle<T>(fn: () => Promise<T>): Promise<PromiseSettledResult<T>> {
    try {
        return { status: 'fulfilled', value: await fn() };
    } catch (reason) {
        return { status: 'rejected', reason };
    }
}

function formatStatement(event: LogEvent): string {
    const { sql, parameters } = event.query;
    const values = parameters.length === 0 ? '' : `  -- ${JSON.stringify(parameters)}`;
    const failure = event.level === 'error' ? `  -- failed: ${describe(event.error)}` : '';
    return `${sql}${values}${failure}`;
}
