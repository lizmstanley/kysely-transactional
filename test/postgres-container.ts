import { PostgreSqlContainer } from '@testcontainers/postgresql';
import type { TestProject } from 'vitest/node';

declare module 'vitest' {
    export interface ProvidedContext {
        postgresConnectionUri: string;
    }
}

export default async function startPostgres(project: TestProject): Promise<() => Promise<void>> {
    const container = await new PostgreSqlContainer('postgres:17-alpine').start();
    project.provide('postgresConnectionUri', container.getConnectionUri());
    return async () => {
        await container.stop();
    };
}
