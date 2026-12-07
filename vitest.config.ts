import ts from 'typescript';
import { defineConfig, type Plugin } from 'vitest/config';

// Vite's oxc transform lowers only legacy decorators; the TypeScript compiler lowers standard ones.
function lowerStandardDecorators(): Plugin {
    return {
        name: 'lower-standard-decorators',
        enforce: 'pre',
        transform(code, id) {
            if (!id.endsWith('.ts') || id.includes('/node_modules/')) return null;
            const output = ts.transpileModule(code, {
                fileName: id,
                compilerOptions: {
                    target: ts.ScriptTarget.ES2023,
                    module: ts.ModuleKind.ESNext,
                    sourceMap: true,
                    inlineSources: true,
                },
            });
            return { code: output.outputText, map: output.sourceMapText ?? null };
        },
    };
}

export default defineConfig({
    plugins: [lowerStandardDecorators()],
    test: {
        environment: 'node',
        include: ['src/**/*.spec.ts', 'test/**/*.spec.ts', 'examples/**/*.spec.ts'],
        globalSetup: ['test/postgres-container.ts'],
    },
});
