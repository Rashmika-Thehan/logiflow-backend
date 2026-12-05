// Jest transformer for the few ESM-only packages the services load (@nestjs/* v12, see
// transformIgnorePatterns in test/jest.component.config.js). Jest runs CommonJS; this rewrites the
// two ESM-only idioms those packages use and lets TypeScript turn import/export into require().
const ts = require('typescript');

module.exports = {
    process(source, filename) {
        const code = source
            // `const require = createRequire(import.meta.url)`: CommonJS already has `require`.
            .replace(/const\s+require\s*=\s*createRequire\([^)]*\);?/g, '')
            .replace(/import\.meta\.url/g, "require('url').pathToFileURL(__filename).href");
        const out = ts.transpileModule(code, {
            fileName: filename,
            compilerOptions: { module: ts.ModuleKind.CommonJS, target: ts.ScriptTarget.ES2022, esModuleInterop: true, sourceMap: false },
        });
        return { code: out.outputText };
    },
};
