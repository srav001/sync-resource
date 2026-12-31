import { defineConfig } from 'vite-plus';

const IGNORE_PATTERNS = ['dist/**', 'tmp/**', '.tmp/**', '.github/**', 'tools/oxlint/**'];

export default defineConfig({
	pack: {
		entry: {
			contract: './src/contract/index.ts',
			shared: './src/shared/index.ts',
			server: './src/server/index.ts',
			'server/effect': './src/server/effect.ts',
			'client/core': './src/client/core.ts',
			'client/effect': './src/client/effect.ts',
			'client/solid': './src/client/solid.ts'
		},
		format: 'esm',
		platform: 'neutral',
		target: 'es2022',
		dts: true,
		sourcemap: true
	},
	fmt: {
		semi: true,
		tabWidth: 4,
		useTabs: true,
		printWidth: 120,
		singleQuote: true,
		bracketSameLine: true,
		trailingComma: 'none',
		ignorePatterns: IGNORE_PATTERNS,
		sortPackageJson: false,
		sortImports: {}
	},
	lint: {
		plugins: ['eslint', 'oxc', 'typescript', 'unicorn'],
		categories: { correctness: 'error' },
		jsPlugins: [
			{ name: 'anti-slop', specifier: './tools/oxlint/index.ts' },
			{ name: 'anti-slop-effect', specifier: './tools/oxlint/effect.ts' },
			{ name: 'code-rules', specifier: './tools/oxlint/code-rules.ts' }
		],
		options: {
			typeAware: true,
			typeCheck: true
		},
		ignorePatterns: IGNORE_PATTERNS,
		overrides: [
			{
				files: ['src/**'],
				rules: {
					'anti-slop/no-chained-type-assertions': 'error',
					'anti-slop/no-conditional-empty-object-spread': 'error',
					'anti-slop/no-known-value-widening': 'off',
					'anti-slop/no-module-mocking': 'error',
					'anti-slop/no-object-parameters': 'error',
					'anti-slop/no-runtime-typeof': ['error', { allowInTypeGuards: true }],
					'anti-slop/no-shape-in-symbol-names': 'error',
					'anti-slop/no-unknown-parameters': 'error',
					'anti-slop/no-unknown-returns': 'off',
					'anti-slop/no-unknown-type-aliases': 'error',
					'anti-slop/no-unsafe-dictionary-type': 'error',
					'anti-slop/no-widen-then-assert': 'error',
					'anti-slop-effect/no-service-constructor-imports': 'error',
					'anti-slop-effect/no-unowned-fork': 'error'
				}
			}
		],
		rules: {
			'code-rules/comment-prefixes': 'error',
			'code-rules/no-array-copy-chains': 'error',
			'no-restricted-properties': [
				'error',
				{
					object: 'Reflect',
					property: 'get',
					message: 'Use typed property access on a parsed domain type.'
				},
				{ object: 'Reflect', property: 'apply', message: 'Call the typed function directly.' }
			],
			'oxc/no-accumulating-spread': 'error',
			'oxc/no-barrel-file': 'error',
			'oxc/no-map-spread': 'error',
			'no-unassigned-vars': 'off',
			'unicorn/no-new-array': 'off',
			'typescript/no-explicit-any': 'error',
			'eslint/curly': 'error'
		}
	},
	test: {
		coverage: {
			include: ['src/**/*.ts'],
			reporter: ['text', 'json'],
			thresholds: {
				branches: 70,
				functions: 85,
				lines: 80,
				statements: 80
			}
		}
	},
	run: {
		cache: true
	}
});
