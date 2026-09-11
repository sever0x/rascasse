import js from '@eslint/js';
import globals from 'globals';
import reactHooks from 'eslint-plugin-react-hooks';
import reactRefresh from 'eslint-plugin-react-refresh';

// The dashboard opens one SSE connection per session, so the hook owns the source, its retry timer
// and its buffered rows. exhaustive-deps is the rule that keeps a stale closure from pinning the
// connection to the first session key the page ever saw.
export default [
	{ignores: ['dist/**', 'node_modules/**']},
	js.configs.recommended,
	reactHooks.configs.flat.recommended,
	reactRefresh.configs.vite,
	{
		files: ['src/**/*.{js,jsx}'],
		languageOptions: {
			ecmaVersion: 2024,
			sourceType: 'module',
			globals: globals.browser,
			parserOptions: {
				ecmaFeatures: {jsx: true}
			}
		},
		rules: {
			'no-unused-vars': ['error', {varsIgnorePattern: '^[A-Z_]'}],
			// `useLiveLeaderboard` clears the table synchronously when the session changes, which
			// the rule reads as a cascading render. The reset is deliberate and documented there, so
			// this warns instead of failing the build until the hook is rewritten around a key.
			'react-hooks/set-state-in-effect': 'warn'
		}
	},
	{
		files: ['src/**/*.test.{js,jsx}'],
		languageOptions: {
			globals: globals.vitest
		}
	},
	{
		files: ['*.config.js'],
		languageOptions: {globals: globals.node}
	}
];
