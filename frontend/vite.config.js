import {defineConfig} from 'vite';
import react from '@vitejs/plugin-react';

// The API is proxied rather than opened up with CORS on the controller: in production the page and
// the API sit behind one origin, and a proxy reproduces that topology instead of poking a hole that
// only exists in dev.
export default defineConfig({
	plugins: [react()],
	server: {
		port: 5173,
		proxy: {
			'/api': 'http://localhost:8080'
		}
	}
});
