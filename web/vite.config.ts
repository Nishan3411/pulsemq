import react from '@vitejs/plugin-react';
import { defineConfig } from 'vite';

// The build goes into the Go package that embeds it, so `go build` needs no Node.
export default defineConfig({
  plugins: [react()],
  build: {
    outDir: '../internal/webui/dist',
    emptyOutDir: true,
    assetsInlineLimit: 0, // the content security policy does not allow data: fonts
  },
  server: {
    host: '127.0.0.1',
    port: Number(process.env.PORT ?? 7199),
    proxy: { '/api': { target: process.env.API ?? 'http://127.0.0.1:7160', changeOrigin: true } },
  },
});
