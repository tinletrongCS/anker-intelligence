import { defineConfig } from 'vite';

export default defineConfig({
  server: { port: 5173 },
  build: {
    rollupOptions: {
      output: {
        // Tách thư viện lớn thành chunk riêng để trình duyệt cache lâu dài
        manualChunks: {
          echarts: ['echarts/core', 'echarts/charts', 'echarts/components', 'echarts/renderers'],
          react: ['react', 'react-dom', 'react-router-dom'],
        },
      },
    },
    chunkSizeWarningLimit: 700,
  },
});
