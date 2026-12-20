import {defineConfig} from 'vite'
import vue from '@vitejs/plugin-vue'
export default defineConfig({plugins:[vue()],
  build:{outDir:'dist',assetsInlineLimit:4096,minify:'esbuild'},
  server:{proxy:{'/rooms':'http://127.0.0.1:3000','/join':'http://127.0.0.1:3000',
    '/signal':{target:'ws://127.0.0.1:3000',ws:true}}}})
