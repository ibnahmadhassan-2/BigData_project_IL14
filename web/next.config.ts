import type { NextConfig } from "next";

const config: NextConfig = {
  output: "standalone",
  agentRules: false,
  devIndicators: false,
  experimental: {
    agentUpgrade: false,
    useTypeScriptCli: false, // The installed TypeScript 5 compiler exposes the JS API.
  },
  turbopack: { root: process.cwd() },
};

export default config;
