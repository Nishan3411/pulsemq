import path from "node:path";
import type { NextConfig } from "next";

const config: NextConfig = {
  output: "export",
  // Keep Next from writing instruction files into the repository.
  agentRules: false,
  experimental: { agentUpgrade: false },
  trailingSlash: true,
  reactStrictMode: true,
  // The client examples and the design tokens come from the dashboard, in ../web/src.
  turbopack: { root: path.join(import.meta.dirname, "..") },
  // Set SITE_BASE=/pulsemq when the site is served from a sub-path, as on GitHub Pages.
  basePath: process.env.SITE_BASE ?? "",
  env: { NEXT_PUBLIC_BASE: process.env.SITE_BASE ?? "" },
};

export default config;
