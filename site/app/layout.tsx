import "@fontsource-variable/space-grotesk/wght.css";
import "@fontsource-variable/geist-mono/wght.css";
import "../../web/src/styles/tokens.css";
import "./globals.css";
import type { Metadata, Viewport } from "next";
import type { ReactNode } from "react";
import { preload } from "react-dom";
import { Footer, Header } from "~/components/frame";

// Without this the headings change their width when the font arrives.
const font = new URL("@fontsource-variable/space-grotesk/files/space-grotesk-latin-wght-normal.woff2", import.meta.url).href;

export const metadata: Metadata = {
  title: { default: "PulseMQ: keep every message moving", template: "%s | PulseMQ" },
  description: "A distributed message queue written from scratch in Go: a replicated log with per-message retries and dead letters.",
};
export const viewport: Viewport = { width: "device-width", initialScale: 1, themeColor: "#090A09", colorScheme: "dark" };

export default function Layout({ children }: { children: ReactNode }) {
  preload(font, { as: "font", type: "font/woff2", crossOrigin: "anonymous" });
  return <html lang="en"><body><Header /><main id="main">{children}</main><Footer /></body></html>;
}
