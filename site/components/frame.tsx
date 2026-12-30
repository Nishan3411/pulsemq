"use client";

import Link from "next/link";
import { usePathname } from "next/navigation";
import { useEffect, useState } from "react";
import { REPO } from "./repo";

export const Logo = ({ size = 30 }: { size?: number }) => <svg className="logo" viewBox="0 0 32 32" width={size} height={size} aria-hidden="true"><path d="M7 28V6.500h11.500a7 7 0 0 1 0 14" /><path className="m" d="M13 20.500h.7" /></svg>;
const links: [string, string][] = [["/#plug", "Pull the plug"], ["/#rely", "Guarantees"], ["/measurements/", "Measurements"], ["/docs/", "Run it"]];

export function Header() {
  const path = usePathname(), [open, setOpen] = useState(false);
  useEffect(() => { setOpen(false); }, [path]);
  useEffect(() => {
    if (!open) return;
    const k = (e: KeyboardEvent) => { if (e.key === "Escape") setOpen(false); };
    addEventListener("keydown", k); return () => removeEventListener("keydown", k);
  }, [open]);
  return (
    <header className="head" data-open={open ? "" : undefined}>
      <a className="skip" href="#main">Skip to content</a>
      <Link href="/" className="brand" aria-label="PulseMQ, home"><Logo /><span>PulseMQ</span></Link>
      <button type="button" className="head-menu" aria-expanded={open} aria-controls="nav" onClick={() => setOpen(!open)}>{open ? "Close" : "Menu"}</button>
      <nav id="nav" aria-label="Main">{links.map(([href, name]) => <Link key={href} href={href} onClick={() => setOpen(false)} aria-current={path === href ? "page" : undefined}>{name}</Link>)}<a href={REPO}>Source</a></nav>
    </header>
  );
}

export function Footer() {
  return (
    <footer className="foot">
      <Logo size={56} />
      <p>PulseMQ is an open-source portfolio project by Nishant Panchal, built with AI assistance. It has not run in production, and nobody has audited its security.</p>
      <ul><li><Link href="/docs/">Run it yourself</Link></li><li><Link href="/measurements/">Measurements</Link></li><li><a href={REPO}>Source code</a></li><li><a href={`${REPO}/blob/main/LICENSE`}>Licence</a></li></ul>
    </footer>
  );
}
