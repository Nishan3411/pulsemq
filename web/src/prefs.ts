import { useSyncExternalStore } from 'react';

export interface Prefs { theme: 'dark' | 'light' | 'system'; density: 'comfortable' | 'compact'; every: number; lagLimit: number; nav: boolean; motion: boolean }
const defaults: Prefs = { theme: 'dark', density: 'comfortable', every: 1000, lagLimit: 1000, nav: true, motion: true };
const key = 'pulsemq-prefs';

function read(): Prefs {
  try {
    return { ...defaults, ...JSON.parse(localStorage.getItem(key) ?? '{}') };
  } catch {
    return defaults;
  }
}

let current = read();
const listeners = new Set<() => void>();
const light = matchMedia('(prefers-color-scheme: light)');

export function apply() {
  const root = document.documentElement;
  root.dataset.theme = current.theme === 'system' ? (light.matches ? 'light' : 'dark') : current.theme;
  root.dataset.density = current.density;
  listeners.forEach((f) => f());
}
light.addEventListener('change', apply);

export function setPrefs(patch: Partial<Prefs> | null) {
  current = patch ? { ...current, ...patch } : defaults;
  try {
    if (patch) localStorage.setItem(key, JSON.stringify(current));
    else localStorage.removeItem(key);
  } catch { /* private mode: the choice lasts until the page is closed */ }
  apply();
}

export const usePrefs = () => useSyncExternalStore((f) => (listeners.add(f), () => listeners.delete(f)), () => current);
