import * as THREE from "three";
import { RoundedBoxGeometry } from "three/examples/jsm/geometries/RoundedBoxGeometry.js";
import { mergeGeometries } from "three/examples/jsm/utils/BufferGeometryUtils.js";
import { LANES, TAIL } from "./flow";

export const PITCH = 0.62, GAP = 1.95, LONG = TAIL * PITCH + 6, FRONT = 3.5, PLATE = 9.6, START = 13.8, DECK = 0.84;
export const laneX = (i: number) => (1 - i) * GAP;
type Keep = <T extends { dispose(): void }>(x: T) => T;

const box = (w: number, h: number, d: number, x: number, y: number, z: number, r = 0.035) => new RoundedBoxGeometry(w, h, d, 2, Math.min(r, w / 2.1, h / 2.1, d / 2.1)).translate(x, y, z);
const merge = (list: THREE.BufferGeometry[]) => { const g = mergeGeometries(list.map((x) => x.index ? x.toNonIndexed() : x))!; list.forEach((x) => x.dispose()); return g; };
const paint = (w: number, h: number, draw: (c: CanvasRenderingContext2D) => void) => { const e = document.createElement("canvas"); e.width = w; e.height = h; draw(e.getContext("2d")!); const t = new THREE.CanvasTexture(e); t.colorSpace = THREE.SRGBColorSpace; t.anisotropy = 8; return t; };

/** Light for the polished parts: a dark room with three lamps. */
export function room(renderer: THREE.WebGLRenderer, keep: Keep) {
  const s = new THREE.Scene(), g = new THREE.BoxGeometry(), lamps: [number, number, number, number, number, number, number][] = [[7, 7, 6, 5, 0.3, 9, 3.2], [-6, 9, -8, 9, 0.3, 3, 3], [-9, 2, 6, 0.3, 5, 6, 1.6]];
  s.background = new THREE.Color(0x0b0d0b);
  for (const [x, y, z, w, h, d, k] of lamps) { const m = new THREE.Mesh(g, new THREE.MeshBasicMaterial({ color: new THREE.Color(k, k, k * 0.96) })); m.position.set(x, y, z); m.scale.set(w, h, d); s.add(m); }
  const p = new THREE.PMREMGenerator(renderer), t = keep(p.fromScene(s, 0.03)); p.dispose(); g.dispose();
  return t.texture;
}

/** A message: a short thick capsule that lies across the belt, with dark ends. */
export function capsule(keep: Keep) {
  const g = keep(new THREE.CapsuleGeometry(0.2, 0.62, 8, 20).rotateZ(Math.PI / 2)), p = g.attributes.position!, c = new Float32Array(p.count * 3);
  for (let i = 0; i < p.count; i++) c.fill(Math.abs(p.getX(i)) > 0.335 ? 0.05 : 1, i * 3, i * 3 + 3);
  g.setAttribute("color", new THREE.BufferAttribute(c, 3));
  const m = keep(new THREE.MeshStandardMaterial({ vertexColors: true, roughness: 0.38, metalness: 0.05, envMapIntensity: 0.5 }));
  // It shines by itself, in its own colour.
  m.onBeforeCompile = (s) => { s.fragmentShader = s.fragmentShader.replace("#include <emissivemap_fragment>", "totalEmissiveRadiance += diffuseColor.rgb * 0.62;").replace("#include <lights_physical_fragment>", "#include <lights_physical_fragment>\n material.diffuseContribution *= 0.4;"); };
  return { g, m };
}
export const band = (keep: Keep) => keep(new THREE.CylinderGeometry(0.212, 0.212, 0.11, 24, 1).rotateZ(Math.PI / 2));

export function glow(keep: Keep) {
  const map = keep(paint(64, 64, (c) => { const g = c.createRadialGradient(32, 32, 2, 32, 32, 32); g.addColorStop(0, "rgba(255,255,255,.75)"); g.addColorStop(0.4, "rgba(255,255,255,.22)"); g.addColorStop(1, "rgba(255,255,255,0)"); c.fillStyle = g; c.fillRect(0, 0, 64, 64); }));
  return { g: keep(new THREE.PlaneGeometry(1.75, 1.05).rotateX(-Math.PI / 2)), m: keep(new THREE.MeshBasicMaterial({ map, transparent: true, blending: THREE.AdditiveBlending, depthWrite: false })) };
}

/** The slats move, the frame does not. */
export function belts(keep: Keep, metal: THREE.Material) {
  const map = keep(paint(32, 128, (c) => { c.fillStyle = "#20241f"; c.fillRect(0, 0, 32, 128); c.fillStyle = "#0b0d0b"; for (const y of [0, 64]) c.fillRect(0, y, 32, 5); c.fillStyle = "#2f352d"; for (const y of [5, 69]) c.fillRect(0, y, 32, 2); }));
  map.wrapT = THREE.RepeatWrapping; map.repeat.y = LONG / PITCH;
  const slats = keep(new THREE.MeshStandardMaterial({ map, roughness: 0.5, metalness: 0.35 })), top = keep(new THREE.PlaneGeometry(1.42, LONG).rotateX(-Math.PI / 2)), root = new THREE.Group(), textures: THREE.Texture[] = [];
  for (let i = 0; i < LANES; i++) {
    const t = keep(map.clone()), m = keep(slats.clone()); m.map = t; textures.push(t);
    const mesh = new THREE.Mesh(top, m); mesh.position.set(laneX(i), 0, -LONG / 2); mesh.receiveShadow = true; root.add(mesh);
  }
  const rails: THREE.BufferGeometry[] = [];
  for (let i = 0; i < LANES; i++) { for (const d of [-0.78, 0.78]) rails.push(box(0.1, 0.3, LONG, laneX(i) + d, -0.02, -LONG / 2)); rails.push(box(1.5, 0.2, LONG, laneX(i), -0.13, -LONG / 2)); }
  for (let i = 0; i < LANES; i++) { for (const d of [-0.7, 0.7]) rails.push(box(0.08, 0.22, START - PLATE + 3, laneX(i) + d, 0, (START + PLATE) / 2 + 1.5)); rails.push(box(1.36, 0.2, START - PLATE + 3, laneX(i), -0.12, (START + PLATE) / 2 + 1.5)); }
  const frame = new THREE.Mesh(keep(merge(rails)), metal); frame.receiveShadow = true; root.add(frame);
  return { root, move: (i: number, by: number) => { textures[i]!.offset.y = -by % 1; } };
}

/** Here the key chooses the partition: every way in leads to every way out. */
export function plate(keep: Keep) {
  const w = 5.7, d = PLATE - FRONT, k = 90, map = keep(paint(w * k, d * k, (c) => {
    c.fillStyle = "#161916"; c.fillRect(0, 0, w * k, d * k); c.lineWidth = 3; c.strokeStyle = "#3a4137";
    for (let a = 0; a < 3; a++) for (let b = 0; b < 3; b++) { const x1 = (laneX(a) + w / 2) * k, x2 = (laneX(b) + w / 2) * k; c.beginPath(); c.moveTo(x2, 0); c.bezierCurveTo(x2, d * k * 0.45, x1, d * k * 0.55, x1, d * k); c.stroke(); }
  }));
  const m = new THREE.Mesh(keep(new RoundedBoxGeometry(w, 0.2, d, 2, 0.04)), keep(new THREE.MeshStandardMaterial({ color: 0x161916, roughness: 0.42, metalness: 0.4 }))); m.position.set(0, -0.115, (PLATE + FRONT) / 2); m.receiveShadow = true;
  const face = new THREE.Mesh(keep(new THREE.PlaneGeometry(w - 0.1, d - 0.1).rotateX(-Math.PI / 2)), keep(new THREE.MeshStandardMaterial({ map, roughness: 0.42, metalness: 0.4 }))); face.position.set(0, -0.012, (PLATE + FRONT) / 2); face.receiveShadow = true;
  const g = new THREE.Group(); g.add(m, face); return g;
}

/** Three brokers, one above the other. Each is a tray with a track for every partition and louvres at the sides. */
export function broker(keep: Keep, metal: THREE.Material) {
  const W = 6.1, D = FRONT - 0.25, z = FRONT / 2, parts: THREE.BufferGeometry[] = [box(W, 0.14, D, 0, -0.08, z)];
  for (const s of [-1, 1]) { parts.push(box(0.16, 0.12, D, s * (W / 2 - 0.08), 0.62, z), box(0.16, 0.7, 0.3, s * (W / 2 - 0.08), 0.33, z - D / 2 + 0.15), box(0.16, 0.7, 0.3, s * (W / 2 - 0.08), 0.33, z + D / 2 - 0.15)); for (let i = 0; i < 9; i++) parts.push(box(0.13, 0.6, 0.12, s * (W / 2 - 0.09), 0.3, z - D / 2 + 0.52 + i * ((D - 1.04) / 8), 0.02)); }
  for (const x of [-GAP / 2, GAP / 2]) parts.push(box(0.34, 0.62, D, x, 0.27, z));
  const tray = keep(merge(parts)), root = new THREE.Group(), decks = [0, 1, 2].map(() => { const m = new THREE.Mesh(tray, metal); m.castShadow = m.receiveShadow = true; root.add(m); return m; });
  const lid = new THREE.Mesh(keep(box(W + 0.16, 0.26, D + 0.16, 0, 0, z, 0.06)), metal); lid.castShadow = true; root.add(lid);
  const sign = keep(paint(512, 512, (c) => { c.lineCap = c.lineJoin = "round"; c.scale(16, 16); c.lineWidth = 3.6; c.strokeStyle = "#dfe3da"; c.beginPath(); c.moveTo(9, 26); c.lineTo(9, 7.5); c.lineTo(17.5, 7.5); c.arc(17.5, 13.75, 6.25, -Math.PI / 2, Math.PI / 2); c.stroke(); c.lineWidth = 5; c.strokeStyle = "#C1FA42"; c.beginPath(); c.moveTo(13.6, 20); c.lineTo(14.2, 20); c.stroke(); }));
  const mark = new THREE.Mesh(keep(new THREE.PlaneGeometry(1.5, 1.5).rotateX(-Math.PI / 2)), keep(new THREE.MeshBasicMaterial({ map: sign, transparent: true }))); mark.position.set(2.05, 0.135, z + 0.55); lid.add(mark);
  return { root, open: (k: number) => { decks.forEach((d, i) => { d.position.y = i * (DECK + k * 1.05); }); lid.position.y = 3 * DECK - 0.03 + k * 3.6; } };
}

/** A reader stands over a belt. The fins on its back count which group it is. */
export function reader(g: number, keep: Keep) {
  const list = [box(0.13, 1.02, 0.34, -0.93, 0.42, 0), box(0.13, 1.02, 0.34, 0.93, 0.42, 0), box(1.99, 0.17, 0.34, 0, 0.97, 0)];
  for (let i = 0; i <= g; i++) list.push(box(0.09, 0.2, 0.34, -0.72 + i * 0.22, 1.13, 0, 0.02));
  return { body: keep(merge(list)), lamp: keep(new THREE.BoxGeometry(1.3, 0.05, 0.12).translate(0, 0.86, 0)) };
}

export function tray(keep: Keep, metal: THREE.Material) {
  const g = new THREE.Group(), rim = keep(merge([box(1.6, 0.12, 3.6, 0, -0.1, 0), box(0.09, 0.32, 3.6, -0.8, 0.02, 0), box(0.09, 0.32, 3.6, 0.8, 0.02, 0), box(1.6, 0.32, 0.09, 0, 0.02, -1.78), box(1.6, 0.32, 0.09, 0, 0.02, 1.78)]));
  const m = new THREE.Mesh(rim, metal); m.receiveShadow = true; g.add(m); return g;
}
