import * as THREE from "three";
import { ATTEMPTS, FOLLOWED, type Flow, GROUPS, HOME, INBOUND, INSIDE, LANES, lane, type Msg, NOTIFICATION, RETURN, SHIPPING, TAIL } from "./flow";
import { band, belts, broker, capsule, DECK, FRONT, glow, laneX, PITCH, PLATE, plate, reader, room, START, tray } from "./parts";

export interface Label { text: string; x: number; y: number; show: number }
export interface Scene { set(s: number, now?: boolean): void; pointer(x: number, y: number): void; resize(): void; run(on: boolean): void; nudge(dt: number): void; dispose(): void }
interface Options { still: boolean; small: boolean; onReady(): void; onFrame(labels: Label[]): void }

const { clamp, lerp, smoothstep, damp } = THREE.MathUtils;
const at = (list: number[], s: number) => { const i = clamp(Math.floor(s), 0, list.length - 2), t = smoothstep(s - i, 0.05, 0.95); return lerp(list[i]!, list[i + 1]!, t); };
const near = (s: number, stage: number) => 1 - smoothstep(Math.abs(s - stage), 0.22, 0.5);

//            hero  publish key   store open  groups lag   retry dead  try it
const EX = [11.5, 7.5, 5.2, 6.2, 9.6, 7.6, 10.5, 4.9, 2.6, 10];
const EY = [7.4, 3.6, 9.6, 2.6, 5.6, 6.0, 8.4, 4.6, 5.0, 10.5];
const EZ = [15.8, 17.5, 13.6, -0.6, 8.6, 2.2, 2, -2.6, 0.4, 10];
const LX = [-2.2, -0.2, -0.2, -0.4, -0.4, -0.7, -0.8, -0.5, -2.3, -2.6];
const LY = [0.6,   0.2,   0,    0.1,  2.3,  0.3,   0,     0.4,  0.1,  0];
const LZ = [-2.2, 9.6, 5.6, -3.4, 1.9, -5, -10, -9.2, -6.2, -4.5];
const FOG = [44,   40,    36,   26,   40,   34,    50,    30,   32,   52];
const BG = 0x090a09, TRAY = new THREE.Vector3(-4.35, 0.12, -HOME[SHIPPING] * PITCH);
const LIME = new THREE.Color(0xc1fa42), COMING = new THREE.Color(0x7fa829), SPENT = new THREE.Color(0x3c4238), AMBER = new THREE.Color(0xffb547), RED = new THREE.Color(0xff5f52), INK = new THREE.Color(0xf4f6f1), DIM = new THREE.Color(0x565c52), BLACK = new THREE.Color(0);
const MOST = 420, breathe = () => new Promise<void>((ok) => setTimeout(ok));

export async function createScene(canvas: HTMLCanvasElement, flow: Flow, o: Options): Promise<Scene> {
  const renderer = new THREE.WebGLRenderer({ canvas, antialias: true, powerPreference: "high-performance" });
  renderer.toneMapping = THREE.NoToneMapping; renderer.setClearColor(BG);
  // Asking a shader for errors makes the page wait for it.
  renderer.debug.checkShaderErrors = process.env.NODE_ENV !== "production";
  renderer.shadowMap.enabled = !o.small; renderer.shadowMap.type = THREE.PCFShadowMap;
  const junk: { dispose(): void }[] = [renderer], keep = <T extends { dispose(): void }>(x: T): T => { junk.push(x); return x; };
  const scene = new THREE.Scene(), camera = new THREE.PerspectiveCamera(32, 1, 0.1, 120), fog = (scene.fog = new THREE.Fog(BG, 14, 44));
  scene.environment = room(renderer, keep); scene.environmentIntensity = 0.75; await breathe();

  const metal = keep(new THREE.MeshStandardMaterial({ color: 0x1c1f1b, roughness: 0.46, metalness: 0.7 })), shell = keep(new THREE.MeshStandardMaterial({ color: 0x20241f, roughness: 0.42, metalness: 0.75 }));
  const track = belts(keep, metal), house = broker(keep, shell), dish = tray(keep, metal); dish.position.copy(TRAY).setY(0.05);
  const ground = new THREE.Mesh(keep(new THREE.PlaneGeometry(160, 160).rotateX(-Math.PI / 2)), keep(new THREE.MeshStandardMaterial({ color: 0x0a0b0a, roughness: 0.9, metalness: 0, envMapIntensity: 0.15 }))); ground.position.y = -0.42; ground.receiveShadow = true;
  scene.add(track.root, plate(keep), house.root, dish, ground); await breathe();
  const sun = new THREE.DirectionalLight(0xfffdf4, 2.1); sun.position.set(7, 13, 9); sun.target.position.set(0, 0, -3); sun.castShadow = !o.small; sun.shadow.mapSize.set(2048, 2048); sun.shadow.bias = -0.0006; sun.shadow.normalBias = 0.04; sun.shadow.radius = 3; Object.assign(sun.shadow.camera, { left: -14, right: 14, top: 14, bottom: -16, near: 1, far: 45 });
  const rim = new THREE.DirectionalLight(0xe8f0ff, 0.3); rim.position.set(-10, 6, -16); scene.add(sun, sun.target, rim, new THREE.HemisphereLight(0xffffff, 0x1a1d19, 0.5));

  const many = (g: THREE.BufferGeometry, m: THREE.Material, n: number) => { const x = keep(new THREE.InstancedMesh(g, m, n)); x.frustumCulled = false; x.setColorAt(0, INK); x.instanceMatrix.setUsage(THREE.DynamicDrawUsage); scene.add(x); return x; };
  const cap = capsule(keep), light = glow(keep), pills = many(cap.g, cap.m, MOST), shine = many(light.g, light.m, MOST), rings = many(band(keep), keep(new THREE.MeshStandardMaterial({ roughness: 0.4, emissive: 0xffffff, emissiveIntensity: 0.12 })), 90);
  pills.castShadow = true; shine.renderOrder = 1;
  const bone = keep(new THREE.MeshStandardMaterial({ roughness: 0.42, metalness: 0.15 })), lampLight = keep(new THREE.MeshBasicMaterial());
  const gates = GROUPS.map((_, g) => { const r = reader(g, keep), body = many(r.body, bone, LANES), lamp = many(r.lamp, lampLight, LANES); body.castShadow = true; return { body, lamp }; });
  await breathe();

  let W = 1, H = 1, goal = 0, s = 0, stage = -1, going = false, frame = 0, last = 0, px = 0, py = 0, sx = 0, sy = 0, ratio = 1, slow = 0, count = 0, tick2 = 0, dead = false, ready = false;
  const eye = new THREE.Vector3(), look = new THREE.Vector3(), m4 = new THREE.Matrix4(), p = new THREE.Vector3(), q = new THREE.Quaternion(), one = new THREE.Vector3(1, 1, 1), up = new THREE.Vector3(0, 1, 0), right = new THREE.Vector3(1, 0, 0), a = new THREE.Vector3(), tone = new THREE.Color();
  const labels: (Label & { p: THREE.Vector3 })[] = Array.from({ length: 6 }, () => ({ text: "", x: 0, y: 0, show: 0, p: new THREE.Vector3() }));

  const aim = () => {
    const narrow = W / H < 0.95;
    look.set(at(LX, s) - (narrow ? 1.3 * near(s, 8) : 0), at(LY, s), at(LZ, s)); eye.set(at(EX, s) + sx * 0.5, at(EY, s) - sy * 0.35, at(EZ, s)).sub(look).multiplyScalar(narrow ? at([1.3, 1.45, 1.5, 1.55, 1.75, 1.5, 1.45, 1.6, 1.75, 1.45], s) : W / H < 1.45 ? 1.12 : 1).add(look);
    camera.position.copy(eye); camera.lookAt(look); camera.aspect = W / H;
    // The text stands on the left, or below on a narrow window, so the picture moves out of its way.
    camera.setViewOffset(W, H, narrow ? 0 : -W * (W / H < 1.45 ? 0.2 : 0.16), narrow ? H * at([-0.17, 0.17, 0.17, 0.17, 0.17, 0.17, 0.17, 0.17, 0.17, 0.29], s) : 0, W, H); camera.updateProjectionMatrix(); camera.updateMatrixWorld();
    fog.near = at(FOG, s) * 0.42; fog.far = at(FOG, s) * (narrow ? 1.25 : 1);
  };

  const open = () => near(s, 4) * (Math.abs(s - 4) < 0.5 ? 1 : 0);
  const draw = () => {
    const lift = o.still ? (Math.round(s) === 4 ? 1 : 0) : smoothstep(open(), 0, 1); house.open(lift);
    let n = 0, k = 0;
    const put = (x: number, y: number, z: number, yaw: number, c: THREE.Color, size: number, shine2: number, ringed: boolean, roll = 0) => {
      if (n >= MOST) return;
      q.setFromAxisAngle(up, yaw); if (roll) q.multiply(new THREE.Quaternion().setFromAxisAngle(right, roll));
      m4.compose(p.set(x, y + 0.2, z), q, one.setScalar(size)); pills.setMatrixAt(n, m4); pills.setColorAt(n, c);
      if (ringed && k < 90) { rings.setMatrixAt(k, m4); rings.setColorAt(k, tone.copy(c === SPENT ? DIM : INK)); k++; }
      m4.makeScale(size, 1, size).setPosition(x, y + 0.014, z); shine.setMatrixAt(n, m4); shine.setColorAt(n, tone.copy(shine2 ? c : BLACK).multiplyScalar(shine2)); n++;
    };
    const ringed = (m: Msg) => m.key === FOLLOWED;
    for (const m of flow.coming) {
      const age = flow.time - m.born, x = laneX(m.lane);
      if (m.only >= 0 && age < INBOUND) { const u = smoothstep((age - INBOUND + RETURN) / RETURN, 0, 1); put(lerp(TRAY.x, x, u), 0.1 + Math.sin(u * Math.PI) * 3.1, lerp(TRAY.z + 1.3, FRONT, u), u * 0.4, LIME, 1, 0, ringed(m), u * 6.283); continue; }
      if (age < INBOUND) { // over the plate to the partition that its key names
        const z = lerp(START + 2, FRONT, age / INBOUND), u = clamp((PLATE - z) / (PLATE - FRONT - 0.7), 0, 1), v = smoothstep(u, 0, 1), from = laneX(m.from); put(lerp(from, x, v), 0, z, ((x - from) * 6 * u * (1 - u)) / 6 * 0.55, COMING, smoothstep(age, 0, 0.2), 0.3, ringed(m)); continue;
      }
      const u = (age - INBOUND) / INSIDE, z = FRONT * (1 - u); // the leader's copy, then the followers'
      put(x, 0, z, 0, u > 0.42 ? LIME : COMING, 1, u > 0.42 ? 0.55 : 0.25, ringed(m));
      if (lift > 0.02) [0.3, 0.55].forEach((t, i) => { const grow = smoothstep(u, t - 0.12, t); if (grow > 0) put(x, (i + 1) * (DECK + lift * 1.05), z, 0, LIME, grow, 0.5 * grow, ringed(m)); });
    }
    flow.lanes.forEach((l, i) => {
      track.move(i, l.belt);
      const first = Math.min(...flow.readers.map((r) => r[i]!.done));
      for (const m of l.msgs) {
        const back = l.belt - m.index - 1; if (back > TAIL || m.dead) continue;
        const waits = m.only >= 0 ? m.index >= flow.readers[m.only]![i]!.done : m.index >= first, trouble = m.broken && m.attempts > 0;
        put(laneX(i), trouble ? 0.04 * Math.sin(flow.time * 40) * flow.readers[SHIPPING]![i]!.flash + 0.02 : 0, -Math.max(0, back) * PITCH - 0.31, 0, trouble ? AMBER : waits ? LIME : SPENT, 1, trouble ? 0.6 : waits ? 0.5 : 0, ringed(m));
      }
    });
    flow.dead.forEach((m, j) => { // out of the queue, into the tray
      const u = o.still ? 1 : clamp((flow.time - m.dead) / 1.1, 0, 1), v = smoothstep(u, 0, 1), z = TRAY.z + 1.3 - j * 0.6; put(lerp(laneX(m.lane), TRAY.x, v), Math.sin(u * Math.PI) * 1.5 + 0.06 * v, lerp(TRAY.z, z, v), 0, u < 0.25 ? AMBER : RED, 1, 0.35, ringed(m));
    });
    pills.count = shine.count = n; rings.count = k;
    for (const x of [pills, shine, rings]) { x.instanceMatrix.needsUpdate = true; if (x.instanceColor) x.instanceColor.needsUpdate = true; }
    gates.forEach(({ body, lamp }, g) => {
      for (let i = 0; i < LANES; i++) {
        const r = flow.readers[g]![i]!, back = Math.min(TAIL - 1, flow.lanes[i]!.belt - r.at), stuck = r.retry > flow.time && !flow.paused[g];
        m4.makeTranslation(laneX(i), 0, -back * PITCH); body.setMatrixAt(i, m4); lamp.setMatrixAt(i, m4);
        body.setColorAt(i, tone.copy(flow.paused[g] ? DIM : INK)); lamp.setColorAt(i, flow.paused[g] ? tone.setHex(0x101210) : stuck ? tone.copy(AMBER) : tone.copy(DIM).lerp(INK, r.flash));
      }
      for (const x of [body, lamp]) { x.instanceMatrix.needsUpdate = true; x.instanceColor!.needsUpdate = true; }
    });
  };

  /** The words in the picture. */
  const say = () => {
    let i = 0; const L = lane(FOLLOWED), l = flow.lanes[L]!;
    const add = (text: string, x: number, y: number, z: number, show: number) => { const e = labels[i++]; if (e) { e.text = text; e.p.set(x, y, z); e.show = show; } };
    const readerZ = (g: number, n: number) => -Math.min(TAIL - 1, flow.lanes[n]!.belt - flow.readers[g]![n]!.at) * PITCH, wide = W > 700;
    if (near(s, 1)) { const m = flow.coming.find((x) => x.key === FOLLOWED && x.only < 0 && flow.time - x.born > 0.35 && flow.time - x.born < 1.7); if (m) { const z = lerp(START + 2, FRONT, (flow.time - m.born) / INBOUND); add(`key ${FOLLOWED}`, laneX(m.from) * (z > PLATE ? 1 : 0.8), 0.75, z, near(s, 1)); } }
    if (near(s, 2)) for (let n = 0; n < LANES; n++) add(wide ? `Partition ${n}` : String(n), laneX(n), 0.3, FRONT + 0.75, near(s, 2));
    if (near(s, 3)) for (const back of wide ? [2, 3, 4] : [3]) { const m = l.msgs.at(-1 - back); if (m) add(`offset ${(1200 + m.index).toLocaleString("en-US")}`, laneX(L) + 0.2, 0.62, -(l.belt - m.index - 1) * PITCH - 0.31, near(s, 3)); }
    if (near(s, 4)) ["leader", "copy", "copy"].forEach((t, n) => add(`Broker ${[2, 3, 1][n]}, ${t}`, -2.3, n * (DECK + 1.05) + 0.45, FRONT - 0.2, near(s, 4) * smoothstep(open(), 0.6, 1)));
    if (near(s, 5) || near(s, 9)) GROUPS.forEach((t, g) => add(t, laneX(2) - 0.95, 1.1, readerZ(g, 2), Math.max(near(s, 5), near(s, 9)) * (wide ? 1 : 0)));
    if (near(s, 6)) add(`${GROUPS[NOTIFICATION]}, ${flow.waiting(NOTIFICATION)} behind`, laneX(1), 1.55, readerZ(NOTIFICATION, 1), near(s, 6));
    if (near(s, 7)) { const m = l.msgs.find((x) => x.broken && x.attempts > 0 && !x.dead); if (m) add(`attempt ${m.attempts} of ${ATTEMPTS} failed`, laneX(L), 1.5, readerZ(SHIPPING, L), near(s, 7)); }
    if (near(s, 8) && flow.dead.length) add("set aside", TRAY.x, 0.7, TRAY.z + 1.3, near(s, 8));
    for (let j = i; j < labels.length; j++) labels[j]!.show = 0;
    for (const e of labels) { a.copy(e.p).project(camera); e.x = ((a.x + 1) / 2) * W; e.y = ((1 - a.y) / 2) * H; if (a.z > 1 || e.x < 0 || e.x > W || e.y < 0) e.show = 0; const half = e.text.length * 4.3 + 18; e.x = clamp(e.x, half, Math.max(half, W - half)); }
    o.onFrame(labels);
  };
  const render = () => { aim(); draw(); renderer.render(scene, camera); say(); };
  const act = (dt: number) => { const now = Math.round(s); tick2 += dt; if (now !== stage || tick2 > 0.4) { tick2 = 0; stage = now; if (stage < 9) flow.scene(stage); } };
  const tick = (now: number) => {
    if (!going) return;
    frame = requestAnimationFrame(tick);
    const dt = Math.min(0.05, (now - last) / 1000 || 0.016); last = now;
    s = damp(s, goal, 6, dt); if (Math.abs(s - goal) < 0.0005) s = goal;
    sx = damp(sx, px, 3, dt); sy = damp(sy, py, 3, dt); act(dt); flow.step(dt);
    // Fewer pixels when a slow machine falls behind.
    if (dt > 0.024) slow++; if (++count >= 90) { if (slow > 40 && ratio > 1) { ratio = Math.max(1, ratio - 0.35); resize(); } slow = count = 0; }
    render();
  };
  /** Without motion every stage is one picture, at the moment that explains it. */
  const pose = () => {
    const now = Math.round(s); s = now; if (now === stage) return; stage = now; if (now >= 9) return;
    flow.scene(now); if (now === 6) flow.run(8);
    for (let i = 0; i < 400 && ((now === 7 && !flow.lanes[lane(FOLLOWED)]!.msgs.some((m) => m.attempts === 2 && !m.dead)) || (now === 8 && !flow.dead.length)); i++) flow.step(1 / 30);
    for (let i = 0; i < 90 && now === 1 && !flow.coming.some((m) => m.key === FOLLOWED && Math.abs(flow.time - m.born - 0.9) < 0.1); i++) flow.step(1 / 30);
    if (now === 5) flow.run(6);
  };
  const resize = () => { const r = canvas.getBoundingClientRect(); W = Math.max(1, r.width); H = Math.max(1, r.height); renderer.setPixelRatio(Math.min(devicePixelRatio, ratio)); renderer.setSize(W, H, false); if (ready && !going && !dead) render(); };
  ratio = Math.min(devicePixelRatio, o.small ? 1.75 : 2); resize(); aim(); draw();
  // Nothing is drawn before the shaders are ready: the first frame would wait for them, and so would the page.
  await renderer.compileAsync(scene, camera); ready = true; render(); o.onReady();
  return {
    set(v, now) { goal = v; if (now) s = v; if (o.still || !going) { s = v; if (o.still) pose(); if (ready) render(); } },
    pointer(x, y) { if (!o.still) { px = x; py = y; } },
    resize,
    run(on) { if (on === going) return; if (on && o.still) { render(); return; } going = on; if (on) { last = performance.now(); frame = requestAnimationFrame(tick); } else cancelAnimationFrame(frame); },
    nudge(dt) { flow.run(dt); if (ready && !going && !dead) render(); },
    dispose() { dead = true; going = false; cancelAnimationFrame(frame); for (const x of junk) x.dispose(); },
  };
}
