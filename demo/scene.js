// Shows the points that the scene tool made, and where its two cameras stood.

const canvas = document.getElementById("scene");
const state = document.getElementById("scene-state");
const cameraColour = [900, 15000, 23000, 65535]; // seen on light and on dark
const seconds = (ms) => `${(ms / 1000).toFixed(1)} s`;
const front = { yaw: -0.2, pitch: 0, away: 1 };
const side = { yaw: -0.4, pitch: 0.34, away: 1.35 };
const eye = { ...front };
let gl, points, frames, middle, depth, photoLens;

const vertex = `#version 300 es
uniform vec4 turn; // cos and sin of yaw and pitch
uniform vec3 pivot;
uniform vec2 lens;
uniform float away, grain;
in vec3 at;
in vec4 colour;
out vec4 paint;
void main() {
  vec3 p = at - pivot;
  p = vec3(turn.x * p.x + turn.y * p.z, p.y, turn.x * p.z - turn.y * p.x);
  p = vec3(p.x, turn.z * p.y - turn.w * p.z, turn.z * p.z + turn.w * p.y);
  float far = away - p.z;
  gl_Position = vec4(p.xy * lens, far - 0.02 * away, far);
  // A point is as large as the photo's pixel it came from.
  gl_PointSize = max(1.0, grain * length(at) / far);
  vec3 dark = colour.rgb * 12.92, light = 1.055 * pow(colour.rgb, vec3(1.0 / 2.4)) - 0.055;
  paint = vec4(mix(light, dark, lessThanEqual(colour.rgb, vec3(0.0031308))), 1);
}`;
const fragment = `#version 300 es
precision mediump float;
in vec4 paint;
out vec4 colour;
void main() { colour = paint; }`;

// read takes the only mesh out of a binary glTF file.
function read(file) {
  const view = new DataView(file);
  if (view.getUint32(0, true) !== 0x46546c67) throw new Error("this is not a glTF file");
  const head = view.getUint32(12, true);
  const { accessors, bufferViews } = JSON.parse(new TextDecoder().decode(new Uint8Array(file, 20, head)));
  const part = (i) => new Uint8Array(file, 28 + head + (bufferViews[i].byteOffset ?? 0), bufferViews[i].byteLength);
  return { count: accessors[0].count, at: part(0), colour: part(1) };
}

function start(cloud, made) {
  gl = canvas.getContext("webgl2", { antialias: false });
  if (!gl) throw new Error("this browser has no WebGL 2");
  const program = gl.createProgram();
  for (const [kind, text] of [[gl.VERTEX_SHADER, vertex], [gl.FRAGMENT_SHADER, fragment]]) {
    const shader = gl.createShader(kind);
    gl.shaderSource(shader, text);
    gl.compileShader(shader);
    gl.attachShader(program, shader);
  }
  gl.bindAttribLocation(program, 0, "at");
  gl.bindAttribLocation(program, 1, "colour");
  gl.linkProgram(program);
  if (!gl.getProgramParameter(program, gl.LINK_STATUS)) throw new Error(gl.getProgramInfoLog(program));
  gl.useProgram(program);
  gl.uniforms = Object.fromEntries(["turn", "pivot", "lens", "away", "grain"].map((n) => [n, gl.getUniformLocation(program, n)]));
  gl.enable(gl.DEPTH_TEST);

  const mesh = (at, colour, count) => {
    const array = gl.createVertexArray();
    gl.bindVertexArray(array);
    for (const [i, data, size, type, scaled] of [[0, at, 3, gl.FLOAT, false], [1, colour, 4, gl.UNSIGNED_SHORT, true]]) {
      gl.bindBuffer(gl.ARRAY_BUFFER, gl.createBuffer());
      gl.bufferData(gl.ARRAY_BUFFER, data, gl.STATIC_DRAW);
      gl.enableVertexAttribArray(i);
      gl.vertexAttribPointer(i, size, type, scaled, 0, 0);
    }
    return { array, count };
  };
  points = mesh(cloud.at, cloud.colour, cloud.count);

  // The room turns around its middle: half of the points lie on each side of it.
  const all = new Float32Array(cloud.at.slice().buffer);
  middle = [0, 1, 2].map((axis) => all.filter((_, i) => i % 3 === axis).sort()[cloud.count >> 1]);
  depth = Math.hypot(...middle);
  photoLens = 252 / Math.tan((made.cameras[0].field_of_view * Math.PI) / 360); // photos are 504 pixels wide

  const lines = made.cameras.flatMap((c) => outline(c, depth * 0.1));
  frames = mesh(new Float32Array(lines), new Uint16Array(Array(lines.length / 3).fill(cameraColour).flat()), lines.length / 3);
}

// outline draws a camera as a pyramid that opens the way it looks.
function outline({ position: p, looks_along: z, field_of_view }, long) {
  const flat = Math.hypot(z[0], z[2]);
  const x = [-z[2] / flat, 0, z[0] / flat];
  const y = [x[1] * z[2] - x[2] * z[1], x[2] * z[0] - x[0] * z[2], x[0] * z[1] - x[1] * z[0]];
  const half = Math.tan((field_of_view * Math.PI) / 360);
  const corner = (a, b) => p.map((v, i) => v + long * (z[i] + a * half * x[i] - b * half * 0.66 * y[i]));
  const c = [corner(-1, -1), corner(1, -1), corner(1, 1), corner(-1, 1)];
  return c.flatMap((one, i) => [...p, ...one, ...one, ...c[(i + 1) % 4]]);
}

function draw() {
  if (!points) return;
  const scale = Math.min(devicePixelRatio, 2);
  const width = Math.round(canvas.clientWidth * scale), height = Math.round(canvas.clientHeight * scale);
  if (canvas.width !== width || canvas.height !== height) Object.assign(canvas, { width, height });
  const lens = 1.5;
  gl.viewport(0, 0, width, height);
  gl.clear(gl.COLOR_BUFFER_BIT | gl.DEPTH_BUFFER_BIT);
  gl.uniform4f(gl.uniforms.turn, Math.cos(eye.yaw), Math.sin(eye.yaw), Math.cos(eye.pitch), Math.sin(eye.pitch));
  gl.uniform3fv(gl.uniforms.pivot, middle);
  gl.uniform2f(gl.uniforms.lens, lens, (lens * width) / height);
  gl.uniform1f(gl.uniforms.away, eye.away * depth);
  gl.uniform1f(gl.uniforms.grain, (2.5 * lens * width) / 2 / photoLens);
  gl.bindVertexArray(points.array);
  gl.drawArrays(gl.POINTS, 0, points.count);
  gl.bindVertexArray(frames.array);
  gl.drawArrays(gl.LINES, 0, frames.count);
}

function move(yaw, pitch, away = 1) {
  sway = null;
  eye.yaw = Math.min(1.3, Math.max(-1.3, eye.yaw + yaw));
  eye.pitch = Math.min(1.4, Math.max(-0.4, eye.pitch + pitch));
  eye.away = Math.min(3, Math.max(0.4, eye.away * away));
  requestAnimationFrame(draw);
}

// The view starts where the photos were taken and moves aside, which shows
// that there is depth.
let sway = null;
function moveAside() {
  if (matchMedia("(prefers-reduced-motion: reduce)").matches) {
    Object.assign(eye, side);
    return draw();
  }
  const from = performance.now() + 500;
  const step = (sway = (t) => {
    if (sway !== step) return;
    const part = Math.min(1, Math.max(0, (t - from) / 2200));
    const eased = 1 - (1 - part) ** 4;
    for (const k in front) eye[k] = front[k] + (side[k] - front[k]) * eased;
    draw();
    if (part < 1) requestAnimationFrame(step);
  });
  requestAnimationFrame(step);
}

canvas.onpointerdown = (e) => canvas.setPointerCapture(e.pointerId);
canvas.onpointermove = (e) => {
  if (canvas.hasPointerCapture(e.pointerId)) move(e.movementX * 0.006, e.pointerType === "touch" ? 0 : e.movementY * 0.006);
};
canvas.onkeydown = (e) => {
  const way = { ArrowLeft: [-0.1, 0], ArrowRight: [0.1, 0], ArrowUp: [0, 0.1], ArrowDown: [0, -0.1] }[e.key];
  if (!way) return;
  e.preventDefault();
  move(...way);
};
document.getElementById("closer").onclick = () => move(0, 0, 0.8);
document.getElementById("farther").onclick = () => move(0, 0, 1.25);

async function load() {
  const get = async (name) => {
    const answer = await fetch(`runs/${name}`);
    if (!answer.ok) throw new Error(`the server answered ${answer.status}`);
    return answer;
  };
  try {
    const made = await get("scene.json").then((r) => r.json());
    const typical = made.run_ms.toSorted((a, b) => a - b)[made.run_ms.length >> 1];
    document.getElementById("warm").textContent =
      `Its model takes ${seconds(made.start_ms)} to load. The worker loads it once and keeps it, so each job after that takes ${seconds(typical)}, ` +
      `on ${made.machine} without a GPU.`;
    start(read(await get("scene.glb").then((r) => r.arrayBuffer())), made.made);
    new ResizeObserver(draw).observe(canvas);
    state.textContent = "";
    moveAside();
  } catch (error) {
    state.textContent = `The room cannot be shown: ${error.message}.`;
  }
}

// Two megabytes are fetched only when the reader gets near them.
new IntersectionObserver((seen, watch) => {
  if (!seen.some((one) => one.isIntersecting)) return;
  watch.disconnect();
  load();
}, { rootMargin: "300px" }).observe(canvas);
