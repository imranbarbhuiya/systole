// The page's scrollbar as running blood. It only draws and drags: the page still scrolls by itself, and without this file
// (no script, no WebGL, reduced motion, touch) the browser's own scrollbar in style.css is there instead.
const WIDE = 76, AXIS = WIDE - 13, TOP = 74, FLOOR = 30;
const vertex = `attribute vec2 a;void main(){gl_Position=vec4(a,0,1);}`;
// Everything is one liquid: distances to drops, runs and pool, melted together, then lit like a wet surface.
const fragment = `precision highp float;
uniform vec2 size;uniform float ratio,time,flow,fat,pull,fill,wave,night;uniform vec4 runs[4];uniform vec3 drops[5];
float melt(float a,float b,float k){float h=max(k-abs(a-b),0.)/k;return min(a,b)-h*h*k*.25;}
float hash(float n){return fract(sin(n)*43758.5453);}
float noise(float y){float i=floor(y),f=fract(y);f=f*f*(3.-2.*f);return mix(hash(i),hash(i+1.),f);}
float body(vec2 p){
  float d=length((p-vec2(${AXIS - 2}.,-9.))/vec2(27.,17.))*17.-17.;
  for(int i=0;i<4;i++){vec4 r=runs[i];float s=float(i)*17.;
    float x=r.x+(noise(p.y*.013+s)-.5)*5.*smoothstep(0.,60.,r.y-p.y);
    float w=r.z*(.62+.55*noise(p.y*.03+s-flow*.012)+.25*exp(-max(r.y-p.y,0.)*.03));
    d=melt(d,length(vec2(p.x-x,max(p.y-r.y,0.)))-w,7.);
    vec2 q=p-vec2(r.x,r.y);q.y/=1.+r.w*(q.y<0.?1.6:.35);d=melt(d,length(q)-r.z*1.55,8.);}
  vec2 q=p-vec2(runs[0].x,runs[0].y+2.);q.y/=q.y<0.?1.5+pull*1.7:1.+pull*.25;d=melt(d,length(q)-fat*(1.-pull*.16),12.);
  for(int i=0;i<5;i++){vec3 o=drops[i];if(o.z>0.){vec2 e=p-o.xy;e.y/=e.y<0.?1.9:1.;d=melt(d,length(e)-o.z,7.);}}
  float up=wave*sin(p.x*.32-time*9.)*exp(-abs(p.x-${AXIS}.)*.03);
  vec2 pool=vec2(20.+fill*20.,5.+fill*15.);
  return melt(d,(length((p-vec2(${AXIS}.,size.y+1.+up))/pool)-1.)*pool.y,10.);
}
void main(){
  vec2 p=vec2(gl_FragCoord.x,size.y*ratio-gl_FragCoord.y)/ratio;
  float d=body(p);float edge=clamp(.5-d*ratio,0.,1.);if(edge<=0.){gl_FragColor=vec4(0);return;}
  vec2 g=vec2(body(p+vec2(.7,0))-body(p-vec2(.7,0)),body(p+vec2(0,.7))-body(p-vec2(0,.7)))/1.4;
  float t=clamp(-d/7.5,0.,1.);
  vec3 n=normalize(vec3(g*(1.-t)*1.25,.35+t));
  n=normalize(n+vec3((noise(p.y*.09-flow*.05)-.5)*.22,(noise(p.y*.06+9.-flow*.04)-.5)*.3,0));
  vec3 lamp=normalize(vec3(-.55,-.62,.62)),back=normalize(vec3(.8,.35,.35));
  vec3 c=mix(vec3(.30,.0,.03),vec3(.80,.06,.15),clamp(dot(n,lamp)*.75+.32,0.,1.));
  c=mix(c,vec3(.55,.01,.06),t*.35);
  c+=vec3(.75,.12,.18)*pow(max(dot(n,back),0.),5.)*(.35+.35*night);
  vec3 h=normalize(lamp+vec3(0,0,1));float s=max(dot(n,h),0.);
  c+=vec3(1.,.86,.86)*(smoothstep(.955,.99,s)*.75+pow(s,14.)*.14);
  gl_FragColor=vec4(clamp(c,0.,1.)*edge,edge);
}`;

/** Draws the scrollbar into the page. Throws if the browser can't. `drip` is called when a drop lands in the pool. */
export function open({ root, isNight, drip }) {
  const canvas = document.createElement("canvas"), grip = document.createElement("div");
  const gl = canvas.getContext("webgl", { premultipliedAlpha: true, antialias: false });
  if (!gl) throw new Error("no WebGL");
  const program = gl.createProgram();
  for (const [kind, text] of [[gl.VERTEX_SHADER, vertex], [gl.FRAGMENT_SHADER, fragment]]) {
    const s = gl.createShader(kind);
    gl.shaderSource(s, text); gl.compileShader(s); gl.attachShader(program, s);
  }
  gl.linkProgram(program);
  if (!gl.getProgramParameter(program, gl.LINK_STATUS)) throw new Error("the shader didn't link");
  gl.useProgram(program);
  gl.bindBuffer(gl.ARRAY_BUFFER, gl.createBuffer());
  gl.bufferData(gl.ARRAY_BUFFER, new Float32Array([-1, -1, 3, -1, -1, 3]), gl.STATIC_DRAW);
  const corner = gl.getAttribLocation(program, "a");
  gl.enableVertexAttribArray(corner);
  gl.vertexAttribPointer(corner, 2, gl.FLOAT, false, 0, 0);
  const at = new Map(), u = (name) => at.get(name) ?? (at.set(name, gl.getUniformLocation(program, name)), at.get(name));
  canvas.className = "blood"; grip.className = "blood-grip";
  for (const e of [canvas, grip]) e.setAttribute("aria-hidden", "true"); // the page scrolls with the keyboard as ever
  document.body.append(canvas, grip);

  // Each run follows the big drop, slower and less far.
  const runs = [[0, 1, 0, 4.4], [-5.5, 0.6, 12, 2.7], [6, 0.8, 4, 2.4], [-9.5, 0.3, 16, 2.1]].map(([x, far, plus, r]) => ({ x, far, plus, r, y: 0, v: 0 }));
  const drops = [];
  let high = 0, room = 0, ratio = 1, last = 0, frame = 0, flow = 0, wave = 0, swell = 0, owed = 0, wait = 0, held = null, over = false;
  const spot = () => TOP + (room ? Math.min(1, Math.max(0, scrollY / room)) : 0) * (high - TOP - FLOOR);
  function size() {
    high = innerHeight; room = root.scrollHeight - high; ratio = Math.min(2, devicePixelRatio || 1);
    canvas.hidden = grip.hidden = room < 2;
    const w = Math.round(WIDE * ratio), h = Math.round(high * ratio);
    if (canvas.width !== w || canvas.height !== h) { canvas.width = w; canvas.height = h; gl.viewport(0, 0, w, h); }
    go();
  }
  function step(now) {
    const dt = Math.min(0.04, Math.max(0.001, (now - last) / 1000)), goal = spot(), before = runs[0].y;
    last = now;
    for (const [i, r] of runs.entries()) {
      const to = i ? Math.min(r.plus + goal * r.far, high - FLOOR) : goal, k = i ? 34 - i * 6 : held ? 2600 : 900, c = i ? 7.5 : held ? 95 : 48;
      for (let n = 0; n < 4; n++) { r.v += ((to - r.y) * k - r.v * c) * (dt / 4); r.y += r.v * (dt / 4); }
    }
    const lead = runs[0], moved = lead.y - before;
    flow += moved;
    if (Math.abs(moved) > 0.4) owed = 3; // a few drips after each scroll, then it rests
    wait -= dt;
    if (owed && wait < 0.5 && Math.abs(lead.v) < 60 && lead.y < high - FLOOR - 24) swell = Math.min(1, swell + dt * 2.2); else if (Math.abs(lead.v) >= 60) swell = 0;
    if (swell === 1 && drops.length < 5) { drops.push({ x: AXIS + lead.x, y: lead.y + 11, v: 20, r: 3.6 }); swell = 0; owed--; wait = 1.1 + Math.random() * 0.9; }
    for (const o of drops) { o.v += 1500 * dt; o.y += o.v * dt; }
    for (let i = drops.length; i--;) if (drops[i].y > high - 6) { drops.splice(i, 1); wave = 3.2; drip?.(); }
    wave *= Math.exp(-dt * 2.6);
    draw(now / 1000);
    const calm = !owed && !drops.length && !held && wave < 0.05 && runs.every((r) => Math.abs(r.v) < 0.5);
    frame = calm || document.hidden ? 0 : requestAnimationFrame(step);
  }
  function draw(time) {
    const far = room ? Math.min(1, Math.max(0, scrollY / room)) : 0, lead = runs[0], pull = Math.min(1, Math.abs(lead.v) / 1500);
    gl.uniform2f(u("size"), WIDE, high);
    for (const [name, v] of Object.entries({ ratio, time: time % 1000, flow: flow % 1e5, fat: 8.2 + swell * 1.5 + (over || held ? 1.6 : 0), pull: Math.max(pull, swell * 0.3), fill: far, wave, night: isNight() ? 1 : 0 })) gl.uniform1f(u(name), v);
    gl.uniform4fv(u("runs"), runs.flatMap((r) => [AXIS + r.x, r.y, r.r, Math.min(1, Math.abs(r.v) / 500)]));
    gl.uniform3fv(u("drops"), Array.from({ length: 5 }, (_, i) => (drops[i] ? [drops[i].x, drops[i].y, drops[i].r] : [0, 0, 0])).flat());
    gl.drawArrays(gl.TRIANGLES, 0, 3);
  }
  function go() { if (!frame && !document.hidden && !canvas.hidden) { last = performance.now(); frame = requestAnimationFrame(step); } }

  const to = (y) => scrollTo({ top: ((y - TOP) / (high - TOP - FLOOR)) * room, behavior: "instant" });
  grip.addEventListener("pointerdown", (e) => {
    if (e.button) return;
    e.preventDefault(); // no text gets selected
    const off = e.clientY - spot();
    held = { off: Math.abs(off) < 26 ? off : 0 }; // beside the drop: it comes to the pointer
    grip.setPointerCapture(e.pointerId);
    grip.classList.add("held");
    to(e.clientY - held.off);
    go();
  });
  grip.addEventListener("pointermove", (e) => { if (held) to(e.clientY - held.off); });
  for (const end of ["pointerup", "pointercancel", "lostpointercapture"]) grip.addEventListener(end, () => { held = null; grip.classList.remove("held"); });
  for (const [name, on] of [["pointerenter", true], ["pointerleave", false]]) grip.addEventListener(name, () => { over = on; owed = Math.max(owed, 1); go(); });
  addEventListener("scroll", go, { passive: true });
  addEventListener("resize", size);
  document.addEventListener("visibilitychange", go);
  new ResizeObserver(size).observe(document.body);
  canvas.addEventListener("webglcontextlost", () => { canvas.remove(); grip.remove(); delete root.dataset.bleed; });
  size();
  for (const r of runs) r.y = Math.min(r.plus + spot() * r.far, high - FLOOR) * 0.35; // it runs in when the page opens
  return { redraw: go };
}
