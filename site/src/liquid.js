// The wet part of the site: blood drawn with WebGL. A caller says where the liquid is, as a distance, and this lights it.
// Thin blood lets the light through, thick blood swallows all but the deepest red, and the surface mirrors a window.
const vertex = `attribute vec2 a;void main(){gl_Position=vec4(a,0,1);}`;
const tools = `precision highp float;uniform vec2 size;uniform float ratio,time,flow,rush,night;
float melt(float a,float b,float k){float h=max(k-abs(a-b),0.)/k;return min(a,b)-h*h*k*.25;}
float hash(float n){return fract(sin(n)*43758.5453);}
float noise(float y){float i=floor(y),f=fract(y);f=f*f*(3.-2.*f);return mix(hash(i),hash(i+1.),f);}
float cloud(vec2 p){vec2 i=floor(p),f=fract(p);f=f*f*(3.-2.*f);float n=i.x+i.y*57.;return mix(mix(hash(n),hash(n+1.),f.x),mix(hash(n+57.),hash(n+58.),f.x),f.y);}
`;
const light = `void main(){
  vec2 p=vec2(gl_FragCoord.x,size.y*ratio-gl_FragCoord.y)/ratio;
  float d=body(p),dry=dried(p);vec4 under=vec4(0);
  if(d>7.&&dry<=0.){gl_FragColor=under;return;}
  // On paper it throws a soft shadow, and where it has been it leaves a stain that dries away.
  under.a=(1.-night)*.3*smoothstep(3.5,-3.,body(p-vec2(1.6,2.6)));
  under=mix(under,vec4(.30,.01,.02,1.),dry*.62);
  float edge=clamp(.5-d*ratio,0.,1.);if(edge<=0.){gl_FragColor=under;return;}
  vec2 g=vec2(body(p+vec2(.6,0))-body(p-vec2(.6,0)),body(p+vec2(0,.6))-body(p-vec2(0,.6)))/1.2;
  float t=clamp(-d/11.,.012,1.),dome=sqrt(t*(2.-t));
  vec2 slope=g*(1.-t)/dome;
  slope+=vec2(cloud(vec2(p.x*.16,(p.y-flow)*.05))-.5,cloud(vec2(p.x*.12+7.,(p.y-flow)*.07))-.5)*(.55+rush*.5)*min(1.,t*2.5);
  vec3 n=normalize(vec3(slope,1.05));
  vec3 c=vec3(.84,.035,.05)*exp(-dome*vec3(.62,2.3,2.0));
  c*=.72+.42*dot(n,normalize(vec3(-.4,-.55,.75)));
  // Light that went in at the window side comes out at the other, as in any drop.
  c+=vec3(.62,.02,.03)*pow(clamp(dot(n.xy,vec2(.55,.83)),0.,1.),2.2)*dome;
  vec3 m=vec3(2.*n.z*n.xy,2.*n.z*n.z-1.);
  float skin=.03+.97*pow(1.-n.z,5.);
  vec2 w=m.xy-vec2(-.50,-.62);w=vec2(w.x*.93-w.y*.36,w.x*.36+w.y*.93);
  float pane=smoothstep(.2,.13,abs(w.x))*smoothstep(.3,.2,abs(w.y));
  float torn=smoothstep(.3,.62,cloud(vec2(p.x*.1,(p.y-flow*.6)*.045)));
  float strip=smoothstep(.12,.0,abs(m.x-.74))*smoothstep(.75,.1,abs(m.y));
  float tall=smoothstep(.13,.03,abs(m.x+.52+.12*m.y))*smoothstep(.55,.15,abs(m.y))*torn;
  c+=vec3(1.,.95,.92)*((pane*(.62+.3*cloud(p*.3))+tall*.5+strip*.15)*smoothstep(.7,2.2,-d)+skin*(.10+.22*smoothstep(.3,-.9,m.y)));
  c=mix(c,c*.55,smoothstep(1.4,.0,-d)*(1.-night)*.5);
  vec4 wet=vec4(clamp(c,0.,1.),1.)*mix(.86,1.,smoothstep(0.,2.5,-d));
  gl_FragColor=mix(under,wet+under*(1.-wet.a),edge);
}`;

/** `shape` is GLSL with its uniforms, `float body(vec2 p)` in CSS pixels and `float dried(vec2 p)`. Throws if the browser can't. */
export function liquid(canvas, shape) {
  const gl = canvas.getContext("webgl", { premultipliedAlpha: true, antialias: false });
  if (!gl) throw new Error("no WebGL");
  const program = gl.createProgram();
  for (const [kind, text] of [[gl.VERTEX_SHADER, vertex], [gl.FRAGMENT_SHADER, tools + shape + light]]) {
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
  let wide = 0, high = 0, ratio = 1;
  return {
    size(w, h, most = 2) {
      ratio = Math.min(most, devicePixelRatio || 1); wide = w; high = h;
      const W = Math.round(w * ratio), H = Math.round(h * ratio);
      if (canvas.width !== W || canvas.height !== H) { canvas.width = W; canvas.height = H; gl.viewport(0, 0, W, H); }
    },
    /** Numbers, and lists of vec3 or vec4 as `{ name: [size, values] }`. */
    draw(numbers, lists) {
      gl.uniform2f(u("size"), wide, high); gl.uniform1f(u("ratio"), ratio);
      for (const [name, v] of Object.entries(numbers)) gl.uniform1f(u(name), v);
      for (const [name, [n, v]] of Object.entries(lists)) gl[`uniform${n}fv`](u(name), v);
      gl.drawArrays(gl.TRIANGLES, 0, 3);
    },
  };
}
