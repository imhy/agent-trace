// Four floats per visible instance come directly from WASM memory.
const vertexGL = `#version 300 es
layout(location=0) in vec4 item;
uniform vec3 viewport;
out vec3 color;
void main(){
  int part=gl_VertexID/6, corner=gl_VertexID%6;
  vec2 uv=vec2(float(corner==1||corner==2||corner==4),float(corner==2||corner==4||corner==5));
  vec2 xy=item.xy-vec2(0.,4.), size=vec2(8.);
  color=item.z>1.5?vec3(.96,.60,.49):item.z>.5?vec3(.85,.74,.53):vec3(.50,.84,.76);
  if(item.w>.5) color=vec3(1.);
  if(part>0){
    color=vec3(.29,.40,.46);
    xy=part==1?vec2(item.x-9.,item.y-viewport.z*.5):vec2(item.x-9.,item.y);
    size=item.x<=18.?vec2(0.):(part==1?vec2(1.,viewport.z*.5):vec2(9.,1.));
  }
  vec2 p=(xy+uv*size)/viewport.xy;
  gl_Position=vec4(p.x*2.-1.,1.-p.y*2.,0.,1.);
}`;
const fragmentGL=`#version 300 es
precision mediump float; in vec3 color; out vec4 pixel; void main(){pixel=vec4(color,1.);}`;
const shaderGPU=`
struct Output { @builtin(position) pos:vec4f, @location(0) color:vec3f };
@group(0) @binding(0) var<uniform> viewport:vec4f;
@vertex fn vertex(@builtin(vertex_index) v:u32,@location(0) item:vec4f)->Output{
 let part=v/6u; let c=v%6u;
 let uv=vec2f(select(0.,1.,c==1u||c==2u||c==4u),select(0.,1.,c==2u||c==4u||c==5u));
 var xy=item.xy-vec2f(0.,4.); var size=vec2f(8.);
 var color=select(select(vec3f(.50,.84,.76),vec3f(.85,.74,.53),item.z>.5),vec3f(.96,.60,.49),item.z>1.5);
 if(item.w>.5){color=vec3f(1.);}
 if(part>0u){
  color=vec3f(.29,.40,.46);xy=vec2f(item.x-9.,item.y);
  size=vec2f(9.,1.);if(part==1u){xy.y-=viewport.z*.5;size=vec2f(1.,viewport.z*.5);}
  if(item.x<=18.){size=vec2f(0.);}
 }
 let p=(xy+uv*size)/viewport.xy;
 return Output(vec4f(p.x*2.-1.,1.-p.y*2.,0.,1.),color);
}
@fragment fn fragment(in:Output)->@location(0) vec4f{return vec4f(in.color,1.);}`;

export async function renderer(kind,canvas,metrics){
  if(kind==="webgl2"){
    const gl=canvas.getContext("webgl2",{alpha:false});
    if(!gl)throw Error("WebGL2 is unavailable");
    const program=gl.createProgram();
    for(const [type,src] of [[gl.VERTEX_SHADER,vertexGL],[gl.FRAGMENT_SHADER,fragmentGL]]){
      const shader=gl.createShader(type);gl.shaderSource(shader,src);gl.compileShader(shader);
      if(!gl.getShaderParameter(shader,gl.COMPILE_STATUS))throw Error(gl.getShaderInfoLog(shader));
      gl.attachShader(program,shader);
    }
    gl.linkProgram(program);
    if(!gl.getProgramParameter(program,gl.LINK_STATUS))throw Error(gl.getProgramInfoLog(program));
    gl.useProgram(program);
    const debug=gl.getExtension("WEBGL_debug_renderer_info");
    metrics.device=gl.getParameter(debug?debug.UNMASKED_RENDERER_WEBGL:gl.RENDERER);
    const uniform=gl.getUniformLocation(program,"viewport");
    const data=gl.createBuffer();gl.bindBuffer(gl.ARRAY_BUFFER,data);
    gl.enableVertexAttribArray(0);gl.vertexAttribPointer(0,4,gl.FLOAT,false,16,0);gl.vertexAttribDivisor(0,1);
    return (view,w,h,step)=>{
      gl.viewport(0,0,canvas.width,canvas.height);gl.clearColor(.086,.125,.153,1);gl.clear(gl.COLOR_BUFFER_BIT);
      if(!view.length)return;
      gl.uniform3f(uniform,w,h,step);gl.bufferData(gl.ARRAY_BUFFER,view,gl.DYNAMIC_DRAW);
      gl.drawArraysInstanced(gl.TRIANGLES,0,18,view.length/4);
      if(gl.getError()!==gl.NO_ERROR)throw Error("WebGL2 draw failed");
      metrics.draws++;metrics.uploaded+=view.byteLength;metrics.gpuBytes=view.byteLength;
    };
  }
  const adapter=await navigator.gpu?.requestAdapter();
  if(!adapter)throw Error("WebGPU adapter is unavailable");
  const info=adapter.info;
  metrics.adapter={
    vendor:info?.vendor || "", architecture:info?.architecture || "", device:info?.device || "",
    description:info?.description || "", fallback:info?.isFallbackAdapter ?? adapter.isFallbackAdapter ?? null,
  };
  metrics.device=info?.description || [info?.vendor,info?.architecture].filter(Boolean).join(" ") || "WebGPU adapter";
  const device=await adapter.requestDevice();
  device.addEventListener("uncapturederror",e=>metrics.error=e.error.message);
  const context=canvas.getContext("webgpu"),format=navigator.gpu.getPreferredCanvasFormat();
  context.configure({device,format,alphaMode:"opaque"});
  const module=device.createShaderModule({code:shaderGPU});
  const pipeline=await device.createRenderPipelineAsync({layout:"auto",vertex:{module,entryPoint:"vertex",buffers:[
    {arrayStride:16,stepMode:"instance",attributes:[{shaderLocation:0,offset:0,format:"float32x4"}]}]},
    fragment:{module,entryPoint:"fragment",targets:[{format}]},primitive:{topology:"triangle-list"}});
  const uniform=device.createBuffer({size:16,usage:GPUBufferUsage.UNIFORM|GPUBufferUsage.COPY_DST});
  const group=device.createBindGroup({layout:pipeline.getBindGroupLayout(0),entries:[{binding:0,resource:{buffer:uniform}}]});
  let data;
  return(view,w,h,step)=>{
    const encoder=device.createCommandEncoder();
    const pass=encoder.beginRenderPass({colorAttachments:[{view:context.getCurrentTexture().createView(),
      clearValue:{r:.086,g:.125,b:.153,a:1},loadOp:"clear",storeOp:"store"}]});
    if(view.length){
      if(!data||data.size<view.byteLength){data?.destroy();data=device.createBuffer({size:view.byteLength,usage:GPUBufferUsage.VERTEX|GPUBufferUsage.COPY_DST});}
      device.queue.writeBuffer(data,0,view);device.queue.writeBuffer(uniform,0,new Float32Array([w,h,step,0]));
      pass.setPipeline(pipeline);pass.setBindGroup(0,group);pass.setVertexBuffer(0,data);pass.draw(18,view.length/4);
      metrics.draws++;metrics.uploaded+=view.byteLength+16;metrics.gpuBytes=data.size+16;
    }
    pass.end();device.queue.submit([encoder.finish()]);
  };
}
