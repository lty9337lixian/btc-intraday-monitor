// Run with node tests/heatmap_geometry.cjs. No network or browser.
const fs=require('node:fs'),assert=require('node:assert/strict'),path=require('node:path');
const html=fs.readFileSync(path.resolve(__dirname,'../monitor/static/index.html'),'utf8');
const begin=html.indexOf(' function edges('), end=html.indexOf(' function paint()',begin);
assert(begin>=0&&end>begin);
const {edges,locate}=new Function(html.slice(begin,end)+';return {edges,locate}')();
const xs=edges(180,46,307,2),ys=edges(61,291,13,1);
assert.deepEqual(locate(xs,ys,56.05,286.1),[7,0]);
assert.equal(locate(xs,ys,307,13),undefined);
assert.equal(locate(xs,ys,46,291),undefined);
assert.deepEqual(locate(xs,ys,46,13),[0,60]);
// Backing stores round CSS sizes at fractional pixel ratios.
assert(html.includes("w:canvas.width/ratio,h:canvas.height/ratio"));
const fractional=edges(180,46,306,1.5),backing=Math.round(311*1.5)/1.5;
assert.deepEqual(locate(fractional,ys,294.5*backing/311,286.1),[172,0]);
let cells=0,grids=0;
for(const ratio of [1,1.25,1.5,2])for (const width of [240,312,798,1034]){
 for (const bands of [41,61,200,360,670]){
  const height=Math.max(278,40+Math.ceil(2.1*bands/ratio));
  const x=edges(180,width<550?46:60,width-5,ratio),y=edges(bands,height-27,13,ratio);
  grids++;
  for(let j=0;j<bands;j++){
   const half=Math.round((y[j]+y[j+1])*ratio/2)/ratio;
   assert(half>y[j+1]&&half<y[j]);
   for(let i=0;i<180;i+=7){
    assert(x[i+1]>x[i]);
    assert.deepEqual(locate(x,y,x[i],y[j+1]),[i,j]);
    assert.deepEqual(locate(x,y,x[i+1]-.001,y[j]-.001),[i,j]);cells++;
   }
  }
 }
}
console.log(JSON.stringify({grids,cells,checkedCorners:cells*2}));
