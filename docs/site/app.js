const encoder = new TextEncoder();
const initial = ['Genesis: a place to begin', 'Alice → Bob: 10 demo units', 'Bob → Carol: 3 demo units'];
let blocks = [];
let busy = false;
async function hash(block) {
  const bytes = await crypto.subtle.digest('SHA-256', encoder.encode(JSON.stringify({index:block.index,data:block.data,previous_hash:block.previous_hash})));
  return Array.from(new Uint8Array(bytes), b=>b.toString(16).padStart(2,'0')).join('');
}
function escapeText(value) { return String(value).replace(/[&<>"']/g, c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c])); }
function render() {
  let broken = 0;
  document.querySelector('#chain').innerHTML = blocks.map((block,i)=>{
    const valid = i === 0 ? block.previous_hash === '0'.repeat(64) : block.previous_hash === blocks[i-1].hash;
    if (!valid && !broken) broken = i+1;
    return `<article class="block ${valid?'valid':'invalid'}"><div class="block-title"><span>BLOCK ${String(i+1).padStart(2,'0')}</span><span>${valid?'LINK INTACT':'LINK MISMATCH'}</span></div><div class="block-data">${escapeText(block.data)}</div><dl><dt>PREVIOUS HASH</dt><dd>${escapeText(block.previous_hash)}</dd><dt>THIS HASH</dt><dd>${escapeText(block.hash)}</dd></dl><div class="block-bottom">${i===0?'GENESIS':'REFERENCES BLOCK '+String(i).padStart(2,'0')} <span aria-hidden="true">${valid?'✓':'×'}</span></div></article>`;
  }).join('');
  const result = document.querySelector('#chain-result');
  result.classList.toggle('broken', Boolean(broken));
  result.textContent = broken ? `Broken link at block ${String(broken).padStart(2,'0')}. Its stored previous hash no longer matches the changed block.` : 'All three links are intact. Each block points to the current hash of its predecessor.';
}
async function rebuild(reset=false) {
  if (busy) return;
  busy = true; toggle(true);
  try {
    if(reset) blocks=initial.map((data,i)=>({index:i+1,data,previous_hash:'',hash:''}));
    for(let i=0;i<blocks.length;i++) {
      blocks[i].previous_hash=i===0?'0'.repeat(64):blocks[i-1].hash;
      blocks[i].hash=await hash(blocks[i]);
    }
    render();
  } catch { document.querySelector('#chain-result').textContent='SHA-256 is unavailable in this browser context. Use HTTPS or localhost to run the demonstration.'; }
  finally { busy=false;toggle(false); }
}
function toggle(disabled) { document.querySelectorAll('.demo-toolbar button').forEach(b=>b.disabled=disabled); }
document.querySelector('#tamper').addEventListener('click',async()=>{
  if(busy||!blocks.length)return;busy=true;toggle(true);
  try { blocks[1].data=blocks[1].data.includes('100')?initial[1]:'Alice → Bob: 100 demo units';blocks[1].hash=await hash(blocks[1]);render(); }
  finally { busy=false;toggle(false); }
});
document.querySelector('#relink').addEventListener('click',()=>rebuild());
document.querySelector('#reset').addEventListener('click',()=>rebuild(true));
document.querySelectorAll('[data-copy]').forEach(button=>button.addEventListener('click',async()=>{
  try { await navigator.clipboard.writeText(document.getElementById(button.dataset.copy).textContent);button.textContent='Copied ✓'; }
  catch { button.textContent='Select code to copy'; }
}));
rebuild(true);
