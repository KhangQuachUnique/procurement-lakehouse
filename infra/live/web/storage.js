const $=id=>document.getElementById(id), buckets=['bronze','silver','gold'];
const state=new URLSearchParams(location.search), bucket=state.get('bucket')||'bronze', prefix=state.get('prefix')||'';
const node=(tag,text,parent)=>{const n=document.createElement(tag);n.textContent=text;parent.append(n);return n};
function link(parent,text,b,key=''){const a=node('a',text,parent);a.href='?'+new URLSearchParams({bucket:b,prefix:key});return a}
for(const b of buckets)if(link($('buckets'),b,b).textContent===bucket)$('buckets').lastChild.className='active';
$('path').textContent='s3://'+bucket;
link($('crumb'),bucket,bucket);
let part='',page=0,items=[],tokens=[''];
for(const name of prefix.split('/').filter(Boolean)){part+=name+'/';node('span',' / ',$('crumb'));link($('crumb'),name,bucket,part)}
function render(){
 const rows=$('rows'); rows.replaceChildren();
 for(const f of items){
  const name=f.key.slice(prefix.length);
  if(!name.toLowerCase().includes($('search').value.toLowerCase()))continue;
  const tr=node('tr','',rows),cell=node('td','',tr);
  if(f.dir)link(cell,'▰  '+name,bucket,f.key);else {cell.textContent=name;cell.title='ETag '+f.etag}
  node('td',f.dir?'—':f.bytes.toLocaleString('vi-VN')+' B',tr);
  node('td',f.dir?'—':new Date(f.modified).toLocaleString('vi-VN',{timeZone:'Asia/Ho_Chi_Minh'}),tr);
  const btn=node('button','Sao chép URI',node('td','',tr));
  btn.onclick=async()=>{const uri='s3://'+bucket+'/'+f.key;try{await navigator.clipboard.writeText(uri);btn.textContent='Đã sao chép'}catch{btn.textContent=uri}};
 }
 $('count').textContent='Trang '+(page+1)+' · '+rows.children.length+' mục';
}
async function load(){
 $('prev').disabled=$('next').disabled=true;$('count').textContent='Đang đọc S3…';$('rows').replaceChildren();
 try{const res=await fetch('/api/objects?'+new URLSearchParams({bucket,prefix,token:tokens[page]})),data=await res.json();if(!res.ok)throw Error(data.error);
 items=data.items;tokens[page+1]=data.next;render();$('next').disabled=!data.next;
 }catch(e){$('count').textContent=e.message}finally{$('prev').disabled=page===0}
}
$('search').oninput=render;$('prev').onclick=()=>{page--;load()};$('next').onclick=()=>{page++;load()};$('reload').onclick=load;load();
