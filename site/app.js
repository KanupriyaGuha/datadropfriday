const SOURCE_NAMES={spotify_global:"Spotify · Global",spotify_us:"Spotify · United States",apple_music:"Apple Music · United States",billboard:"Billboard · United States"};
let data=null, source="spotify_global", filter="all", selectedKey=null, query="";
const $=id=>document.getElementById(id);
const normalize=s=>String(s||"").normalize("NFKD").replace(/[\u0300-\u036f]/g,"").toLowerCase().replace(/[^a-z0-9]+/g," ").trim();
const chartSnapshots=()=>data.snapshots.filter(s=>s.charts[source]&&s.charts[source].length);
const currentSnapshot=()=>chartSnapshots().at(-1);
const previousSnapshot=()=>chartSnapshots().at(-2);
const findEquivalent=(rows,track)=>rows.find(x=>track.trackId&&x.trackId===track.trackId)||rows.find(x=>normalize(x.title)===normalize(track.title)&&normalize(x.artist)===normalize(track.artist));
const rankMovement=(track,previous)=>{if(!previous)return null;const old=findEquivalent(previous.charts[source]||[],track);return old?old.rank-track.rank:null};
const formatDate=value=>value?new Date(value+"T12:00:00").toLocaleDateString("en-US",{month:"short",day:"numeric",year:"numeric"}):"—";
const esc=s=>String(s||"").replace(/[&<>"']/g,c=>({"&":"&amp;","<":"&lt;",">":"&gt;",'"':"&quot;","'":"&#39;"}[c]));
const changeHTML=move=>move===null?'<span class="movement new">NEW</span>':move>0?'<span class="movement up">↑ '+move+'</span>':move<0?'<span class="movement down">↓ '+Math.abs(move)+'</span>':'<span class="movement flat">— 0</span>';
function rowsForDisplay(){
 const current=currentSnapshot(),previous=previousSnapshot();if(!current)return[];
 let rows=(current.charts[source]||[]).map(track=>({...track,movement:rankMovement(track,previous)}));
 if(filter==="climbing")rows=rows.filter(t=>t.movement>0);
 if(filter==="new")rows=rows.filter(t=>t.movement===null);
 if(query){const q=normalize(query);rows=rows.filter(t=>normalize(t.title+" "+t.artist+" "+t.album).includes(q));}
 return rows.sort((a,b)=>a.rank-b.rank);
}
function renderStats(){
 const current=currentSnapshot(),previous=previousSnapshot();if(!current)return;
 const tracks=current.charts[source]||[];
 const movers=tracks.map(t=>({track:t,move:rankMovement(t,previous)})).filter(x=>x.move!==null);
 const biggest=movers.sort((a,b)=>b.move-a.move)[0];
 const prevKeys=new Set((previous?.charts[source]||[]).map(t=>t.key));
 const fresh=tracks.filter(t=>!prevKeys.has(t.key)&&!(previous?.charts[source]||[]).some(p=>normalize(p.title)===normalize(t.title)&&normalize(p.artist)===normalize(t.artist))).length;
 $("stat-grid").innerHTML='<article class="stat-card"><div class="stat-label">Tracks on chart</div><div class="stat-value">'+tracks.length+'</div><div class="stat-sub">'+SOURCE_NAMES[source]+'</div></article><article class="stat-card"><div class="stat-label">New entries</div><div class="stat-value">'+fresh+'</div><div class="stat-sub">since previous snapshot</div></article><article class="stat-card"><div class="stat-label">Biggest climb</div><div class="stat-value">'+(biggest&&biggest.move>0?'↑ '+biggest.move:'—')+'</div><div class="stat-sub">'+(biggest&&biggest.move>0?esc(biggest.track.title):'no upward move')+'</div></article>';
}
function renderTable(){
 const rows=rowsForDisplay(),current=currentSnapshot();
 $("chart-title").textContent=SOURCE_NAMES[source]||"Chart";
 $("chart-date").textContent=current?formatDate(current.date):"No snapshots";
 $("visible-count").textContent=rows.length+" tracks shown";
 if(!rows.length){$("chart-rows").innerHTML='<tr><td colspan="5" class="empty-chart">No tracks match this view.</td></tr>';return;}
 $("chart-rows").innerHTML=rows.map(t=>'<tr data-key="'+encodeURIComponent(t.key)+'" class="'+(selectedKey===t.key?'selected':'')+'"><td class="rank-number">'+String(t.rank).padStart(2,"0")+'</td><td class="track-cell"><div class="track-title">'+esc(t.title)+'</div><div class="track-artist">'+esc(t.artist)+'</div></td><td class="album-cell" title="'+esc(t.album)+'">'+(t.album?esc(t.album):'<span aria-label="not available">—</span>')+'</td><td>'+changeHTML(t.movement)+'</td><td class="row-arrow">›</td></tr>').join("");
 document.querySelectorAll("#chart-rows tr[data-key]").forEach(tr=>tr.addEventListener("click",()=>{selectedKey=decodeURIComponent(tr.dataset.key);renderTable();const chosen=rows.find(x=>x.key===selectedKey)||rows[0];renderDetail(chosen);}));
}
function sparkline(track){
 const snaps=chartSnapshots().slice(-12),values=snaps.map(s=>{const found=findEquivalent(s.charts[source]||[],track);return found?found.rank:null});
 const w=300,h=88,left=13,right=9,top=9,bottom=16,innerW=w-left-right,innerH=h-top-bottom;
 const y=v=>top+((v-1)/49)*innerH,x=i=>left+(snaps.length<=1?innerW/2:i*innerW/(snaps.length-1));
 let segments=[],segment=[];
 values.forEach((v,i)=>{if(v===null){if(segment.length)segments.push(segment);segment=[];}else segment.push([x(i),y(v),i,v]);});
 if(segment.length)segments.push(segment);
 const paths=segments.map(s=>s.map((p,i)=>(i?"L":"M")+p[0].toFixed(1)+" "+p[1].toFixed(1)).join(" ")).join(" ");
 const points=values.map((v,i)=>v===null?"":'<circle class="spark-point" cx="'+x(i).toFixed(1)+'" cy="'+y(v).toFixed(1)+'" r="3"><title>'+esc(snaps[i].date)+': #'+v+'</title></circle>').join("");
 const labels=snaps.map((s,i)=>i===0||i===snaps.length-1?'<text class="spark-label" x="'+x(i).toFixed(1)+'" y="'+(h-1)+'" text-anchor="'+(i===0?"start":"end")+'">'+formatDate(s.date).replace(", "+new Date(s.date+"T12:00:00").getFullYear(),"")+'</text>':"").join("");
 return '<div class="spark-wrap"><svg viewBox="0 0 '+w+' '+h+'" role="img" aria-label="Chart rank history, lower line positions are higher ranks"><line class="spark-grid" x1="'+left+'" y1="'+y(1)+'" x2="'+(w-right)+'" y2="'+y(1)+'"/><line class="spark-grid" x1="'+left+'" y1="'+y(25)+'" x2="'+(w-right)+'" y2="'+y(25)+'"/><line class="spark-grid" x1="'+left+'" y1="'+y(50)+'" x2="'+(w-right)+'" y2="'+y(50)+'"/><path class="spark-line" d="'+paths+'"/>'+points+labels+'</svg></div>';
}
function marketState(track,otherSource){
 const rows=currentSnapshot()?.charts[otherSource]||[];
 const found=findEquivalent(rows,track);
 return found?("#"+found.rank):"—";
}
function renderDetail(track){
 if(!track){$("detail-panel").innerHTML='<div class="detail-empty">Select a track to explore its recent run.</div>';return;}
 const current=currentSnapshot(),recent=chartSnapshots().slice(-4);
 const appearances=recent.reduce((n,s)=>n+(findEquivalent(s.charts[source]||[],track)?1:0),0);
 const movement=rankMovement(track,previousSnapshot());
 const spotifyUrl=track.listenUrl||("https://open.spotify.com/search/"+encodeURIComponent(track.title+" "+track.artist));
 const appleUrl="https://music.apple.com/us/search?term="+encodeURIComponent(track.title+" "+track.artist);
 const album=track.album||"Not listed by this chart";
 const release=track.releaseDate?formatDate(track.releaseDate):"Not available";
 const cross='<div class="market-list"><div class="market-pill"><span>Spotify Global</span><strong>'+marketState(track,"spotify_global")+'</strong></div><div class="market-pill"><span>Spotify US</span><strong>'+marketState(track,"spotify_us")+'</strong></div><div class="market-pill"><span>Apple Music US</span><strong>'+marketState(track,"apple_music")+'</strong></div><div class="market-pill"><span>Billboard US</span><strong>'+marketState(track,"billboard")+'</strong></div></div>';
 $("detail-panel").innerHTML='<div class="detail-cover"><span class="cover-word">TRACK FILE&nbsp; / &nbsp;'+String(track.rank).padStart(2,"0")+'</span></div><div class="detail-content"><div class="detail-source">'+esc(SOURCE_NAMES[source])+' · '+formatDate(current?.date)+'</div><h3 class="detail-title">'+esc(track.title)+'</h3><div class="detail-artist">'+esc(track.artist)+'</div><div class="detail-links"><a class="listen-link" href="'+esc(spotifyUrl)+'" target="_blank" rel="noopener">↗ Listen on Spotify</a><a class="listen-link" href="'+esc(appleUrl)+'" target="_blank" rel="noopener">↗ Apple Music</a></div><div class="metadata-row"><div><div class="metadata-label">Album</div><div class="metadata-value">'+esc(album)+'</div></div><div><div class="metadata-label">Release date</div><div class="metadata-value">'+esc(release)+'</div></div><div><div class="metadata-label">Current rank</div><div class="metadata-value">#'+track.rank+' '+(movement===null?"· new":movement>0?"· ↑ "+movement:movement<0?"· ↓ "+Math.abs(movement):"· unchanged")+'</div></div><div><div class="metadata-label">Recent presence</div><div class="metadata-value">'+appearances+' of '+recent.length+' snapshots</div></div></div><div class="detail-subhead"><h4>Rank over time</h4><span>LAST '+Math.min(12,chartSnapshots().length)+' SNAPSHOTS · HIGHER IS BETTER</span></div>'+sparkline(track)+'<div class="detail-subhead"><h4>Where it appears</h4><span>LAST SNAPSHOT</span></div>'+cross+'</div>';
}
function render(){
 if(!data)return;
 renderStats();renderTable();
 const list=rowsForDisplay();
 const chosen=list.find(x=>x.key===selectedKey)||rowsForDisplay()[0]||(currentSnapshot()?.charts[source]||[])[0];
 selectedKey=chosen?.key||null;renderTable();renderDetail(chosen);
}
async function start(){
 try{
  const response=await fetch("data.json",{cache:"no-store"});if(!response.ok)throw new Error("chart data unavailable");data=await response.json();
  $("freshness-label").textContent="Snapshot · "+formatDate(data.updatedAt);
  render();
 }catch(error){$("chart-rows").innerHTML='<tr><td colspan="5" class="empty-chart">The chart archive could not be loaded. Try refreshing shortly.</td></tr>';$("freshness-label").textContent="Data unavailable";}
}
$("chart-select").addEventListener("change",e=>{source=e.target.value;selectedKey=null;render();});
$("search-input").addEventListener("input",e=>{query=e.target.value;render();});
document.querySelectorAll(".filter-button").forEach(button=>button.addEventListener("click",()=>{document.querySelector(".filter-button.active")?.classList.remove("active");button.classList.add("active");filter=button.dataset.filter;render();}));
document.addEventListener("keydown",e=>{if(e.key==="/"&&document.activeElement!==$("search-input")){e.preventDefault();$("search-input").focus();}if(e.key==="Escape"){$("search-input").blur();$("search-input").value="";query="";render();}});
start();
