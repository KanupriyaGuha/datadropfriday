const SOURCE_NAMES={spotify_global:"Spotify · Global",spotify_us:"Spotify · United States",apple_music:"Apple Music · United States",billboard:"Billboard · United States"};
let data=null,source="spotify_global",filter="all",view="tracks",selectedKey=null,query="",activityFilter="all";
function readWatchlist(){
 try{const value=JSON.parse(localStorage.getItem("ddf-watchlist")||"[]");return Array.isArray(value)?new Set(value):new Set();}
 catch{return new Set();}
}
let watchlist=readWatchlist();
const missingElement={textContent:"",innerHTML:"",addEventListener(){}};
const $=id=>document.getElementById(id)||missingElement;
const normalize=s=>String(s||"").normalize("NFKD").replace(/[\u0300-\u036f]/g,"").toLowerCase().replace(/[^a-z0-9]+/g," ").trim();
const snapshotsForSource=()=>data.snapshots.filter(s=>s.charts[source]&&s.charts[source].length);
const currentSnapshot=()=>snapshotsForSource().at(-1);
const previousSnapshot=()=>snapshotsForSource().at(-2);
const formatDate=value=>value?new Date(value+"T12:00:00").toLocaleDateString("en-US",{month:"short",day:"numeric",year:"numeric"}):"—";
const shortDate=value=>value?new Date(value+"T12:00:00").toLocaleDateString("en-US",{month:"short",day:"numeric"}):"—";
const esc=s=>String(s||"").replace(/[&<>"']/g,c=>({"&":"&amp;","<":"&lt;",">":"&gt;",'"':"&quot;","'":"&#39;"}[c]));
const findEquivalent=(rows,track)=>rows.find(x=>track.trackId&&x.trackId===track.trackId)||rows.find(x=>normalize(x.title)===normalize(track.title)&&normalize(x.artist)===normalize(track.artist));
const rankMovement=(track,previous)=>{if(!previous)return null;const old=findEquivalent(previous.charts[source]||[],track);return old?old.rank-track.rank:null};
const matchByName=(rows,track)=>rows.find(x=>normalize(x.title)===normalize(track.title)&&normalize(x.artist)===normalize(track.artist));
function chartGroups(tracks,kind){
 const groups=new Map();
 tracks.forEach(t=>{
  const label=kind==="artists"?t.artist:t.album;
  if(!label)return;
  const groupKey=normalize(label);
  if(!groups.has(groupKey))groups.set(groupKey,{key:kind+":"+groupKey,kind,title:label,artist:kind==="artists"?label:"",album:kind==="albums"?label:"",tracks:[]});
  groups.get(groupKey).tracks.push(t);
 });
 return [...groups.values()].map(g=>{
  g.tracks.sort((a,b)=>a.rank-b.rank);g.rank=g.tracks[0]?.rank||50;g.artist=kind==="artists"?g.title:[...new Set(g.tracks.map(t=>t.artist))].join(", ");
  const priorTracks=previousSnapshot()?.charts[source]||[];
  const priorGroup=chartGroupsBasic(priorTracks,kind).find(p=>p.key===g.key);
  g.movement=priorGroup?priorGroup.rank-g.rank:null;g.key=kind+":"+normalize(g.title);return g;
 }).sort((a,b)=>a.rank-b.rank);
}
function chartGroupsBasic(tracks,kind){
 const groups=new Map();
 tracks.forEach(t=>{const label=kind==="artists"?t.artist:t.album;if(!label)return;const k=kind+":"+normalize(label);if(!groups.has(k))groups.set(k,{key:k,rank:t.rank});else groups.get(k).rank=Math.min(groups.get(k).rank,t.rank);});
 return [...groups.values()];
}
function rawRows(){
 const current=currentSnapshot(),prior=previousSnapshot();if(!current)return[];
 const tracks=current.charts[source]||[];
 if(view==="tracks")return tracks.map(t=>({...t,kind:"tracks",movement:rankMovement(t,prior)}));
 return chartGroups(tracks,view);
}
function rowsForDisplay(){
 let rows=rawRows();
 if(filter==="climbing")rows=rows.filter(t=>t.movement>0);
 if(filter==="new")rows=rows.filter(t=>t.movement===null);
 if(filter==="watchlist")rows=rows.filter(t=>watchlist.has(t.key));
 if(query){const q=normalize(query);rows=rows.filter(t=>normalize(t.title+" "+t.artist+" "+t.album+" "+(t.tracks||[]).map(x=>x.title+" "+x.artist).join(" ")).includes(q));}
 return rows.sort((a,b)=>a.rank-b.rank);
}
function countNew(tracks,prior){
 const old=prior?.charts[source]||[];
 return tracks.filter(t=>!findEquivalent(old,t)).length;
}
function renderStats(){
 const current=currentSnapshot(),prior=previousSnapshot();if(!current)return;
 const tracks=current.charts[source]||[],movers=tracks.map(t=>({track:t,move:rankMovement(t,prior)})).filter(x=>x.move!==null);
 const biggest=movers.sort((a,b)=>b.move-a.move)[0],newCount=countNew(tracks,prior);
 const text=biggest&&biggest.move>0?esc(biggest.track.title)+" climbed "+biggest.move+" places on "+SOURCE_NAMES[source]+". This is chart movement, not a stream count.":"No upward rank movement in this snapshot. Persistence and cross-chart presence still add context.";
 $("stat-grid").innerHTML='<article class="metric-card"><span>TRACKS ON CHART</span><strong>'+tracks.length+'</strong><small>'+SOURCE_NAMES[source]+'</small></article><article class="metric-card"><span>NEW THIS SNAPSHOT</span><strong>'+newCount+'</strong><small>vs previous chart</small></article><article class="metric-card"><span>BIGGEST CLIMB</span><strong>'+(biggest&&biggest.move>0?"↑ "+biggest.move:"—")+'</strong><small>'+(biggest&&biggest.move>0?esc(biggest.track.title):"rank positions")+'</small></article><div class="metric-note"><span class="note-star">✳</span><p>'+text+'</p></div>';
 $("hero-biggest-climb").textContent=biggest&&biggest.move>0?"↑ "+biggest.move:"—";
 $("hero-climb-title").textContent=biggest&&biggest.move>0?biggest.track.title:"No new climb";
 $("weekly-note").textContent=biggest&&biggest.move>0?biggest.track.title+" is the biggest climber this snapshot. Watch how its presence changes across charts.":"No upward movement this snapshot. Compare chart coverage to find another angle.";
 $("hero-date").textContent=shortDate(data.updatedAt);$("hero-snapshots").textContent=data.snapshotCount;
}
function movementHTML(move){return move===null?'<span class="movement new">NEW</span>':move>0?'<span class="movement up">↑ '+move+'</span>':move<0?'<span class="movement down">↓ '+Math.abs(move)+'</span>':'<span class="movement flat">— 0</span>'}
function renderTable(){
 const rows=rowsForDisplay(),current=currentSnapshot();
 $("chart-title").textContent=SOURCE_NAMES[source]||"Chart";$("chart-date").textContent=current?formatDate(current.date):"No snapshots";
 $("visible-count").textContent=rows.length+(view==="tracks"?" songs":view==="artists"?" artists":" albums")+" shown";
 $("song-count").textContent=(current?.charts[source]||[]).length;
 const headers=view==="tracks"?["#","Song / Artist","Album","Movement",""]:view==="artists"?["#","Artist","Tracks on chart","Best rank","Movement"]:["#","Album","Artists","Tracks","Movement"];
 $("chart-head").innerHTML="<tr>"+headers.map((h,i)=>'<th class="'+(i===0?"rank-head":"")+'">'+esc(h)+'</th>').join("")+"</tr>";
 if(!rows.length){
  const msg=filter==="watchlist"?"Your watchlist is empty. Choose a chart row and tap ♡ to save it in this browser.":view==="albums"?"No album names are supplied for this chart yet. Try Apple Music to explore album data.":"No results match this view.";
  $("chart-rows").innerHTML='<tr><td colspan="'+headers.length+'" class="empty-chart">'+msg+'</td></tr>';return;
 }
 $("chart-rows").innerHTML=rows.map(t=>{
  const checked=selectedKey===t.key, cols=view==="tracks"
   ?'<td class="track-cell"><div class="track-title">'+esc(t.title)+'</div><div class="track-artist">'+esc(t.artist)+'</div></td><td class="album-cell">'+(t.album?esc(t.album):"—")+'</td><td>'+movementHTML(t.movement)+'</td><td class="row-arrow">›</td>'
   :view==="artists"
    ?'<td class="track-cell"><div class="track-title">'+esc(t.title)+'</div><div class="track-artist">'+t.tracks.length+' chart entr'+(t.tracks.length===1?"y":"ies")+'</div></td><td>'+t.tracks.length+'</td><td>#'+t.rank+'</td><td>'+movementHTML(t.movement)+'</td>'
    :'<td class="track-cell"><div class="track-title">'+esc(t.title)+'</div><div class="track-artist">'+esc(t.artist)+'</div></td><td class="album-cell">'+esc(t.artist)+'</td><td>'+t.tracks.length+' songs</td><td>'+movementHTML(t.movement)+'</td>';
  return '<tr tabindex="0" data-key="'+encodeURIComponent(t.key)+'" class="'+(checked?"selected":"")+'"><td class="rank-number">'+String(t.rank).padStart(2,"0")+'</td>'+cols+'</tr>';
 }).join("");
 document.querySelectorAll("#chart-rows tr[data-key]").forEach(tr=>{
  tr.addEventListener("click",()=>selectRow(decodeURIComponent(tr.dataset.key),rows));
  tr.addEventListener("keydown",event=>{if(event.key==="Enter"||event.key===" "){event.preventDefault();tr.click();}});
 });
}
function selectRow(key,rows){
 selectedKey=key;const chosen=rows.find(x=>x.key===key)||rows[0];renderTable();renderDetail(chosen);
}
function sparkline(track){
 const snaps=snapshotsForSource().slice(-12),values=snaps.map(s=>{const found=findEquivalent(s.charts[source]||[],track);return found?found.rank:null});
 const w=300,h=83,left=12,right=8,top=8,bottom=14,innerW=w-left-right,innerH=h-top-bottom;
 const y=v=>top+((v-1)/49)*innerH,x=i=>left+(snaps.length<=1?innerW/2:i*innerW/(snaps.length-1));
 let segments=[],segment=[];values.forEach((v,i)=>{if(v===null){if(segment.length)segments.push(segment);segment=[];}else segment.push([x(i),y(v)]);});if(segment.length)segments.push(segment);
 const paths=segments.map(s=>s.map((p,i)=>(i?"L":"M")+p[0].toFixed(1)+" "+p[1].toFixed(1)).join(" ")).join(" ");
 const points=values.map((v,i)=>v===null?"":'<circle class="spark-point" cx="'+x(i).toFixed(1)+'" cy="'+y(v).toFixed(1)+'" r="2.5"><title>'+esc(snaps[i].date)+': #'+v+'</title></circle>').join("");
 const labels=snaps.map((s,i)=>i===0||i===snaps.length-1?'<text class="spark-label" x="'+x(i).toFixed(1)+'" y="'+(h-1)+'" text-anchor="'+(i===0?"start":"end")+'">'+shortDate(s.date)+'</text>':"").join("");
 return '<div class="spark-wrap"><svg viewBox="0 0 '+w+' '+h+'" role="img" aria-label="Chart rank history, lower is better"><line class="spark-grid" x1="'+left+'" y1="'+y(1)+'" x2="'+(w-right)+'" y2="'+y(1)+'"/><line class="spark-grid" x1="'+left+'" y1="'+y(25)+'" x2="'+(w-right)+'" y2="'+y(25)+'"/><line class="spark-grid" x1="'+left+'" y1="'+y(50)+'" x2="'+(w-right)+'" y2="'+y(50)+'"/><path class="spark-line" d="'+paths+'"/>'+points+labels+'</svg></div>';
}
function marketFor(track,sourceName,kind){
 const rows=currentSnapshot()?.charts[sourceName]||[];
 if(kind==="tracks"){const found=findEquivalent(rows,track);return found?"#"+found.rank:"—";}
 const matching=rows.filter(r=>kind==="artists"?normalize(r.artist)===normalize(track.title):normalize(r.album)===normalize(track.title));
 return matching.length?"#"+Math.min(...matching.map(r=>r.rank))+" · "+matching.length:"—";
}
function metadataFor(track){
 if(track.kind!=="tracks")return track;
 const snapshots=[...data.snapshots].reverse();
 for(const snap of snapshots){for(const name of ["apple_music","spotify_global","spotify_us","billboard"]){
  const found=matchByName(snap.charts[name]||[],track);
  if(found&&(found.album||found.releaseDate))return {...track,album:track.album||found.album||"",releaseDate:track.releaseDate||found.releaseDate||""};
 }}
 return track;
}
function trackMarkets(track,kind){
 return '<div class="market-list">'+[['Spotify Global','spotify_global'],['Spotify US','spotify_us'],['Apple Music US','apple_music'],['Billboard US','billboard']].map(([name,s])=>'<div class="market-pill"><span>'+name+'</span><strong>'+marketFor(track,s,kind)+'</strong></div>').join("")+'</div>';
}
function entityTracks(track){
 const list=track.tracks||[];
 return '<div class="entity-list">'+list.slice(0,5).map(t=>'<div class="entity-track"><span>#'+t.rank+'</span><strong>'+esc(t.title)+'</strong><span>'+esc(t.artist)+'</span></div>').join("")+'</div>';
}
function renderDetail(track){
 if(!track){$("detail-panel").innerHTML='<div class="detail-empty">Choose a song, artist or album to explore its run.</div>';return;}
 const current=currentSnapshot(),saved=watchlist.has(track.key);
 if(track.kind==="tracks"){
  const meta=metadataFor(track),prior=previousSnapshot(),move=rankMovement(track,prior),recent=snapshotsForSource().slice(-4),appearances=recent.reduce((n,s)=>n+(findEquivalent(s.charts[source]||[],track)?1:0),0);
  const spotifyUrl=track.source.startsWith("spotify_")&&track.trackId?"https://open.spotify.com/track/"+encodeURIComponent(track.trackId):"https://open.spotify.com/search/"+encodeURIComponent(track.title+" "+track.artist);
  const appleUrl=track.source==="apple_music"&&track.trackId?"https://music.apple.com/us/song/"+encodeURIComponent(track.trackId):"https://music.apple.com/us/search?term="+encodeURIComponent(track.title+" "+track.artist);
  $("detail-panel").innerHTML='<div class="detail-top"><button class="detail-action '+(saved?"saved":"")+'" data-watch="'+encodeURIComponent(track.key)+'" aria-label="'+(saved?"Remove from":"Add to")+' watchlist">'+(saved?"♥":"♡")+'</button><div class="detail-kind">SONG FILE / #'+String(track.rank).padStart(2,"0")+' · '+esc(SOURCE_NAMES[source])+'</div><h3 class="detail-title">'+esc(track.title)+'</h3><div class="detail-artist">'+esc(track.artist)+'</div></div><div class="detail-content"><div class="detail-links"><a class="listen-link" href="'+esc(spotifyUrl)+'" target="_blank" rel="noopener">↗ Spotify</a><a class="listen-link" href="'+esc(appleUrl)+'" target="_blank" rel="noopener">↗ Apple Music</a><button class="listen-link share-link" type="button" data-share-key="'+encodeURIComponent(track.key)+'" data-share-view="tracks">↗ Share</button></div><div class="metadata-row"><div><div class="metadata-label">Album</div><div class="metadata-value">'+esc(meta.album||"Not listed by available chart sources")+'</div></div><div><div class="metadata-label">Release date</div><div class="metadata-value">'+(meta.releaseDate?formatDate(meta.releaseDate):"Not available")+'</div></div><div><div class="metadata-label">Current movement</div><div class="metadata-value">'+(move===null?"New in this snapshot":move>0?"↑ "+move+" places":move<0?"↓ "+Math.abs(move)+" places":"No rank change")+'</div></div><div><div class="metadata-label">Recent presence</div><div class="metadata-value">'+appearances+" of "+recent.length+" snapshots"+'</div></div></div><div class="detail-subhead"><h4>Chart path</h4><span>12 SNAPSHOTS · HIGHER IS BETTER</span></div>'+sparkline(track)+'<div class="detail-subhead"><h4>Where it appears</h4><span>LAST SNAPSHOT</span></div>'+trackMarkets(track,"tracks")+'</div>';
 }else{
  const kindName=track.kind==="artists"?"artist":"album",best=track.tracks?.[0];
  const url="https://open.spotify.com/search/"+encodeURIComponent((track.title+" "+(track.kind==="albums"?"album":"")).trim());
  const totalTracks=track.tracks?.length||0;
  const summary=track.kind==="artists"?track.title+" has "+totalTracks+" track"+(totalTracks===1?"":"s")+" on this chart snapshot; its best position is #"+track.rank+".":"This album has "+totalTracks+" charted track"+(totalTracks===1?"":"s")+" on the selected chart; its best position is #"+track.rank+".";
  $("detail-panel").innerHTML='<div class="detail-top"><button class="detail-action '+(saved?"saved":"")+'" data-watch="'+encodeURIComponent(track.key)+'" aria-label="'+(saved?"Remove from":"Add to")+' watchlist">'+(saved?"♥":"♡")+'</button><div class="detail-kind">'+kindName.toUpperCase()+' FILE · '+esc(SOURCE_NAMES[source])+'</div><h3 class="detail-title">'+esc(track.title)+'</h3><div class="detail-artist">'+(track.kind==="albums"?esc(track.artist):totalTracks+" tracks in chart")+'</div></div><div class="detail-content"><p class="entity-summary">'+esc(summary)+'</p><div class="detail-links"><a class="listen-link" href="'+esc(url)+'" target="_blank" rel="noopener">↗ Find on Spotify</a><button class="listen-link share-link" type="button" data-share-key="'+encodeURIComponent(track.key)+'" data-share-view="'+track.kind+'">↗ Share</button></div><div class="metadata-row"><div><div class="metadata-label">Best position</div><div class="metadata-value">#'+track.rank+'</div></div><div><div class="metadata-label">Rank movement</div><div class="metadata-value">'+(track.movement===null?"New":track.movement>0?"↑ "+track.movement:track.movement<0?"↓ "+Math.abs(track.movement):"Unchanged")+'</div></div></div><div class="detail-subhead"><h4>Chart presence</h4><span>LAST SNAPSHOT</span></div>'+trackMarkets(track,track.kind)+'<div class="detail-subhead"><h4>Tracks on the chart</h4><span>'+totalTracks+' TRACKS</span></div>'+entityTracks(track)+'</div>';
 }
 document.querySelectorAll("[data-watch]").forEach(button=>button.addEventListener("click",event=>{event.stopPropagation();toggleWatch(decodeURIComponent(button.dataset.watch));const fresh=rawRows().find(row=>row.key===selectedKey)||rowsForDisplay().find(row=>row.key===selectedKey);renderStats();renderActivity();renderTable();renderDetail(fresh);}));
 document.querySelectorAll("[data-share-key]").forEach(button=>button.addEventListener("click",event=>{event.stopPropagation();shareChartItem(decodeURIComponent(button.dataset.shareKey),button.dataset.shareView);}));
}
async function shareChartItem(key,kind){
 const item=rawRows().find(row=>row.key===key),params=new URLSearchParams({source:source,view:kind,track:key}),url=location.origin+location.pathname+"?"+params.toString()+"#explore";
 const title=item?.title||"Data Drop Friday chart signal",text=item?(item.kind==="tracks"?item.title+" by "+item.artist+" · "+SOURCE_NAMES[source]:item.title+" on "+SOURCE_NAMES[source]):"Explore this chart signal on Data Drop Friday.";
 try{if(navigator.share)await navigator.share({title:"Data Drop Friday · "+title,text,url});else{await navigator.clipboard.writeText(url);$("freshness-label").textContent="SHARE LINK COPIED";}}catch(error){if(error?.name!=="AbortError")$("freshness-label").textContent="SHARE LINK COULD NOT BE COPIED";}
}
function toggleWatch(key){
 if(watchlist.has(key))watchlist.delete(key);else watchlist.add(key);
 try{localStorage.setItem("ddf-watchlist",JSON.stringify([...watchlist]));}catch{}
 $("watch-count").textContent=watchlist.size;
}
function latestSnapshotFor(name){return [...data.snapshots].reverse().find(s=>s.charts[name]&&s.charts[name].length)||null;}
function previousFor(name,current){const snapshots=data.snapshots.filter(s=>s.charts[name]&&s.charts[name].length);const index=snapshots.findIndex(s=>s.date===current?.date);return index>0?snapshots[index-1]:null;}
function activityEntries(){
 const entries=[];
 Object.keys(SOURCE_NAMES).forEach(name=>{
  const current=latestSnapshotFor(name);if(!current)return;
  const previous=previousFor(name,current),rows=current.charts[name]||[],old=previous?.charts[name]||[];
  rows.filter(track=>!findEquivalent(old,track)).slice(0,3).forEach(track=>entries.push({type:"new",track,source:name,date:current.date,movement:null}));
  rows.map(track=>({track,movement:(findEquivalent(old,track)?.rank??track.rank)-track.rank})).filter(item=>item.movement>0).sort((x,y)=>y.movement-x.movement).slice(0,3).forEach(item=>entries.push({type:"climb",track:item.track,source:name,date:current.date,movement:item.movement}));
 });
 return entries.sort((x,y)=>(y.movement||0)-(x.movement||0)||x.track.rank-y.track.rank);
}
function renderActivity(){
 const all=activityEntries(),entries=activityFilter==="all"?all:activityFilter==="new"?all.filter(x=>x.type==="new"):activityFilter==="climbers"?all.filter(x=>x.type==="climb"):all.filter(x=>watchlist.has(x.track.key));
 const news=all.filter(x=>x.type==="new").length,climbs=all.filter(x=>x.type==="climb").length;
 $("activity-watch-count").textContent=watchlist.size;
 $("activity-summary").textContent=all.length?news+" new-entry signals and "+climbs+" upward moves across the latest available chart snapshots.":"No new entries or upward moves in the latest available snapshots.";
 if(!entries.length){$("activity-feed").innerHTML='<article class="activity-empty">'+(activityFilter==="watchlist"?"Save songs in your watchlist to follow their next chart move.":"No activity in this view yet. Check back after the next chart snapshot.")+'</article>';return;}
 $("activity-feed").innerHTML=entries.slice(0,12).map(item=>'<button class="activity-item '+(item.type==="new"?"is-new":"is-climb")+'" type="button" data-activity-source="'+item.source+'" data-activity-key="'+esc(item.track.key)+'"><span class="activity-rank">'+(item.type==="new"?"NEW":"↑ "+item.movement)+'</span><span class="activity-copy"><strong>'+esc(item.track.title)+'</strong><small>'+esc(item.track.artist)+'</small></span><span class="activity-source"><b>'+esc(SOURCE_NAMES[item.source])+'</b><small>'+shortDate(item.date)+' · #'+item.track.rank+'</small></span><span class="activity-open" aria-hidden="true">↗</span></button>').join("");
}
function render(){
 if(!data)return;
 renderStats();renderActivity();$("chart-title").textContent=SOURCE_NAMES[source]||"Chart";$("chart-date").textContent=currentSnapshot()?formatDate(currentSnapshot().date):"No snapshots";
 const rows=rowsForDisplay(),chosen=rows.find(x=>x.key===selectedKey)||rows[0];
 selectedKey=chosen?.key||null;renderTable();renderDetail(chosen);
 $("freshness-label").textContent="SNAPSHOT · "+shortDate(data.updatedAt).toUpperCase();$("watch-count").textContent=watchlist.size;
}
function applySharedView(){
 const params=new URLSearchParams(location.search),requestedSource=params.get("source"),requestedView=params.get("view"),requestedKey=params.get("track");
 if(requestedSource&&SOURCE_NAMES[requestedSource]){source=requestedSource;$("chart-select").value=source;}
 if(["tracks","artists","albums"].includes(requestedView)){view=requestedView;document.querySelectorAll(".entity-tab").forEach(button=>button.classList.toggle("active",button.dataset.view===view));}
 if(requestedKey)selectedKey=requestedKey;
}
async function refreshArchive(initial=false){
 const button=$("refresh-data"),before=data?.generatedAt+"|"+data?.updatedAt+"|"+data?.snapshotCount;
 if(button)button.disabled=true;
 if(button&&!initial)button.innerHTML='<span aria-hidden="true">↻</span> Checking…';
 try{
  const response=await fetch("data.json?check="+Date.now(),{cache:"no-store"});if(!response.ok)throw new Error("chart data unavailable");
  const next=await response.json(),after=next.generatedAt+"|"+next.updatedAt+"|"+next.snapshotCount,changed=!!data&&before!==after;
  data=next;if(initial)applySharedView();render();
  if(!initial){$("freshness-label").textContent=changed?"NEW DROP · "+shortDate(data.updatedAt).toUpperCase():"CHECKED · "+new Date().toLocaleTimeString([],{hour:"numeric",minute:"2-digit"});if(button)button.innerHTML=changed?'<span aria-hidden="true">✓</span> New drop found':'<span aria-hidden="true">✓</span> Archive is current';}
 }catch(error){
  if(initial){$("freshness-label").textContent="DATA UNAVAILABLE";$("chart-rows").innerHTML='<tr><td colspan="5" class="empty-chart">The chart archive could not be loaded. Try refreshing shortly.</td></tr>';$("activity-feed").innerHTML='<article class="activity-empty">The chart archive could not be loaded. Try again shortly.</article>';}
  else{$("freshness-label").textContent="CHECK FAILED · SHOWING SAVED ARCHIVE";if(button)button.innerHTML='<span aria-hidden="true">↻</span> Try again';}
 }finally{if(button)button.disabled=false;}
}
async function start(){
 await refreshArchive(true);
 window.setInterval(()=>{if(!document.hidden)refreshArchive(false);},15*60*1000);
 document.addEventListener("visibilitychange",()=>{if(!document.hidden)refreshArchive(false);});
}
$("chart-select").addEventListener("change",event=>{source=event.target.value;selectedKey=null;render();});
$("refresh-data").addEventListener("click",()=>refreshArchive(false));
document.querySelectorAll(".activity-filter").forEach(button=>button.addEventListener("click",()=>{document.querySelector(".activity-filter.active")?.classList.remove("active");button.classList.add("active");activityFilter=button.dataset.activityFilter;renderActivity();}));
document.addEventListener("click",event=>{const item=event.target.closest("[data-activity-source]");if(!item)return;source=item.dataset.activitySource;view="tracks";filter="all";$("chart-select").value=source;document.querySelectorAll(".entity-tab").forEach(button=>button.classList.toggle("active",button.dataset.view==="tracks"));document.querySelectorAll(".filter-button").forEach(button=>button.classList.toggle("active",button.dataset.filter==="all"));selectedKey=item.dataset.activityKey;render();document.getElementById("explore").scrollIntoView({behavior:reduceMotion?"auto":"smooth"});});
$("search-input").addEventListener("input",event=>{query=event.target.value;render();});
document.querySelectorAll(".filter-button").forEach(button=>button.addEventListener("click",()=>{document.querySelector(".filter-button.active")?.classList.remove("active");button.classList.add("active");filter=button.dataset.filter;render();}));
document.querySelectorAll(".entity-tab").forEach(button=>button.addEventListener("click",()=>{document.querySelector(".entity-tab.active")?.classList.remove("active");button.classList.add("active");view=button.dataset.view;filter="all";document.querySelectorAll(".filter-button").forEach(x=>x.classList.toggle("active",x.dataset.filter==="all"));selectedKey=null;render();}));
$("search-input").addEventListener("keydown",event=>{if(event.key==="Escape"){event.target.value="";query="";render();}});
document.addEventListener("keydown",event=>{if(event.key==="/"&&document.activeElement!==$("search-input")){event.preventDefault();$("search-input").focus();}});
const stage=$("hero-stage"),reduceMotion=window.matchMedia("(prefers-reduced-motion: reduce)").matches;
if(stage&&!reduceMotion){stage.addEventListener("pointermove",event=>{const box=stage.getBoundingClientRect(),x=(event.clientX-box.left)/box.width-.5,y=(event.clientY-box.top)/box.height-.5;stage.style.setProperty("--tilt-x",(y*-9)+"deg");stage.style.setProperty("--tilt-y",(x*12-8)+"deg");});stage.addEventListener("pointerleave",()=>{stage.style.setProperty("--tilt-x","0deg");stage.style.setProperty("--tilt-y","-8deg");});}
if("IntersectionObserver" in window){
 const observer=new IntersectionObserver(entries=>entries.forEach(entry=>{if(entry.isIntersecting){entry.target.classList.add("visible");observer.unobserve(entry.target);}}),{threshold:.12});
 document.querySelectorAll(".reveal").forEach(el=>observer.observe(el));
}else{
 document.querySelectorAll(".reveal").forEach(el=>el.classList.add("visible"));
}
start();
