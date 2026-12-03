// Internal binding only; no public route. Separate season records, bounded chunks.
const TTL = 3600000;
const MAX_BODY = 16 * 1024 * 1024;
const PAGE_BYTES = 2 * 1024 * 1024;
const MAX_PARTS = 700;
const READ_BUDGET = 700;
const CLEANUP_BUDGET = 700;
const MUTATION_BUDGET = 1400;
const MAX_INDEX_RECORDS = 1000;
const MIGRATION_UNITS = 24 * 1024 * 1024;
// Count a conservative lower bound on serialized size without allocating a JSON string.
// Storage values are structured data; stop early for oversized legacy strings.
function exceedsLegacyLimit(value) {
  // Depth-first iterator frames avoid allocating a million-entry work stack.
  function* children(v) {
    for (const k in v) if (Object.hasOwn(v,k)) yield [k,v[k]];
  }
  const frames = []; let units = 0, visited = 0, v = value;
  while (true) {
    if (++visited > 1000000) return true;
    if (typeof v === 'string') units += v.length;
    else if (v && typeof v === 'object') {
      if (frames.length >= 128) return true;
      frames.push({iterator:children(v), array:Array.isArray(v)});
    } else units++;
    if (units > MAX_BODY) return true;
    let found = false;
    while (frames.length) {
      const frame = frames[frames.length-1];
      const next = frame.iterator.next();
      if (next.done) { frames.pop(); continue; }
      const [k,child] = next.value;
      units += frame.array ? 0 : k.length+1;
      if (units > MAX_BODY) return true;
      v = child; found = true; break;
    }
    if (!found) break;
  }
  return false;
}
const CHUNK = 24000; // UTF-16 units: at most 96 KB UTF-8 per chunk.
const fresh = (e, now) => Array.isArray(e) && Number.isSafeInteger(e[0]) && e[0]>=0 && Number.isFinite(e[2]) && e[2]<=now && now-e[2]<TTL;
const validParts = n => Number.isSafeInteger(n) && n >= 1 && n <= MAX_PARTS;
function partCount(e) { return validParts(e.parts) ? e.parts : MAX_PARTS; }
async function removeParts(tx, e) {
  if (!Number.isSafeInteger(e.n) || e.n < 0) return;
  const count = partCount(e);
  for (let i=0; i<count; i++) await tx.delete(`season:${e.n}:${i}`);
}
// Fail closed on ambiguous index identity; never overwrite an unreadable index.
async function loadIndex(tx) {
  const index = await tx.get('index-v2');
  if (index === undefined) return {cursor:0,seasons:[]};
  if (!index || !Number.isSafeInteger(index.cursor) || index.cursor < 0 || !Array.isArray(index.seasons) || index.seasons.length > MAX_INDEX_RECORDS) throw new Error('invalid index');
  const seen = new Set();
  for (const e of index.seasons) {
    if (!e || !Number.isSafeInteger(e.n) || e.n < 0 || seen.has(e.n)) throw new Error('invalid index identity');
    seen.add(e.n);
  }
  return index;
}
// Shared lexical guard for incoming and persisted JSON.
function structuralGuard(maxDepth) {
  let depth=0, separators=0, quoted=false, escaped=false;
  return text => {
          for (const c of text) {
            if (quoted) {
              if (escaped) escaped=false;
              else if (c === "\\") escaped=true;
              else if (c === '"') quoted=false;
            } else if (c === '"') quoted=true;
            else if (c === '{' || c === '[') { if (++depth > maxDepth) return false; }
            else if (c === '}' || c === ']') { if (--depth < 0) return false; }
            else if (c === ',' || c === ':') { if (++separators > 1000000) return false; }
          }
          return true;
        };
}
export class MetadataSeasonStore {
  constructor(ctx) { this.storage = ctx.storage; this.activeRequests = 0; }
  async fetch(request) {
    // Bound concurrent body parsing and queued transactions per object.
    if (this.activeRequests >= 4) {
      try { await request.body?.cancel(); } catch {}
      return new Response(null,{status:503,headers:{"Retry-After":"1"}});
    }
    this.activeRequests++;
    try { return await this.handleRequest(request); }
    finally { this.activeRequests--; }
  }
  async scheduleCleanup(tx, records) {
    if (typeof tx.setAlarm !== 'function') return;
    if (records.size) {
      let next = Infinity;
      for (const e of records.values()) next = Math.min(next, fresh([e.n,null,e.time],Date.now()) ? e.time+TTL : 0);
      await tx.setAlarm(Math.max(Date.now()+1,next));
    }
    else await tx.deleteAlarm();
  }
  async alarm() {
    await this.storage.transaction(async tx => {
      const index = await loadIndex(tx);
      const records = new Map(index.seasons.map(e=>[e.n,e]));
      const now = Date.now();
      let remaining = CLEANUP_BUDGET;
      for (const e of records.values()) if (!fresh([e.n,null,e.time],now)) {
        if (partCount(e)>remaining) continue;
        remaining -= partCount(e);
        await removeParts(tx,e);
        records.delete(e.n);
      }
      await tx.put('index-v2',{cursor:index.cursor,seasons:[...records.values()]});
      await this.scheduleCleanup(tx,records);
    });
  }
  async handleRequest(request) {
    const now = Date.now();
    if (!['GET','PUT'].includes(request.method)) return new Response(null,{status:405});
    const url = new URL(request.url);
    if (url.pathname !== "/state") return new Response(null,{status:404});
    const paged = url.searchParams.has("after");
    const after = Number(url.searchParams.get("after"));
    if (paged && (url.searchParams.getAll("after").length !== 1 || !/^(?:-1|0|[1-9][0-9]*)$/.test(url.searchParams.get("after")) || !Number.isSafeInteger(after) || after < -1)) return new Response(null,{status:400});
    let incoming;
    if (request.method === 'PUT') {
      if (Number(request.headers.get("Content-Length")) > MAX_BODY) {
        try { await request.body?.cancel(); } catch {}
        return new Response(null,{status:413});
      }
      try {
        const reader = request.body?.getReader();
        if (!reader) return new Response(null,{status:400});
        const decoder = new TextDecoder("utf-8", {fatal:true}); let bytes=0, pending="", reads=0; const parts=[];
        const inspect = structuralGuard(131);
        try {
        while(true) { const {done,value}=await reader.read(); if(done) break; if(++reads>262144) { await reader.cancel(); return new Response(null,{status:413}); } bytes+=value.byteLength; if(bytes>MAX_BODY) { await reader.cancel(); return new Response(null,{status:413}); } const text=decoder.decode(value,{stream:true}); if(!inspect(text)) { await reader.cancel(); return new Response(null,{status:413}); } pending+=text; if(pending.length>=65536) { parts.push(pending); pending=""; } }
        parts.push(pending+decoder.decode()); incoming=JSON.parse(parts.join(""));
        } catch(error) { try { await reader.cancel(); } catch {} throw error; } finally { reader.releaseLock(); }
      } catch { return new Response(null,{status:400}); }
      if (!Array.isArray(incoming?.entries) || !Number.isSafeInteger(incoming.cursor) || incoming.cursor<0 || incoming.entries.length>1000 || incoming.entries.some(e => !Array.isArray(e) || e.length !== 3 || !Number.isSafeInteger(e[0]) || e[0]<0 || !e[1] || typeof e[1] !== "object" || Array.isArray(e[1]) || !Number.isFinite(e[2]))) return new Response(null,{status:400});
    }
    let result;
    try { result = await this.storage.transaction(async tx => {
      const index = await loadIndex(tx);
      const records = new Map(index.seasons.map(e=>[e.n,e]));
      let dirty = false;
      const remove = async e => { await removeParts(tx,e); };
      // Preflight the entire update before mutating storage. Deduplicate by newest timestamp.
      const legacy = await tx.get('state');
      const pending = new Map();
      const newest = new Map();
      for (const e of incoming?.entries || []) {
        if (!fresh(e,now)) continue;
        if (!newest.has(e[0]) || newest.get(e[0])[2] < e[2]) newest.set(e[0],e);
      }
      for (const e of newest.values()) {
        if (!fresh(e,now) || (fresh([e[0],null,records.get(e[0])?.time],now) && records.get(e[0]).time>=e[2])) continue;
        if (!e[1] || typeof e[1] !== 'object' || Array.isArray(e[1])) continue;
        if ((pending.get(e[0])?.time ?? -1)>=e[2]) continue;
        if (exceedsLegacyLimit(e[1])) return {oversized:true};
        let data;
        try { data=JSON.stringify(e[1]); } catch { return {invalid:true}; }
        const parts=Math.ceil(data.length/CHUNK);
        if (!validParts(parts) || data.length>MAX_BODY) return {oversized:true};
        pending.set(e[0],{n:e[0],time:e[2],parts,data});
      }
      let cost=0;
      for (const e of pending.values()) {
        const old=records.get(e.n);
        cost+=e.parts+(old ? partCount(old) : 0);
      }
      if (cost>MUTATION_BUDGET) return {rejected:true};
      // Reclaim expired slots before checking capacity; otherwise a full expired index rejects every update.
      let cleanupLeft=Math.min(CLEANUP_BUDGET,MUTATION_BUDGET-cost);
      const reclaim=[];
      for (const e of records.values()) if (!pending.has(e.n) && !fresh([e.n,null,e.time],now)) {
        if (partCount(e)>cleanupLeft) continue;
        cleanupLeft-=partCount(e); reclaim.push(e);
      }
      if (records.size-reclaim.length + [...pending.keys()].filter(n=>!records.has(n)).length > MAX_INDEX_RECORDS) {
        // Reclaim independently of the rejected update so repeated requests can make progress.
        for (const e of reclaim) { await remove(e); records.delete(e.n); }
        if (reclaim.length) {
          await tx.put('index-v2',{cursor:index.cursor,seasons:[...records.values()]});
          await this.scheduleCleanup(tx,records);
        }
        return {rejected:true};
      }
      for (const e of reclaim) { await remove(e); records.delete(e.n); dirty=true; }
      const reclaimedCost=reclaim.reduce((sum,e)=>sum+partCount(e),0);
      cost+=reclaimedCost;
      let newRecords = records.size + [...pending.keys()].filter(n=>!records.has(n)).length;
      // Migrate only records that fit the remaining transaction budget. Keep the
      // original legacy value intact until every eligible record is superseded.
      let retainedUnits = [...pending.values()].reduce((sum,e)=>sum+e.data.length,0);
      let migrationPending = false;
      let legacyOversized = false;
      for (const e of Array.isArray(legacy?.entries) ? legacy.entries : []) {
        if (!fresh(e,now) || !e[1] || typeof e[1] !== 'object' || Array.isArray(e[1])) continue;
        if (Math.max(fresh([e[0],null,records.get(e[0])?.time],now) ? records.get(e[0]).time : -1,pending.get(e[0])?.time ?? -1)>=e[2]) continue;
        if (exceedsLegacyLimit(e[1])) { legacyOversized=true; continue; }
        let data;
        try { data=JSON.stringify(e[1]); } catch { legacyOversized=true; continue; }
        const parts=Math.ceil(data.length/CHUNK);
        if (!validParts(parts) || data.length>MAX_BODY) { legacyOversized=true; continue; }
        const prior=pending.get(e[0]);
        const delta=parts-(prior?.parts ?? 0)+(prior ? 0 : (records.has(e[0]) ? partCount(records.get(e[0])) : 0));
        const unitDelta = data.length - (prior?.data.length ?? 0);
        if (!prior && !records.has(e[0]) && newRecords >= MAX_INDEX_RECORDS) { legacyOversized=true; continue; }
        if (cost+delta>MUTATION_BUDGET || retainedUnits+unitDelta>MIGRATION_UNITS) { migrationPending=true; continue; }
        if (!prior && !records.has(e[0])) newRecords++;
        retainedUnits += unitDelta;
        cost+=delta;
        pending.set(e[0],{n:e[0],time:e[2],parts,data});
      }
      let remaining=Math.min(CLEANUP_BUDGET-reclaimedCost,MUTATION_BUDGET-cost);
      for(const e of records.values()) if (!pending.has(e.n) && !fresh([e.n,null,e.time],now)) {
        if (partCount(e)>remaining) continue;
        remaining-=partCount(e);
        await remove(e); records.delete(e.n); dirty=true;
      }
      for(const e of pending.values()) {
        const old=records.get(e.n); if(old) await remove(old);
        for(let i=0;i<e.parts;i++) await tx.put(`season:${e.n}:${i}`,e.data.slice(i*CHUNK,(i+1)*CHUNK));
        records.set(e.n,{n:e.n,time:e.time,parts:e.parts}); dirty=true;
      }
      const legacyCursor = Number.isSafeInteger(legacy?.cursor) && legacy.cursor >= 0 ? legacy.cursor : index.cursor;
      const cursor = incoming?.cursor ?? (index.seasons.length ? index.cursor : legacyCursor);
      if (dirty || legacy || cursor !== index.cursor) await tx.put('index-v2',{cursor,seasons:[...records.values()]});
      if(legacy && !migrationPending && !legacyOversized) await tx.delete('state');
      if (dirty || legacy || incoming) await this.scheduleCleanup(tx,records); 
      if(incoming) return null;
      if(migrationPending) return {migrationPending:true};
      const entries=[]; let size=0, next=null, examined=0, last=after, reads=0;
      const candidates=[...records.values()].sort((a,b)=>a.n-b.n).filter(e=>fresh([e.n,null,e.time],now) && (!paged || e.n>after));
      for(const e of candidates) {
        if(examined>=40 || (validParts(e.parts) && entries.length && size+e.parts*CHUNK*4>PAGE_BYTES)) { next=last; break; }
        if (validParts(e.parts) && reads + e.parts > READ_BUDGET) { next=last; break; }
        examined++; last=e.n;
        try {
          if (!Number.isSafeInteger(e.parts) || e.parts < 1 || e.parts > MAX_PARTS) continue;
          const chunks=[]; let units=0;
          const inspect = structuralGuard(128);
          for(let i=0;i<e.parts;i++) {
            reads++;
            let chunk;
            try { chunk=await tx.get(`season:${e.n}:${i}`); } catch { return {readUnavailable:true}; }
            if(typeof chunk !== 'string' || chunk.length > CHUNK) throw new Error('invalid season chunk');
            units += chunk.length;
            if (units > MAX_BODY) throw new Error('season exceeds size limit');
            if (!inspect(chunk)) throw new Error("excessive stored JSON complexity");
            chunks.push(chunk);
          }
          const joined=chunks.join('');
          const decoded = JSON.parse(joined);
          if (!decoded || typeof decoded !== "object" || Array.isArray(decoded)) continue;
          entries.push([e.n,decoded,e.time]); size+=joined.length*4;
        } catch (error) {
          // Do not delete on transient storage errors; omit unreadable records.
          continue;
        }
      }
      // Legacy callers must not mistake a truncated response for a complete state.
      if (!paged && next !== null) return {paginationRequired:true};
      return {cursor,entries,...(paged ? {next} : {})};
    }); } catch { return new Response(null,{status:503,headers:{"Retry-After":"1"}}); }
    if (result?.oversized) return new Response(null,{status:413});
    if (result?.invalid) return new Response(null,{status:400});
    if (result?.readUnavailable) return new Response(null,{status:503,headers:{"Retry-After":"1"}});
    if (result?.migrationPending) return new Response(null,{status:503,headers:{"Retry-After":"1"}});
    if (result?.paginationRequired) return new Response(null,{status:409,headers:{"X-Metadata-Pagination":"required"}});
    if (result?.rejected) return new Response(null,{status:503,headers:{"Retry-After":"1"}});
    return incoming ? new Response(null,{status:204}) : Response.json(result);
  }
}
