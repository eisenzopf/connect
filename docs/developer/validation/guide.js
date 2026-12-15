/* Shared offline renderer. Every link contains the destination chapter and stable item code. */
'use strict';
const byId = validationItems;
const {chapter, root} = document.body.dataset;
const $ = id => document.getElementById(id);
const esc = value => String(value).replaceAll('&','&amp;').replaceAll('<','&lt;')
    .replaceAll('>','&gt;').replaceAll('"','&quot;').replaceAll("'",'&#39;');
const ids = Object.keys(byId);
const href = code => (chapter===byId[code].page ? '' : root+'validation/'+byId[code].page+'.html')+'#'+code;
const chip = code => '<a class="chip" href="'+href(code)+'"><code>'+esc(code)+'</code>'+esc(byId[code].title.slice(0,98))+'</a>';
const chips = list => '<div class="links">'+list.map(chip).join('')+'</div>';
const group = (title,list) => !list.length ? '' : '<h3>'+esc(title)+' · '+list.length+'</h3>'+chips(list.slice(0,12))+
    (list.length>12 ? '<details><summary>Show '+(list.length-12)+' more</summary>'+chips(list.slice(12))+'</details>' : '');
const base = root+'../..';
function fileLink(ref) {
    const line = ref.replace(/:(\d+)$/,'#L$1');
    return '<a class="source" href="'+esc(base+'/'+line)+'">'+esc(ref)+'</a>';
}
const all = (ids, label) => [...new Set(ids.flatMap(k=>byId[k].links[label] || []))];
function methodContext(methods) {
    const actions = all(methods,'VoIP 3 action');
    const support = all(methods,'Supports action');
    return group('VoIP 3 nouns',all([...actions,...support],'Noun'))+group('Model actions via SDK',actions)+
        group('Supporting actions',support)+group('UCTP commands via SDK',all(methods,'UCTP command'))+
        group('Primary transactions',all(methods,'Primary transaction'));
}
function trace(code) {
    const item = byId[code];
    const bindings = ['Managed wrapper','Rust SDK','SDK variant'];
    const isFunction = item.kind.endsWith(' function');
    const isBinding = bindings.includes(item.kind);
    if (!isFunction && !isBinding && !item.kind.startsWith('Call · ')) return '';
    const steps = Object.entries(item.links).filter(([k])=>k.startsWith('Call · ')).flatMap(([,v])=>v);
    const methods = [...new Set([...all([code],'SDK method'),...all([code,...steps],'SDK route')])];
    // Follow explicit binding edges only. A common transaction is not an SDK route.
    const bridges = isBinding ? [code] : bindings.flatMap(label=>
        all([code],label).filter(k=>byId[k].kind===label && byId[k].links['Source function']?.includes(code)));
    const scopes = all(bridges,'SDK scope').filter(k=>byId[k].kind==='SDK method');
    const paths = bridges.map(k=>{
        const targets = all([k],'SDK scope').filter(id=>scopes.includes(id));
        const next = targets.length ? targets : all([k],'Transaction scope');
        if (!next.length) return '';
        const label = targets.length ? 'SDK scope' : 'Transaction scope';
        return '<li><span>'+esc(byId[k].kind)+'</span>'+chip(k)+'<span>→ '+label+'</span>'+next.map(chip).join('')+'</li>';
    }).join('');
    const related = scopes.filter(k=>!methods.includes(k));
    const direct = methods.length ? group('SDK methods via implementation or call route',methods)+methodContext(methods) : '';
    const indirect = paths ? '<h3>Related scopes</h3><p>These links describe the scope of a binding. They do not establish a direct call.</p>'+
        '<ul class="paths">'+paths+'</ul>'+methodContext(related) : '';
    return '<div class="trace">'+(direct+indirect || '<p>No direct shared SDK route recorded. Review the linked scope and caller evidence below.</p>')+'</div>';
}
function show(code) {
    const item=byId[code];
    if(!Object.hasOwn(byId,code)) {
        $('detail').innerHTML='<h2>Item unavailable</h2><p>Check the item code or select a search result.</p>';
        return;
    }
    const {source,original,kind,note,status,links,sites}=item;
    const fromMaster = original ? '<a href="'+root+'connect-contract-master.html#item='+encodeURIComponent(original)+'">Review '+esc(original)+'</a>' : '';
    const actions = kind==='SDK method' ? '<a href="'+root+'connect-contract-master.html#route='+encodeURIComponent(original.slice(4))+'">Walk the SDK route in order</a>' :
        kind==='Transaction' ? '<a href="'+root+'connect-contract-master.html#review='+encodeURIComponent(original.slice(3))+'">Review stages and costs</a>' : '';
    const targets = kind==='Transaction' ? [code] : (links['Primary transaction'] || links['Transaction'] || links['Reviewed transactions'] || []);
    const plans = targets.filter(id=>byId[id]?.kind==='Transaction').map(id=>
        '<a href="'+root+'connect-runtime-edit-plan.html#'+id+'">Edit plan for '+id+'</a>');
    const badge = status ? '<span class="badge '+(/Open|Unbound|Conflict|Partial|Failed|Unrun/.test(status)?'attention':'')+'">'+esc(status)+'</span>' : '';
    const sitesHtml = sites ? '<h3>Reviewed source positions</h3>'+Object.entries(sites).map(([n,calls])=>
        '<div>'+fileLink(source.split(':')[0]+':'+n)+(calls.length?' · '+esc(calls.join('(), ')+'()'):'')+'</div>').join('')+
        '<small>Names shown at a call site come from source syntax. Dynamic dispatch requires a runtime trace.</small>' : '';
    const priority = ['Noun','VoIP 3 actions','VoIP 3 action','Supports action','UCTP command','UCTP','SDK implementation',
        'Lower-level command','SDK method','SDK route','Primary transaction','Source function','Reviewed rules','Journal paths',
        'Change reviews','Regression references','Runtime obligations','Transaction scope','Test cases','Governing documents','Requirements'];
    const groups = [...new Set([...priority,...Object.keys(links)])].filter(k=>links[k]);
    $('detail').innerHTML='<div class="meta"><a href="'+href(code)+'"><code>'+esc(code)+'</code></a>'+esc(kind)+badge+'</div>'+
        '<h2>'+esc(item.title)+'</h2><div>'+fileLink(source)+'</div><p>'+[fromMaster,actions,...plans].filter(Boolean).join(' · ')+'</p>'+
        (note?'<p>'+esc(note)+'</p>':'')+trace(code)+sitesHtml+groups.map(key=>group(key,links[key])).join('');
}
const chapters = [...document.querySelectorAll('nav a')].slice(1);
const pages = chapters.map(a=>[a.getAttribute('href').split('/').pop().split('.')[0],a.textContent]);
const priorities = {model:'VoIP 3 noun',sdk:'SDK method',storage:'Transaction',proof:'Gap',contracts:'Contract file',
                     rules:'YAML v3',wire:'Wire',code:'Rust function',home:'Action'};
const words = Object.fromEntries(ids.map(k=>{
    const v=byId[k];
    return [k,[k,v.title,v.kind,v.status,v.original,v.source,v.note,...Object.values(v.sites||{}).flat()].join(' ').toLowerCase()];
}));
const option = (id,text) => '<option value="'+esc(id)+'">'+esc(text)+'</option>';
const form = document.querySelector('form');
const aside = document.querySelector('aside');
const q = $('q'), page = $('page'), kind = $('kind'), detail = $('detail');
const results = $('results'), more = $('more');
aside.setAttribute('aria-label','Matching validation items');
q.setAttribute('aria-controls','results');
q.setAttribute('enterkeyhint','go');
// Only the short count should be announced while typing. Focus the article on activation.
detail.removeAttribute('aria-live');
detail.setAttribute('aria-labelledby','item-heading');
page.innerHTML=option('','All chapters')+pages.map(([k,t])=>option(k,t)).join('');
function kinds(previous='') {
    const types=[...new Set(ids.filter(k=>!page.value||byId[k].page===page.value).map(k=>byId[k].kind))];
    kind.innerHTML=option('','All types')+types.sort().map(k=>option(k,k)).join('');
    if(types.includes(previous)) kind.value=previous;
}
let matches=[], limit=0, selected;
function extend(to) {
    const start=limit;
    limit=Math.min(to,matches.length);
    results.insertAdjacentHTML('beforeend',matches.slice(start,limit).map(k=>{
        const r=byId[k];
        return '<a href="'+href(k)+'"><small><code>'+esc(k)+'</code> '+esc(r.kind)+
            (r.status?' · '+esc(r.status):'')+'</small>'+esc(r.title)+'</a>';
    }).join(''));
    more.hidden=limit===matches.length;
}
function select(code, focus=false) {
    const index=matches.indexOf(code);
    if(index>=limit) extend(index+1);
    results.querySelector('[aria-current]')?.removeAttribute('aria-current');
    const current=results.children[index];
    if(current) {
        current.setAttribute('aria-current','true');
        const a=current.getBoundingClientRect(), b=aside.getBoundingClientRect();
        if(a.top<b.top || a.bottom>b.bottom) aside.scrollTop+=a.top-b.top;
    }
    if(!code) {
        detail.innerHTML='<h2>No matching items</h2><p>Try fewer words, choose All chapters or reset the filters.</p>';
    } else if(code!==selected) {
        show(code);
    }
    selected=code;
    detail.querySelector('h2').id='item-heading';
    if(focus) {
        detail.focus({preventScroll:true});
        const top=detail.getBoundingClientRect().top;
        if(top<0 || top>innerHeight-120 || matchMedia('(max-width: 780px)').matches)
            detail.scrollIntoView({block:'start'});
    }
}
function clearHash() {
    if(location.hash) {
        const url=new URL(location.href);
        url.hash='';
        history.replaceState(history.state,'',url);
    }
}
function requested() {
    const key=location.hash.slice(1);
    return key && key!=='content' ? key : undefined;
}
function search(initial) {
    const query=q.value.trim().toLowerCase(), terms=query.split(/\s+/);
    const section=page.value, type=kind.value, preferred=priorities[section || 'home'];
    matches=ids.filter(k=>(!section||section===byId[k].page) && (!type||type===byId[k].kind) &&
        terms.every(t=>words[k].includes(t)));
    const rank=k=> k===initial?-10:k.toLowerCase()===query?-9:
        (query && byId[k].title.toLowerCase().includes(query))?-8:
        byId[k].kind===preferred?(byId[k].status.startsWith('P1')?-3:-2):0;
    matches.sort((a,b)=>rank(a)-rank(b));
    const key=requested();
    if(!initial && key && !matches.includes(key)) clearHash();
    const active=initial || requested();
    results.replaceChildren();
    limit=0;
    extend(45);
    aside.scrollTop=0;
    $('count').textContent=matches.length.toLocaleString('en-US')+(matches.length===1?' matching item':' matching items')+
        ' · '+ids.length.toLocaleString('en-US')+' in the index';
    select(active || matches[0]);
}
function defaults(initial) {
    q.value='';
    page.value=chapter==='home'?'':chapter;
    kinds();
    search(initial);
}
function navigate() {
    if(location.hash==='#content') return;
    const key=requested();
    select(key || matches[0],Boolean(key));
}
q.oninput=()=>search();
page.onchange=()=>{kinds(kind.value);search();};
kind.onchange=()=>search();
more.innerHTML='<button type="button" aria-controls="results">Show more</button>';
more.querySelector('button').onclick=()=>{
    const first=limit;
    extend(limit+60);
    results.children[first]?.focus();
};
form.onsubmit=e=>{
    e.preventDefault();
    const code=matches.includes(selected)?selected:matches[0];
    if(!code) return;
    if(requested()===code) select(code,true);
    else location.href=href(code);
};
form.onreset=e=>{
    e.preventDefault();
    clearHash();
    defaults();
    q.focus();
};
results.addEventListener('click',e=>{
    const link=e.target.closest('a');
    if(link && link.hash===location.hash && !e.ctrlKey && !e.metaKey && !e.shiftKey && !e.altKey) {
        e.preventDefault();
        select(selected,true);
    }
});
window.addEventListener('hashchange',navigate);
if(chapter==='home'){
    $('example').hidden=false;
    const invite=byId['SDK-007'].links;
    $('walk').innerHTML=['NOUN-003','VOIP-007',...invite['UCTP command'],'SDK-007',...invite['Primary transaction']].map(chip).join(' → ')+
        chips(invite['SDK implementation']);
}
defaults(requested());
if(requested()) navigate();
