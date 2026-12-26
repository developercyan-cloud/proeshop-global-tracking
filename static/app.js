const form=document.getElementById('lookup');
const input=document.getElementById('q');
const result=document.getElementById('result');

const esc=value=>String(value??'').replace(/[&<>"']/g,char=>({
  '&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'
}[char]));
const formatDate=value=>{
  if(!value)return 'No disponible';
  const date=new Date(value);
  return Number.isNaN(date.getTime())?esc(value):new Intl.DateTimeFormat('es-CO',{
    dateStyle:'medium',timeStyle:'short'
  }).format(date);
};
const locationLabel=value=>[value?.city,value?.country].filter(Boolean).map(esc).join(', ')||'Por confirmar';
const validCoordinates=point=>{
  if(!point)return null;
  const latitude=Number(point.latitude),longitude=Number(point.longitude);
  return Number.isFinite(latitude)&&Number.isFinite(longitude)&&latitude>=-90&&latitude<=90&&longitude>=-180&&longitude<=180
    ?{latitude,longitude}:null;
};
const mapMarkup=point=>{
  const coordinates=validCoordinates(point);
  if(!coordinates)return '';
  const {latitude,longitude}=coordinates;
  const delta=.01;
  const bbox=[longitude-delta,latitude-delta,longitude+delta,latitude+delta].join(',');
  const mapUrl='https://www.openstreetmap.org/export/embed.html?bbox='+encodeURIComponent(bbox)+'&layer=mapnik&marker='+latitude+','+longitude;
  const externalUrl='https://www.openstreetmap.org/?mlat='+latitude+'&mlon='+longitude+'#map=15/'+latitude+'/'+longitude;
  return '<section class="map-section"><h3>Ubicación del envío</h3><iframe title="Mapa de ubicación del envío" loading="lazy" referrerpolicy="no-referrer" src="'+esc(mapUrl)+'"></iframe><a href="'+esc(externalUrl)+'" target="_blank" rel="noopener noreferrer">Abrir mapa ↗</a></section>';
};
const proofMarkup=value=>{
  const proof=String(value||'').trim();
  if(!proof)return '';
  const safe=(proof.startsWith('/')&&!proof.startsWith('//'))||/^https?:\/\//i.test(proof);
  return safe?'<p class="proof"><a href="'+esc(proof)+'" target="_blank" rel="noopener noreferrer">Ver comprobante de entrega ↗</a></p>':'';
};

async function search(query){
  const q=String(query||'').trim();
  if(!q)return;
  result.classList.remove('hidden');
  result.setAttribute('aria-busy','true');
  result.innerHTML='<div class="result-card loading">Consultando envío…</div>';
  try{
    const response=await fetch('/api/tracking/lookup?q='+encodeURIComponent(q),{
      headers:{'Accept':'application/json'}
    });
    const data=await response.json().catch(()=>({}));
    if(!response.ok)throw Error(data.detail||'No se encontró información de seguimiento.');
    const events=Array.isArray(data.events)?data.events:[];
    const mapPoint=events.slice().reverse().find(event=>validCoordinates(event.coordinates))?.coordinates||data.coordinates;
    const pkg=data.package_details||{};
    const packageRows=[
      ['Descripción del producto',pkg.product_description,''],
      ['Valor declarado',pkg.declared_value_usd,'USD'],
      ['Peso físico',pkg.weight_kg,'kg'],
      ['Tipo de envío',pkg.shipping_type,''],
      ['Peso volumétrico',pkg.volumetric_weight_kg,'kg'],
      ['Largo',pkg.length_cm,'cm'],
      ['Ancho',pkg.width_cm,'cm'],
      ['Alto',pkg.height_cm,'cm'],
      ['Cantidad de paquetes',pkg.package_count,'']
    ];
    const hasPackageDetails=packageRows.some(([,value])=>
      value!==null&&value!==undefined&&String(value).trim()!==''
    );
    const packageDetailsMarkup=
      '<section class="package-details">'+
      '<button type="button" class="more-details-button" aria-expanded="false" aria-controls="package-details-content">Ver más <span>＋</span></button>'+
      '<div id="package-details-content" class="package-details-content hidden">'+
      '<h3>Detalles del paquete</h3>'+
      (hasPackageDetails
        ?'<dl>'+packageRows.map(([label,value,unit])=>'<div><dt>'+esc(label)+'</dt><dd>'+(value!==null&&value!==undefined&&String(value).trim()!==''?esc(value)+(unit?' '+unit:''):'Pendiente de registro')+'</dd></div>').join('')+'</dl><p class="package-note">Información logística registrada por CargoTrack.</p>'
        :'<p class="package-note">Aún no se han registrado los detalles de este paquete. Puedes consultarlos aquí cuando administración los agregue.</p>')+
      '</div></section>';
    result.innerHTML='<div class="result-card">'+
      '<div class="result-head"><div><small>NÚMERO DE GUÍA</small><strong>'+esc(data.tracking_number)+'</strong></div><span>'+esc(data.status)+'</span></div>'+
      '<div class="identifiers"><span>Número de pedido</span><strong>'+esc(data.order_ref)+'</strong><span>Transportadora</span><strong>'+esc(data.carrier)+'</strong></div>'+
      '<p class="updated">Última actualización: <strong>'+formatDate(data.updated_at)+'</strong></p>'+
      '<div class="route"><div><small>ORIGEN</small><b>'+locationLabel(data.origin)+'</b>'+(pkg.product_description?'<p class="origin-description">'+esc(pkg.product_description)+'</p>':'')+'</div><div><small>DESTINO</small><b>'+locationLabel(data.destination)+'</b></div></div>'+
      '<p class="estimated">Entrega estimada: <strong>'+esc(data.estimated_delivery||'Por confirmar')+'</strong></p>'+
      packageDetailsMarkup+
      mapMarkup(mapPoint)+proofMarkup(data.delivery_proof)+
      '<section class="timeline-section"><h3>Movimientos</h3><div class="timeline">'+
      (events.length?events.map(event=>'<article><span class="timeline-dot"></span><div><b>'+esc(event.status)+'</b><p>'+esc(event.location||'Ubicación no disponible')+'</p>'+(event.description?'<p class="timeline-description">'+esc(event.description)+'</p>':'')+'<small>'+formatDate(event.created_at)+'</small></div></article>').join(''):'<p class="empty-timeline">Aún no hay movimientos registrados.</p>')+
      '</div></section></div>';
    const detailsButton=result.querySelector('.more-details-button');
    if(detailsButton){
      detailsButton.addEventListener('click',()=>{
        const panel=result.querySelector('#package-details-content');
        const expanded=detailsButton.getAttribute('aria-expanded')==='true';
        detailsButton.setAttribute('aria-expanded',String(!expanded));
        detailsButton.querySelector('span').textContent=expanded?'＋':'－';
        panel.classList.toggle('hidden',expanded);
      });
    }
  }catch(error){
    result.innerHTML='<div class="result-card error">'+esc(error.message||'No se encontró información de seguimiento. Verifica el número e inténtalo nuevamente.')+'</div>';
  }finally{
    result.setAttribute('aria-busy','false');
  }
}

form.addEventListener('submit',event=>{
  event.preventDefault();
  search(input.value);
});

const hashQuery=window.location.hash.slice(1).trim();
const directQuery=new URLSearchParams(window.location.search).get('q');
const initialQuery=hashQuery||directQuery;
if(initialQuery){
  input.value=initialQuery;
  form.requestSubmit();
}
window.addEventListener('hashchange',()=>{
  const guide=window.location.hash.slice(1).trim();
  if(guide){input.value=guide;form.requestSubmit();}
});
