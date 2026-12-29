(() => {
  let opening = false;
  const el = (tag, text) => { const node = document.createElement(tag); if (text) node.textContent = text; return node; };
  const fetchJson = async (url, options) => {
    const response = await fetch(url, options);
    const data = await response.json();
    if (!response.ok || !data.success) throw new Error(data.message || 'Не удалось выполнить запрос.');
    return data;
  };
  window.showPilotWeldPair = async record => {
    if (opening || document.getElementById('pilot-weld-pair-dialog')) return;
    opening = true;
    try {
      const {welders} = await fetchJson('/api/pilot-welder-options');
      const selected = new Set(record['Участники_ID'] || (record['ФИО_id'] ? [Number(record['ФИО_id'])] : []));
      const dialog=el('dialog'); dialog.id='pilot-weld-pair-dialog';
      dialog.setAttribute('aria-labelledby','pilot-weld-pair-title');
      dialog.className='pilot-weld-pair-dialog';
      Object.assign(dialog.style,{width:'min(620px, 95vw)',border:'1px solid #c5d6df',borderRadius:'12px',padding:'22px'});
      const heading=el('h2','Участники · запись № '+record.id);heading.id='pilot-weld-pair-title';
      const raw=el('p',String(record['Фактическое_Клеймо']||''));raw.style.whiteSpace='pre-wrap';
      const filter=el('input');filter.type='search';filter.placeholder='Найти сварщика по ФИО или ID';filter.setAttribute('aria-label','Найти сварщика');filter.className='form-control';
      const form=el('form'), list=el('fieldset'), status=el('p');status.setAttribute('role','status');
      list.append(el('legend','Выбери одного или двух сварщиков'));
      const box=el('div');Object.assign(box.style,{maxHeight:'38vh',overflow:'auto',marginTop:'8px'});
      const entries=[];
      const roster=[...welders].sort((a,b)=>Number(selected.has(b.id))-Number(selected.has(a.id)) || a.name.localeCompare(b.name,'ru'));
      for(const w of roster) {
        const label=el('label'); label.style.display='block';label.style.padding='6px';
        const input=el('input');input.type='checkbox';input.value=String(w.id);input.checked=selected.has(w.id);
        input.addEventListener('change',()=>{
          if(input.checked && selected.size>=2){input.checked=false;status.textContent='Сначала сними галочку с одного из двух выбранных.';return;}
          if(input.checked)selected.add(w.id);else selected.delete(w.id);
          status.textContent='Выбрано: '+selected.size;
        });
        label.append(input,document.createTextNode(' '+w.name+' · ID '+w.id)); box.append(label);
        entries.push({label,input,search:(w.name+' '+w.id).toLowerCase()});
      }
      filter.addEventListener('input',()=>{const q=filter.value.trim().toLowerCase();for(const x of entries)x.label.hidden=!(x.input.checked||x.search.includes(q));});
      list.append(filter,box);
      const save=el('button','Сохранить участников');save.type='submit';save.className='btn btn-primary';
      const close=el('button','Отмена');close.type='button';close.className='btn btn-outline-secondary ms-2';close.onclick=()=>dialog.close();
      status.textContent='Выбрано: '+selected.size;
      form.append(list,status,save,close);dialog.append(heading,raw,form);
      dialog.addEventListener('close',()=>dialog.remove(),{once:true});
      form.addEventListener('submit',async e=>{
        e.preventDefault();if(![1,2].includes(selected.size)){status.textContent='Выбери одного или двух сварщиков.';return;}
        save.disabled=true;close.disabled=true;
        try{
          await fetchJson('/api/slov_kleimo_fact/'+encodeURIComponent(record.id),{method:'PUT',headers:{'Content-Type':'application/json','X-MK-Test-Edit':'1'},body:JSON.stringify({welder_ids:[...selected]})});
          window.location.reload();
        }catch(error){status.textContent=error.message;save.disabled=false;close.disabled=false;}
      });
      document.body.append(dialog);dialog.showModal();filter.focus();
    }catch(error){alert(error.message);}finally{opening=false;}
  };
})();