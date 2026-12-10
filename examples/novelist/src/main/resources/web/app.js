'use strict';
const $=id=>document.getElementById(id);
let token='',project=null,configuration=null,tab='manuscript',dirty=false,chapter=1,loadedDocument='',lastConversation='',lastActivity='',polling=false;
const labels={editor:'主编',planner:'策划',characters:'人物',writer:'作者',reviewer:'审校',user:'你'};
function icon(name){const node=document.createElement('i');node.dataset.lucide=name;return node;}
function element(tag,className,text){const node=document.createElement(tag);if(className)node.className=className;if(text!==undefined)node.textContent=text;return node;}
function icons(){if(window.lucide)window.lucide.createIcons();}
function toast(text){$('toast').textContent=text;$('toast').hidden=false;setTimeout(()=>$('toast').hidden=true,5000);}
async function api(path,body){
 const controller=new AbortController();
 const timeout=setTimeout(()=>controller.abort(),path==='/api/config/check'?105000:15000);
 try{
  const response=await fetch(path,{method:body===undefined?'GET':'POST',signal:controller.signal,headers:body===undefined?{}:{'Content-Type':'application/json','X-Novelist-Token':token},body:body===undefined?undefined:JSON.stringify(body)});
  const data=await response.json();if(!response.ok)throw new Error(data.error||'请求失败');return data;
 }catch(error){if(error.name==='AbortError')throw new Error('连接超时，请稍后重试');throw error;}
 finally{clearTimeout(timeout);}
}
function projectPath(action=''){return '/api/projects/'+project.id+(action?'/'+action:'');}
const busy=()=>project&&['running','waiting'].includes(project.status);
async function guardEdit(){if(!dirty)return true;toast('请先保存当前手稿，再切换作品、章节或开始协作');return false;}
function date(value){return new Date(value).toLocaleString('zh-CN',{month:'2-digit',day:'2-digit',hour:'2-digit',minute:'2-digit'});}
async function loadProjects(selected){const data=await api('/api/projects');$('project-list').replaceChildren();for(const value of data.projects){const option=element('option','',value.title);option.value=value.id;$('project-list').append(option);}if(selected)$('project-list').value=selected;return data.projects;}
async function openProject(id){project=await api('/api/projects/'+id);chapter=project.selectedChapter||1;dirty=false;loadedDocument='';render();}
function render(){if(!project)return;
  $('project-title').textContent=project.title;document.title=project.title+' · 共著';$('project-list').value=project.id;
  const fields=['theme','chapters','characters','personality'],titles=['主题','章节','角色','性格'];$('steps').replaceChildren();fields.forEach((field,index)=>{const row=element('li',index<project.stage?'done':index===project.stage?'current':'');row.append(element('span','step-number',index<project.stage?'✓':String(index+1)));const copy=element('div','step-copy',titles[index]);copy.append(element('small','',index<project.stage?(field==='chapters'?project.brief.chapters+'章':project.brief[field]):index===project.stage?'正在确定':'等待灵感'));row.append(copy);$('steps').append(row);});
  const chapters=project.brief.chapters||3;chapter=Math.min(chapter,chapters);$('chapter-select').replaceChildren();$('chapter-list').replaceChildren();for(let number=1;number<=chapters;number++){const stored=project.chapters[String(number)];const planned=project.outline.find(row=>row.number===number);const title=stored?.title||planned?.title||'第'+number+'章';const option=element('option','',number+' / '+chapters+' · '+title);option.value=number;$('chapter-select').append(option);const button=element('button',number===chapter?'selected':'');button.append(icon(stored?'file-check-2':'file-text'),element('span','',title));button.addEventListener('click',()=>selectChapter(number));$('chapter-list').append(button);}$('chapter-select').value=chapter;
  $('research-toggle').checked=project.tools.research;$('code-toggle').checked=project.tools.code;
  const usage=project.usage;$('usage').textContent=Number(usage.spentTokens).toLocaleString()+' tokens · '+usage.modelCalls+' 次模型调用'+(usage.reservedTokens?'\n预留 '+usage.reservedTokens+' tokens':'')+(usage.uncertainRequests?'\n'+usage.uncertainRequests+' 次用量待确认':'');
  const status={idle:'草稿已保存',running:'协作进行中',waiting:'等待你的工具审批',failed:'本次协作未完成',cancelled:'已取消',interrupted:'上次协作已中断'};$('run-state').textContent=status[project.status]||project.status;
  $('error').hidden=!project.error;$('error').textContent=project.error||'';
  const active=busy();$('cancel').hidden=!active;$('write').disabled=active||project.stage<4||!configuration.configured;$('revise').disabled=active||!project.chapters[String(chapter)]||!configuration.configured;$('send').disabled=active||!configuration.configured;$('discuss').disabled=active||!configuration.configured;$('save').disabled=active||!dirty;$('message').disabled=active;$('chapter-title').disabled=active;$('manuscript').disabled=active;$('export').href=projectPath('export');
  $('question').textContent=project.stage===4?(project.question||'你想怎样继续这个故事？'):project.question;
  $('suggestions').replaceChildren();if(!active)for(const suggestion of project.suggestions||[]){const button=element('button','suggestion');button.append(icon('arrow-up-right'),element('span','',suggestion));button.addEventListener('click',()=>{$('message').value=suggestion;$('message').focus();});$('suggestions').append(button);}
  const draft=active&&project.workingDraft?.chapter===chapter?project.workingDraft:null;
  const current=draft||project.chapters[String(chapter)];
  const key=project.id+':'+chapter+':'+(draft?'working:'+project.runId+':'+draft.round:(current?.revision||0));
  if(!dirty&&key!==loadedDocument){$('chapter-title').value=current?.title||project.outline.find(row=>row.number===chapter)?.title||'';$('manuscript').value=current?.manuscript||'';loadedDocument=key;}
  $('chapter-kicker').textContent='第 '+chapter+' 章'+(draft?' · 第 '+draft.round+' 轮工作稿，正在审校':'');updateWordCount();
  const conversationKey=JSON.stringify(project.messages);if(conversationKey!==lastConversation){lastConversation=conversationKey;const container=$('conversation');container.replaceChildren();for(const message of project.messages){const node=element('div','message '+message.role);node.append(element('div','message-label',(labels[message.role]||message.role)+' · '+date(message.at)),element('div','',message.text));container.append(node);}if(active){const row=element('div','message');row.append(element('div','message-label','创作团队'),element('div','','正在协作…'));container.append(row);}container.scrollTop=container.scrollHeight;}
  const activityKey=JSON.stringify(project.activity);if(activityKey!==lastActivity){lastActivity=activityKey;$('activity').replaceChildren();for(const entry of [...project.activity].reverse()){const row=element('div','activity-entry');row.append(element('strong','',(labels[entry.role]||entry.role)+' · '+date(entry.at)),element('div','',entry.text));$('activity').append(row);}}
  const latest=(project.activity||[]).filter(row=>['role.started','plan','tool'].includes(row.type)).slice(-1)[0];for(const role of $('roles').children)role.classList.toggle('active',active&&role.dataset.role===latest?.role);
  renderApproval();renderAlternate();icons();
}
function renderApproval(){const host=$('approval');host.replaceChildren();host.hidden=!project.approvals?.length;if(host.hidden)return;const approval=project.approvals[0];host.append(element('h3','','这次工具调用需要你确认'));for(const call of approval.action.calls||[]){host.append(element('p','',call.tool.type==='code.verify'?'审校希望运行以下故事断言':'检索请求：'+call.tool.type));host.append(element('pre','',call.arguments.code||JSON.stringify(call.arguments,null,2)));}host.append(element('p','','有效至 '+date(approval.expiresAt)));const actions=element('div','actions');for(const approved of [false,true]){const button=element('button',approved?'primary':'quiet',approved?'批准这一次':'拒绝');button.addEventListener('click',async()=>{button.disabled=true;try{project=await api(projectPath('approve'),{waitId:approval.id,contentHash:approval.contentHash,approved});render();}catch(error){toast(error.message);}});actions.append(button);}host.append(actions);}
function renderAlternate(){
 const node=$('alternate');$('document').hidden=tab!=='manuscript';node.hidden=tab==='manuscript';if(node.hidden)return;node.replaceChildren();
 if(tab==='outline'){
  for(const row of project.outline){const entry=element('article','outline-row');entry.append(element('h3','','第'+row.number+'章 · '+row.title),element('p','',row.summary));node.append(entry);}
  if(!project.outline.length)node.append(element('p','empty','大纲尚未生成。完成设定后，结构策划会与人物设计一起开始工作。'));
 }
 if(tab==='cast'){
  for(const row of project.cast){const entry=element('article','character-row');entry.append(element('h3','',row.name));for(const [key,label]of [['personality','性格'],['desire','欲望'],['flaw','弱点']]){const paragraph=element('p');paragraph.append(element('small','',label),document.createTextNode(row[key]));entry.append(paragraph);}node.append(entry);}
  if(!project.cast.length)node.append(element('p','empty','人物档案尚未生成。'));
 }
 if(tab==='history'){
  for(const version of [...project.versions].reverse()){
   const row=element('div','version-row'),text=element('div');
   const source={user:'手动修改',team:'团队创作','team.partial':'工作稿，审校未完成',restore:'恢复版本'}[version.source]||'历史稿件';
   text.append(element('p','',version.title),element('small','','v'+version.revision+' · '+date(version.at)+' · '+source));
   const button=element('button','quiet','恢复');button.disabled=busy();
   button.addEventListener('click',async()=>{if(!await guardEdit())return;try{project=await api(projectPath('restore'),{revision:project.revision,target:version.revision});loadedDocument='';render();toast('已恢复为一个新版本');}catch(error){toast(error.message);}});
   row.append(text,button);node.append(row);
  }
  if(!project.versions.length)node.append(element('p','empty','保存的章节版本会出现在这里。'));
 }
}
function updateWordCount(){$('word-count').textContent=Array.from($('manuscript').value.replace(/\s/g,'')).length.toLocaleString()+' 字';$('save-state').textContent=dirty?'未保存':'';}
async function selectChapter(value){if(!await guardEdit()){$('chapter-select').value=chapter;return;}chapter=value;loadedDocument='';render();}
async function act(kind){if(!await guardEdit())return;const text=$('message').value.trim();if(['answer','discuss'].includes(kind)&&!text){toast('先说说你的想法');return;}try{project=await api(projectPath('action'),{kind,text,chapter});$('message').value='';lastConversation='';render();}catch(error){toast(error.message);}}
function showModel(){const connected=configuration.configured;$('model-state').textContent=connected?configuration.model:'尚未连接模型';$('model-state').classList.toggle('connected',connected);$('base-url').value=configuration.baseUrl;$('model-name').value=configuration.model;$('allow-http').checked=configuration.allowHttp;}
async function saveConfig(){configuration=await api('/api/config',{baseUrl:$('base-url').value.trim(),model:$('model-name').value.trim(),apiKey:$('api-key').value,allowHttp:$('allow-http').checked});$('api-key').value='';showModel();render();}
async function boot(){try{const data=await api('/api/bootstrap');token=data.token;configuration=data.model;showModel();for(const role of data.roles){const node=element('div','role');node.dataset.role=role.id;node.append(element('div','avatar',role.label.slice(0,1)),element('span','',role.label==='结构策划'?'策划':role.label==='人物设计'?'人物':role.label));$('roles').append(node);}const rows=await loadProjects();const remembered=localStorage.getItem('novelist-project');if(!rows.length){project=await api('/api/projects',{});await loadProjects(project.id);await openProject(project.id);}else await openProject(rows.some(row=>row.id===remembered)?remembered:rows[0].id);icons();}catch(error){toast(error.message);$('model-state').textContent='服务连接失败';}}
$('send').addEventListener('click',()=>act(project.stage<4?'answer':'discuss'));$('discuss').addEventListener('click',()=>act('discuss'));$('write').addEventListener('click',()=>act('write'));$('revise').addEventListener('click',()=>act('revise'));
$('cancel').addEventListener('click',async()=>{try{await api(projectPath('cancel'),{});toast('已请求取消，正在收尾');}catch(error){toast(error.message);}});
$('project-list').addEventListener('change',async event=>{if(!await guardEdit()){$('project-list').value=project.id;return;}await openProject(event.target.value);localStorage.setItem('novelist-project',project.id);});$('chapter-select').addEventListener('change',event=>selectChapter(Number(event.target.value)));
for(const id of ['chapter-title','manuscript'])$(id).addEventListener('input',()=>{dirty=true;updateWordCount();$('save').disabled=busy();});
$('save').addEventListener('click',async()=>{try{project=await api(projectPath('edit'),{chapter,revision:project.revision,title:$('chapter-title').value,manuscript:$('manuscript').value});dirty=false;loadedDocument='';render();toast('手稿已保存');}catch(error){toast(error.message);}});
for(const button of document.querySelectorAll('[data-tab]'))button.addEventListener('click',()=>{tab=button.dataset.tab;for(const entry of document.querySelectorAll('[data-tab]'))entry.setAttribute('aria-selected',String(entry===button));renderAlternate();icons();});
function conversationMode(activity){$('conversation').hidden=activity;$('activity').hidden=!activity;$('activity-tab').classList.toggle('active',activity);$('conversation-tab').classList.toggle('active',!activity);}$('activity-tab').addEventListener('click',()=>conversationMode(true));$('conversation-tab').addEventListener('click',()=>conversationMode(false));
$('settings-open').addEventListener('click',()=>{$('config-result').textContent='';showModel();$('settings').showModal();});$('settings-form').addEventListener('submit',async event=>{event.preventDefault();try{await saveConfig();$('settings').close();toast('模型配置已应用');}catch(error){$('config-result').textContent=error.message;}});
$('connection-test').addEventListener('click',async()=>{const button=$('connection-test');button.disabled=true;$('config-result').textContent='正在请求模型…';try{await saveConfig();const response=await api('/api/config/check',{});$('config-result').textContent=response.ok?'连接成功 · '+configuration.model+' · '+(response.inputTokens+response.outputTokens)+' tokens':'模型连接未通过';}catch(error){$('config-result').textContent=error.message;}finally{button.disabled=false;}});
$('brief-edit').addEventListener('click',()=>{$('pref-title').value=project.title;for(const field of ['theme','chapters','characters','personality','style'])$('pref-'+field).value=project.brief[field];for(const field of ['research','code'])$('pref-'+field).checked=project.tools[field];for(const field of ['title','theme','chapters','characters','personality','style'])$('pref-'+field).disabled=busy();$('preferences').showModal();});
$('preferences-form').addEventListener('submit',async event=>{event.preventDefault();try{const data={research:$('pref-research').checked,code:$('pref-code').checked};if(!busy()){data.title=$('pref-title').value;data.style=$('pref-style').value;data.chapters=Number($('pref-chapters').value);for(const field of ['theme','characters','personality'])if($('pref-'+field).value.trim())data[field]=$('pref-'+field).value.trim();}project=await api(projectPath('preferences'),data);await loadProjects(project.id);$('preferences').close();render();}catch(error){toast(error.message);}});
for(const [id,key] of [['research-toggle','research'],['code-toggle','code']])$(id).addEventListener('change',async()=>{try{project=await api(projectPath('preferences'),{[key]:$(id).checked});render();}catch(error){toast(error.message);}});
$('project-new').addEventListener('click',async()=>{if(await guardEdit())$('new-project').showModal();});$('new-project-form').addEventListener('submit',async event=>{event.preventDefault();try{project=await api('/api/projects',{title:$('new-title').value});chapter=1;loadedDocument='';lastConversation='';await loadProjects(project.id);$('new-project').close();$('new-title').value='';render();}catch(error){toast(error.message);}});
for(const button of document.querySelectorAll('[data-close]'))button.addEventListener('click',()=>$(button.dataset.close).close());
window.addEventListener('beforeunload',event=>{if(dirty){event.preventDefault();event.returnValue='';}});
setInterval(async()=>{if(!project||polling||document.hidden)return;polling=true;try{const next=await api('/api/projects/'+project.id);if(next.id===project.id){if(next.status!==project.status)lastConversation='';project=next;render();}}catch(error){$('run-state').textContent='连接中断，正在重试';}finally{polling=false;}},1800);
boot();
