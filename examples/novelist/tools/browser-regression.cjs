/* Browser verification against a running local workbench; model calls require --live. */
const fs=require('node:fs');
const path=require('node:path');
const {chromium}=require('playwright');
const output=process.argv[2];
const base=process.argv[3]||'http://127.0.0.1:8783';
if(!output)throw new Error('Expected a new output directory');
fs.mkdirSync(output,{recursive:false});
(async()=>{
 const browser=await chromium.launch({headless:true,channel:'chrome'});
 const report={success:false,checks:[],consoleErrors:[]};
 try{
  const page=await browser.newPage({viewport:{width:1440,height:1000}});page.on('pageerror',error=>report.consoleErrors.push(error.message));
  await page.goto(base);await page.locator('#steps li').first().waitFor();
  const images=await page.locator('img').evaluateAll(nodes=>nodes.every(node=>node.complete&&node.naturalWidth>0));if(!images)throw new Error('Image did not load');
  await page.getByRole('button',{name:'新建作品',exact:true}).click();await page.locator('#new-title').fill('浏览器验收作品');await page.locator('#new-project-form').getByRole('button',{name:'开始',exact:true}).click();await page.waitForFunction(()=>document.querySelector('#project-title').textContent==='浏览器验收作品');
  report.checks.push('Create a project through the actual workbench');
  await page.getByRole('button',{name:'修改作品设置',exact:true}).click();
  for(const [id,value]of [['pref-theme','悬疑：失物招领处的一封信'],['pref-chapters','3'],['pref-characters','林舟与小满'],['pref-personality','克制但勇于面对过去']])await page.locator('#'+id).fill(value);
  await page.locator('#preferences-form').getByRole('button',{name:'保存',exact:true}).click();await page.waitForFunction(()=>document.querySelectorAll('#steps .done').length===4);
  await page.locator('#chapter-title').fill('第一章 迟到的来信');await page.locator('#manuscript').fill('林舟在失物招领处发现一封没有邮戳的信。\n\n他认出了信上的字，却不愿承认。');await page.getByRole('button',{name:'保存手动修改',exact:true}).click();await page.waitForFunction(()=>document.querySelector('#save-state').textContent==='');
  report.checks.push('Edit confirmed brief and save actual manuscript revision');
  await page.getByRole('tab',{name:'版本',exact:true}).click();await page.locator('.version-row').first().waitFor();await page.locator('.version-row').first().getByRole('button',{name:'恢复',exact:true}).click();await page.waitForFunction(()=>document.querySelectorAll('.version-row').length===2);await page.getByRole('tab',{name:'手稿',exact:true}).click();
  report.checks.push('Restore historical version as a new revision');
  if(process.argv.includes('--workflow')){
   await page.getByRole('button',{name:'创作本章',exact:true}).click();let approvals=0;const deadline=Date.now()+30000;
   while(Date.now()<deadline){
    if(await page.locator('#approval').isVisible()){await page.locator('#approval').getByRole('button',{name:'批准这一次',exact:true}).click();approvals++;await page.waitForTimeout(300);}
    const status=await page.locator('#run-state').innerText();if(status==='草稿已保存'&&approvals>=2)break;if(status==='本次协作未完成')throw new Error(await page.locator('#error').innerText());await page.waitForTimeout(300);
   }
   if(approvals!==2)throw new Error('Expected two actual approval rounds');
   if(!(await page.locator('#manuscript').inputValue()).includes('雨里'))throw new Error('Real revised manuscript was not published');
   await page.getByRole('button',{name:'协作记录',exact:true}).click();await page.getByText('故事断言通过',{exact:true}).first().waitFor();
   report.checks.push('Browser approves exact code twice; actual process results drive two-round revision');
   await page.getByRole('button',{name:'对话',exact:true}).click();
  }
  await page.screenshot({path:path.join(output,'desktop.png'),fullPage:true});
  for(const width of [390,320]){
   await page.setViewportSize({width,height:844});await page.getByRole('button',{name:'修改作品设置',exact:true}).click();await page.locator('#pref-code').waitFor();await page.getByRole('button',{name:'关闭作品设置',exact:true}).click();await page.screenshot({path:path.join(output,'mobile-'+width+'.png'),fullPage:true});
   const dimensions=await page.evaluate(()=>({scroll:document.documentElement.scrollWidth,viewport:innerWidth}));if(dimensions.scroll>dimensions.viewport)throw new Error('Horizontal overflow at '+width);report.checks.push('Mobile width '+width+' has no horizontal overflow');
  }
  await page.setViewportSize({width:1440,height:1000});await page.getByRole('button',{name:'模型设置',exact:true}).click();await page.locator('#model-name').waitFor();const key=await page.locator('#api-key').inputValue();if(key)throw new Error('Stored credential was exposed to form');await page.getByRole('button',{name:'关闭设置',exact:true}).click();report.checks.push('Stored credential is not returned to the browser');
  if(report.consoleErrors.length)throw new Error('Browser JavaScript errors');
  report.success=true;
 }finally{fs.writeFileSync(path.join(output,'report.json'),JSON.stringify(report,null,2)+'\n');await browser.close();}
 console.log(JSON.stringify(report));
})().catch(error=>{console.error(error.message);process.exitCode=1;});
