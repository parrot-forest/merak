'use strict';

// 仅连接受控本机模型夹具，验证实际页面上的创作意图、工作稿和最终修订。
const fs = require('node:fs');
const path = require('node:path');
const crypto = require('node:crypto');
const assert = require('node:assert/strict');
const { chromium } = require(process.argv[4]);

async function main() {
    const baseUrl = process.argv[2];
    const output = path.resolve(process.argv[3]);
    if (new URL(baseUrl).hostname !== '127.0.0.1') throw new Error('Requires local fixture');
    if (fs.existsSync(output)) throw new Error('Evidence directory already exists');
    fs.mkdirSync(output, { recursive: true });
    const report = { success: false, scope: 'Controlled local provider with delayed review; no paid models',
        toolSha256: crypto.createHash('sha256').update(fs.readFileSync(__filename)).digest('hex') };
    const browser = await chromium.launch({
        executablePath: process.argv[5],
        headless: true
    });
    const scriptErrors = [];
    report.scriptErrors = scriptErrors;
    let page;
    try {
        report.browserVersion = browser.version();
        page = await browser.newPage({ viewport: { width: 1440, height: 1000 } });
        await page.route('**/*', route => {
            if (new URL(route.request().url()).hostname === '127.0.0.1') return route.continue();
            return route.abort();
        });
        page.on('pageerror', error => scriptErrors.push(error.message));
        await page.goto(baseUrl, { waitUntil: 'domcontentloaded' });
        await page.waitForFunction(() =>
            document.querySelectorAll('#steps li').length === 4
            && document.getElementById('run-state')?.textContent === '草稿已保存'
            && document.getElementById('message')?.disabled === false
            && document.getElementById('send')?.disabled === false);
        report.setupAnswers = ['旧书店里的一封来信', '三个紧凑章节', '林舟和旧书店店主', '克制但愿意面对真相'];
        for (let index = 0; index < report.setupAnswers.length; index++) {
            await page.fill('#message', report.setupAnswers[index]);
            await page.click('#send');
            await page.waitForFunction(expected =>
                document.querySelectorAll('#steps .done').length === expected
                && document.getElementById('message')?.disabled === false,
                index + 1, { timeout: 15000 });
        }
        assert.equal(await page.locator('#write').isDisabled(), false);
        report.setup = { completedSteps: await page.locator('#steps .done').count() };
        await page.screenshot({ path: path.join(output, 'brief-ready.png'), fullPage: true });
        await page.fill('#message', '开始写吧');
        await page.click('#send');
        await page.waitForFunction(() =>
            document.getElementById('chapter-kicker')?.textContent.includes('工作稿')
            && document.getElementById('manuscript')?.value.includes('书店'), undefined, { timeout: 15000 });
        report.workingDraft = await page.evaluate(() => ({
            state: document.getElementById('run-state').textContent,
            label: document.getElementById('chapter-kicker').textContent,
            manuscript: document.getElementById('manuscript').value,
            editingDisabled: document.getElementById('manuscript').disabled
        }));
        assert.equal(report.workingDraft.editingDisabled, true);
        assert.equal(report.workingDraft.state, '协作进行中');
        await page.screenshot({ path: path.join(output, 'working-draft.png'), fullPage: true });
        await page.waitForFunction(() =>
            document.getElementById('run-state')?.textContent === '草稿已保存', undefined, { timeout: 30000 });
        report.final = await page.evaluate(() => ({
            state: document.getElementById('run-state').textContent,
            label: document.getElementById('chapter-kicker').textContent,
            manuscript: document.getElementById('manuscript').value,
            editingDisabled: document.getElementById('manuscript').disabled
        }));
        assert.ok(report.final.manuscript.includes('雨里'));
        assert.equal(report.final.editingDisabled, false);
        assert.equal(report.final.label.includes('工作稿'), false);
        await page.screenshot({ path: path.join(output, 'final-draft.png'), fullPage: true });
        const projects = await (await fetch(baseUrl + '/api/projects')).json();
        assert.equal(projects.projects.length, 1);
        const project = await (await fetch(baseUrl + '/api/projects/' + projects.projects[0].id)).json();
        assert.equal(project.status, 'idle');
        assert.equal(project.rounds, 2);
        assert.equal(project.usage.modelCalls, 12);
        assert.equal(project.workingDraft, undefined);
        assert.equal(project.modelTrace.length, 12);
        assert.ok(project.modelTrace.every(row => row.operationKey && row.elapsedNanos > 0));
        assert.equal(project.modelTrace.filter(row => row.role === 'editor').length, 4);
        assert.ok(project.modelTrace.slice(4).every(row => row.role !== 'editor'));
        assert.equal(project.brief.theme, report.setupAnswers[0]);
        assert.equal(project.brief.chapters, 3);
        assert.equal(project.brief.characters, report.setupAnswers[2]);
        assert.equal(project.brief.personality, report.setupAnswers[3]);
        assert.deepEqual(scriptErrors, []);
        report.project = { status: project.status, rounds: project.rounds,
            modelCalls: project.usage.modelCalls, dialogueModelCalls: 4,
            writingModelCalls: 8, traceCount: project.modelTrace.length };
        report.screenshots = Object.fromEntries(['brief-ready.png', 'working-draft.png', 'final-draft.png'].map(name =>
            [name, crypto.createHash('sha256').update(fs.readFileSync(path.join(output, name))).digest('hex')]));
        report.success = true;
    } catch (error) {
        report.error = String(error);
        if (page && !page.isClosed()) {
            report.failureState = await page.evaluate(() => ({
                completedSteps: document.querySelectorAll('#steps .done').length,
                state: document.getElementById('run-state')?.textContent,
                toast: document.getElementById('toast')?.textContent
            }));
            await page.screenshot({ path: path.join(output, 'failure.png'), fullPage: true });
        }
        throw error;
    } finally {
        await browser.close();
        fs.writeFileSync(path.join(output, 'report.json'), JSON.stringify(report, null, 2) + '\n');
    }
    console.log(JSON.stringify({ success: true, modelCalls: report.project.modelCalls }));
}

main().catch(error => { console.error(error); process.exitCode = 1; });
