// Full application in an isolated Firefox profile against the real Stage D API.
// Only Chess.com fixtures, one transient polling failure and unavailable GCP are controlled.
import { spawn, execFileSync } from 'node:child_process'
import { mkdtemp, mkdir, rm, writeFile } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import path from 'node:path'
import { once } from 'node:events'

const origin = 'http://127.0.0.1:16789'
const temporary = await mkdtemp(path.join(tmpdir(), 'chessism-stage-d-browser-'))
const profile = path.join(temporary, 'profile')
await mkdir(profile)
await writeFile(path.join(profile, 'user.js'), 'user_pref("app.update.auto", false);\nuser_pref("browser.shell.checkDefaultBrowser", false);\n')
const checks = [], pending = new Map()
const pause = ms => new Promise(resolve => setTimeout(resolve, ms))
let browser, socket, nextId = 0, evaluate

function archiveMode(mode) {
  const code = `import json,httpx;from tests.stage_d_runtime import require_isolation;require_isolation();r=httpx.post('http://archives:8080/control/alice',json=json.loads(${JSON.stringify(JSON.stringify(mode))}));r.raise_for_status()`
  execFileSync('docker', ['--host', 'unix:///var/run/docker.sock', 'exec',
    'chessism-stage-d-integration-20261121-api-1', 'python3', '-B', '-c', code], { stdio: 'pipe' })
}

try {
  browser = spawn('firefox', ['--headless', '--no-remote', '--profile', profile, '--remote-debugging-port', '9377'],
    { stdio: ['ignore', 'pipe', 'pipe'] })
  const endpoint = await new Promise((resolve, reject) => {
    const timer = setTimeout(() => reject(new Error('Browser startup timeout')), 15000)
    const read = chunk => {
      const match = String(chunk).match(/WebDriver BiDi listening on (ws:\/\/[^\s]+)/)
      if (match) { clearTimeout(timer); resolve(match[1]) }
    }
    browser.stdout.on('data', read); browser.stderr.on('data', read); browser.once('error', reject)
  })
  socket = new WebSocket(endpoint.replace(/\/$/, '')+'/session')
  await new Promise((resolve, reject) => { socket.onopen = resolve; socket.onerror = reject })
  socket.onmessage = ({ data }) => {
    const message = JSON.parse(data), entry = pending.get(message.id)
    if (!entry) return
    pending.delete(message.id)
    message.type === 'error' ? entry.reject(new Error(JSON.stringify(message))) : entry.resolve(message.result)
  }
  const send = (method, params) => new Promise((resolve, reject) => {
    const id = ++nextId; pending.set(id, { resolve, reject }); socket.send(JSON.stringify({ id, method, params }))
  })
  await send('session.new', { capabilities: {} })
  const { context } = await send('browsingContext.create', { type: 'tab' })
  evaluate = async expression => {
    const value = await send('script.evaluate', { expression, target: { context }, awaitPromise: true })
    if (value.type === 'exception') throw new Error(JSON.stringify(value))
    return value.result.value
  }
  const wait = async (name, expression, seconds = 25) => {
    const until = Date.now()+seconds*1000
    while (Date.now() < until) {
      if (await evaluate(`Boolean(${expression})`)) { checks.push(name); return }
      await pause(100)
    }
    throw new Error(name+' timed out. '+await evaluate('document.body.innerText.slice(-2500)'))
  }
  const input = (selector, value) => evaluate(`(() => {
    const element=document.querySelector(${JSON.stringify(selector)});
    const proto=element.tagName==='SELECT'?HTMLSelectElement.prototype:HTMLInputElement.prototype;
    Object.getOwnPropertyDescriptor(proto,'value').set.call(element,${JSON.stringify(value)});
    element.dispatchEvent(new Event(element.tagName==='SELECT'?'change':'input',{bubbles:true}));
    return true;
  })()`)
  const click = selector => evaluate(`document.querySelector(${JSON.stringify(selector)}).click()`)
  const navigate = route => evaluate(`history.pushState(null,'',${JSON.stringify(route)});window.dispatchEvent(new PopStateEvent('popstate'))`)
  const aliceCard = `[...document.querySelectorAll('.main-character-card')].find(e=>e.textContent.includes('Alice'))`
  const aliceButton = `${aliceCard}?.querySelector('.main-character-update-btn')`
  const selectRapid = async () => {
    await wait('Main Characters mounted', "document.querySelector('.games-mode-button')")
    await evaluate("[...document.querySelectorAll('.games-mode-button')].find(e=>e.textContent.includes('rapid')).click()")
    await wait('Real ranked Alice card loaded', aliceButton)
  }
  await send('browsingContext.navigate', { context, url: origin+'/', wait: 'complete' })
  await evaluate(`window.stageDErrors=[];window.addEventListener('error',e=>window.stageDErrors.push(e.message));
    window.addEventListener('unhandledrejection',e=>window.stageDErrors.push(String(e.reason)));
    window.stageDOriginalFetch=window.fetch.bind(window);window.stageDPollFailures=0;
    window.fetch=(url,options)=>{
      if(String(url).includes('/analysis/cloud/')) return Promise.resolve(new Response(JSON.stringify({detail:'GCP deliberately unavailable in isolated verification'}),{status:503}));
      if(window.stageDPollFailures>0 && /\\/jobs\\/[a-f0-9]{32}/.test(String(url))){window.stageDPollFailures--;return Promise.resolve(new Response('synthetic temporary polling outage',{status:503}));}
      return window.stageDOriginalFetch(url,options);
    }`)
  await wait('Unauthenticated gate rendered', "document.querySelector('.superadmin-gate-input')")
  await input('.superadmin-gate-input', 'synthetic-stage-d-only')
  await wait('Real account list loaded', "[...document.querySelectorAll('.admin-name-button')].some(e=>e.textContent==='Alice')")
  await evaluate("[...document.querySelectorAll('.admin-name-button')].find(e=>e.textContent==='Alice').click()")
  await input('input[placeholder="password"]', 'synthetic-password')
  await click('.admin-auth-submit')
  await wait('Actual login completed', "document.querySelector('.admin-online-status')?.textContent.includes('Alice')")

  if (process.argv.includes('--backup-scope')) {
    // Never touch a backup volume: only verify the mounted page's explicit choice.
    await evaluate(`window.stageDBackupRequests=[];window.stageDBackupFetch=window.fetch;
      window.fetch=(input,options={})=>{
        const url=new URL(input,location.href), route=url.pathname.replace(/^\\/api/,'');
        const reply=(value,status=200)=>Promise.resolve(new Response(JSON.stringify(value),{status,headers:{'Content-Type':'application/json'}}));
        if(route==='/backups/database' && options.method==='POST'){
          window.stageDBackupRequests.push(url.searchParams.get('scope'));
          return reply({detail:'Synthetic admission refusal: no backup operation started'},503);
        }
        if(route==='/backups/database') return reply({storage:{available:true},status:{status:'idle'},restore_test:{status:'not_tested'},backups:[],policy:{}});
        if(route==='/backups/database/volume') return reply({available:true,allocations:[],total_bytes:100,free_bytes:100});
        if(route==='/analysis/backups') return reply({backups:[]});
        return window.stageDBackupFetch(input,options);
      }`)
    await navigate('/backups')
    await wait('PostgreSQL is the explicit default backup scope', "document.querySelector('[aria-label=\"Backup scope\"]')?.value==='postgresql' && !document.querySelector('[data-style-id=\"backup.run\"]')?.disabled")
    await click('[data-style-id="backup.run"]')
    await wait('PostgreSQL scope sent and admission error shown', "window.stageDBackupRequests[0]==='postgresql' && document.body.innerText.includes('Synthetic admission refusal') && !document.querySelector('[data-style-id=\"backup.run\"]').disabled")
    await input('[aria-label="Backup scope"]', 'combined')
    await click('[data-style-id="backup.run"]')
    await wait('Combined backup requires explicit selection', "JSON.stringify(window.stageDBackupRequests)===JSON.stringify(['postgresql','combined']) && !document.querySelector('[data-style-id=\"backup.run\"]').disabled")
  } else {
  archiveMode({ delay_seconds: 1 })
  await navigate('/main_characters'); await selectRapid()
  await evaluate('window.stageDPollFailures=1')
  await evaluate(`${aliceButton}.click()`)
  await wait('Enqueued job persisted', "localStorage.getItem('chessism:download-new-games:update-job')")
  await navigate('/'); await navigate('/main_characters'); await selectRapid()
  await wait('Job restored after navigation and transient polling failure', `${aliceButton}?.textContent==='all games ready'`, 45)
  await wait('Temporary polling fault consumed', 'window.stageDPollFailures===0')
  await wait('Successful job tracking cleared', "!localStorage.getItem('chessism:download-new-games:update-job')")

  archiveMode({ status: 503 })
  await navigate('/'); await navigate('/main_characters'); await selectRapid()
  await evaluate(`${aliceButton}.click()`)
  await wait('Real failed ARQ outcome becomes retry', `${aliceButton}?.textContent==='retry'`, 30)
  await wait('Failure never becomes all-games-ready', `${aliceButton}?.disabled===false`)

  // Add genuinely unscored positions through the actual ingestion button.
  const row = { url: 'https://www.chess.com/game/live/91007', rules: 'chess', time_control: '600',
    white: { username: 'alice', rating: 1500, result: 'win' }, black: { username: 'bob', rating: 1600, result: 'resigned' },
    pgn: '[Date "2026.01.31"]\n[StartTime "23:59:00"]\n[EndDate "2026.02.01"]\n[EndTime "00:00:00"]\n\n1. d4 {[%clk 0:10:00]} d5 {[%clk 0:09:59]} 1-0' }
  archiveMode({ games: [row] })
  await evaluate(`${aliceButton}.click()`)
  await wait('Real new-game ingestion reported updated', `${aliceButton}?.textContent==='updated'`, 30)
  await navigate('/positions')
  await wait('Positions page rendered', "document.querySelector('[data-style-id=\"local.toggle\"]')")
  await click('[data-style-id="local.toggle"]')
  await input('select[aria-label="Local FEN selection"]', 'games')
  await input('[data-style-id="local.games.player.input"]', 'alice')
  await click('[data-style-id="local.games.inspect"]')
  await wait('Real incomplete game scope loaded', "document.querySelector('[data-style-id=\"local.games.calculate\"]')")
  await input('[data-style-id="local.games.count.input"]', '1')
  await click('[data-style-id="local.games.calculate"]')
  await wait('Real frozen preview ready', "document.querySelector('[data-style-id=\"local.games.submit\"]')")
  await input('[data-style-id="local.games.player.input"]', 'bob')
  await wait('Changed selection invalidates prior confirmation', "!document.querySelector('[data-style-id=\"local.games.submit\"]')")
  await input('[data-style-id="local.games.player.input"]', 'alice')
  await click('[data-style-id="local.games.inspect"]')
  await wait('Scope reloaded', "document.querySelector('[data-style-id=\"local.games.calculate\"]')")
  await input('[data-style-id="local.games.count.input"]', '1')
  await click('[data-style-id="local.games.calculate"]')
  await wait('New preview ready', "document.querySelector('[data-style-id=\"local.games.submit\"]')")
  await input('[data-style-id="local.games.cool-off.input"]', '0')
  await click('[data-style-id="local.games.submit"]')
  await wait('Actual frozen-plan analysis completes in UI', "document.querySelector('.local-game-selection .job-result > span')?.textContent==='complete'", 45)
  }
  const errors = JSON.parse(await evaluate('JSON.stringify(window.stageDErrors)'))
  if (errors.length) throw new Error('Browser runtime errors: '+JSON.stringify(errors))
  console.log(JSON.stringify({ checks, runtimeErrors: errors, cloud: 'controlled unavailable; no GCP calls' }, null, 2))
  await send('session.end', {})
} catch (error) {
  console.error(JSON.stringify({ checks, error: String(error), body: evaluate ? await evaluate('document.body.innerText').catch(()=>null) : null }, null, 2))
  process.exitCode = 1
} finally {
  socket?.close()
  if (browser && browser.exitCode === null && !browser.signalCode) {
    const ended = once(browser, 'exit'); browser.kill('SIGTERM'); await ended
  }
  await rm(temporary, { recursive: true, force: true })
}
