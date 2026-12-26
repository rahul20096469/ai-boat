import test from 'node:test';
import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
const html=await readFile(new URL('../index.html',import.meta.url),'utf8');
test('dashboard contains owner Google Login gate and Central Paper WebSocket client',()=>{assert.match(html,/id="cloudAuthGate"/);assert.match(html,/google\.accounts\.id\.initialize/);assert.match(html,/__aiBoatCentralLogin/);assert.match(html,/\/api\/paper\/ws-ticket/);assert.match(html,/\/api\/paper\/ws\?ticket=/)});
test('dashboard routes Paper opens and closes to Worker and disables local monitor',()=>{assert.match(html,/api\('\/api\/paper\/command','POST'/);assert.match(html,/monitor=function\(\)\{\}/);assert.match(html,/manualExit=function\(p\)\{close\(p,null,'Manual exit'\)\}/)});
test('dashboard keeps Live Trading locked and does not include old local Paper snapshot in cloud keys',()=>{assert.match(html,/LIVE: OFF \(locked\)/);assert.match(html,/const KEYS=\['paperbot_lv'/);assert.doesNotMatch(html,/const KEYS=\['paperbot_v1'/)});

test('dashboard uses server-side momentum/volume target extension settings',()=>{assert.match(html,/targetExtensionEnabled:S\.cfg\.te/);assert.match(html,/maxTargetExtensions:S\.cfg\.tmax/);assert.match(html,/Target extensions/)});
test('dashboard Chat is shared over authenticated PaperHub and does not pretend to be AI',()=>{assert.match(html,/__aiBoatChatSend/);assert.match(html,/api\('\/api\/paper\/chat','POST'/);assert.match(html,/paper_chat/);assert.match(html,/AI replies अभी उपलब्ध नहीं हैं/)});
