/** The setup page: one self-contained document in Korean or English. Server data is only ever set as text. */

const STYLE = `
:root{color-scheme:light dark;--bg:#f6f6f4;--card:#fff;--ink:#1d1d1b;--soft:#6b6b66;--line:#deded8;--accent:#c8412b;--ok:#23794a;--bad:#b3261e}
@media(prefers-color-scheme:dark){:root{--bg:#171716;--card:#222220;--ink:#eeeeea;--soft:#a3a39c;--line:#3a3a36;--accent:#ef6a52;--ok:#5cc48b;--bad:#ff8a80}}
*{box-sizing:border-box}
[hidden]{display:none!important}
body{margin:0;background:var(--bg);color:var(--ink);font:16px/1.55 system-ui,-apple-system,"Apple SD Gothic Neo","Noto Sans KR",sans-serif}
main{max-width:640px;margin:0 auto;padding:48px 20px 80px}
h1{font-size:28px;margin:0 0 4px}
.lead{color:var(--soft);margin:0 0 28px}
section{background:var(--card);border:1px solid var(--line);border-radius:12px;padding:22px;margin-bottom:16px}
section.locked{opacity:.5}
h2{font-size:18px;margin:0;display:flex;justify-content:space-between;gap:12px}
h3{font-size:15px;margin:18px 0 6px}
.badge{font-size:13px;font-weight:600;color:var(--ok)}
p{margin:8px 0}
.soft{color:var(--soft);font-size:14px}
.row{display:flex;flex-wrap:wrap;gap:10px;margin-top:14px}
button,.button{font:inherit;font-weight:600;border:1px solid var(--line);background:transparent;color:var(--ink);border-radius:8px;padding:10px 16px;cursor:pointer;text-decoration:none;display:inline-block}
button.primary,.button.primary{background:var(--accent);border-color:var(--accent);color:#fff}
@media(prefers-color-scheme:dark){button.primary,.button.primary{color:#171716}}
button:disabled{opacity:.5;cursor:default}
button:focus-visible,a:focus-visible,input:focus-visible,select:focus-visible,summary:focus-visible{outline:3px solid var(--accent);outline-offset:2px}
label{display:block;font-size:14px;font-weight:600;margin-top:12px}
input,select{font:inherit;width:100%;padding:10px 12px;border:1px solid var(--line);border-radius:8px;background:var(--bg);color:var(--ink);margin-top:4px}
ol{padding-left:22px;margin:8px 0}
details{margin-top:14px}
summary{cursor:pointer;font-weight:600}
.error{color:var(--bad);white-space:pre-wrap;overflow-wrap:anywhere;font-size:14px}
.warn{border-left:3px solid var(--accent);padding-left:12px;font-size:14px}
`;

const BODY = `
<main>
<h1 data-t="title"></h1>
<p class="lead" data-t="lead"></p>
<p id="fatal" class="error" role="alert" hidden></p>

<section id="account">
<h2><span data-t="accountTitle"></span><span id="account-badge" class="badge" role="status"></span></h2>
<p class="soft" data-t="accountHelp"></p>
<p id="account-error" class="error" role="alert" hidden></p>
<div id="account-choose" hidden>
<div id="cli-box" hidden><h3 data-t="cliTitle"></h3><p class="soft" data-t="cliHelp"></p><div id="cli-row" class="row"></div><h3 data-t="ownTitle"></h3></div>
<p id="gjc-status" class="soft" role="status"></p>
<button id="account-retry" type="button" data-t="retry" hidden></button>
<div id="gjc-box"><div class="row">
<button class="primary" data-login="anthropic" data-t="loginClaude"></button>
<button class="primary" data-login="openai-codex" data-t="loginChatgpt"></button>
</div>
<details><summary data-t="keySummary"></summary>
<form id="key-form">
<label><span data-t="keyProvider"></span><select name="provider"><option value="anthropic">Anthropic</option><option value="openai">OpenAI</option><option value="openrouter">OpenRouter</option><option value="google">Google Gemini</option></select></label>
<label><span data-t="keyLabel"></span><input name="key" type="password" autocomplete="off" required></label>
<div class="row"><button data-t="keySubmit"></button></div>
</form>
</details>
<details><summary data-t="existingSummary"></summary>
<p class="soft" data-t="existingHelp"></p>
<button id="existing" data-t="existingSubmit"></button>
</details>
</div>
</div>
<div id="account-login" hidden>
<p data-t="loginWaiting"></p>
<div class="row"><a id="login-link" class="button primary" target="_blank" rel="noopener noreferrer" data-t="loginOpen" hidden></a><button id="login-cancel" data-t="cancel"></button></div>
<details><summary data-t="codeSummary"></summary>
<form id="code-form"><label><span data-t="codeLabel"></span><input name="code" autocomplete="off" required></label>
<div class="row"><button data-t="codeSubmit"></button></div></form>
</details>
</div>
</section>

<section id="chat">
<h2><span data-t="chatTitle"></span><span id="chat-badge" class="badge" role="status"></span></h2>
<p id="chat-running" class="soft" data-t="chatRunning" hidden></p>
<p id="chat-error" class="error" role="alert" hidden></p>
<form id="chat-form">
<details id="slack-box"><summary>Slack</summary>
<ol><li><a id="slack-app" target="_blank" rel="noopener noreferrer" data-t="slackCreate"></a></li><li data-t="slackInstall"></li><li data-t="slackApp"></li></ol>
<label>Bot token (xoxb-…)<input name="slackBotToken" type="password" autocomplete="off"></label>
<label>App token (xapp-…)<input name="slackAppToken" type="password" autocomplete="off"></label>
<label><span data-t="slackMe"></span><select name="slackOwnerId" disabled><option value="" data-t="slackMeWait"></option></select></label>
</details>
<details id="discord-box"><summary>Discord</summary>
<p class="warn" data-t="discordWarn"></p>
<ol><li><a href="https://discord.com/developers/applications" target="_blank" rel="noopener noreferrer" data-t="discordCreate"></a></li><li data-t="discordIntent"></li><li data-t="discordToken"></li></ol>
<label>Bot token<input name="discordToken" type="password" autocomplete="off"></label>
</details>
<div class="row"><button class="primary" data-t="chatSubmit"></button></div>
</form>
<div id="invite" hidden><p data-t="inviteHelp"></p><a id="invite-link" class="button" target="_blank" rel="noopener noreferrer" data-t="invite"></a></div>
</section>

<section id="launch">
<h2><span data-t="launchTitle"></span><span id="launch-badge" class="badge" role="status"></span></h2>
<p id="launch-help"></p>
<p id="open-warning" class="warn" hidden></p>
<p id="launch-step" class="soft" role="status"></p>
<p id="launch-error" class="error" role="alert" hidden></p>
<div class="row"><button id="launch-button" class="primary"></button></div>
</section>
</main>
`;

const SCRIPT = `
"use strict";
var TEXT = {
ko: {
title:"새 동료를 맞이해 볼까요", lead:"AI 계정과 채팅을 연결하면 봇이 첫 출근을 합니다.",
cliTitle:"이 컴퓨터에 로그인된 도구 쓰기", cliHelp:"이미 쓰고 있는 로그인을 봇도 함께 씁니다.", ownTitle:"봇 전용 계정 연결", cliUse:" 쓰기", gjcPreparing:"봇 전용 계정을 준비하는 중…", gjcFailed:"봇 전용 계정은 지금 쓸 수 없습니다.", openWarning:"이 봇은 이 컴퓨터에서 명령을 실행할 수 있고, 봇에게 메시지를 보낼 수 있는 사람은 누구나 승인 없이 일을 시킬 수 있습니다. 믿는 사람만 있는 곳에 연결하세요.",
accountTitle:"1. AI 계정", accountHelp:"봇이 생각할 때 쓰는 계정입니다.",
loginClaude:"Claude로 로그인", loginChatgpt:"ChatGPT로 로그인",
keySummary:"API 키로 연결", keyProvider:"서비스", keyLabel:"API 키", keySubmit:"확인하고 저장",
existingSummary:"내 GJC 설정 쓰기", existingHelp:"GJC에 저장된 API 키와 모델 설정을 씁니다. Claude·ChatGPT 로그인은 가져오지 않습니다.", existingSubmit:"이 설정으로 확인",
loginWaiting:"새 창에서 로그인을 마치면 자동으로 이어집니다.", loginOpen:"로그인 창 열기", cancel:"취소",
codeSummary:"로그인했는데 넘어가지 않나요?", codeLabel:"로그인 뒤 나온 코드나 주소창의 주소 전체를 붙여 넣으세요", codeSubmit:"보내기",
preparing:"준비하는 중…", checking:"응답을 확인하는 중…", connected:"연결됨", retry:"다시 시도",
chatTitle:"2. 채팅", chatRunning:"이미 연결되어 있습니다. 바꾸려면 터미널에서 gajaeway setup을 실행하세요.",
slackCreate:"Slack 앱 만들기 (권한은 채워져 있어요)", slackInstall:"Install App에서 워크스페이스에 설치하고 Bot User OAuth Token을 복사합니다.", slackApp:"Basic Information의 App-Level Tokens에서 connections:write 권한으로 토큰을 만들어 복사합니다.",
slackMe:"나는 누구인가요? (봇의 매니저)", slackMeWait:"Bot token을 넣으면 목록이 나옵니다", slackMePick:"선택하세요",
discordWarn:"봇은 이 컴퓨터에서 명령을 실행할 수 있습니다. 믿는 사람만 있는 서버에 초대하세요.",
discordCreate:"Discord에서 New Application 만들기", discordIntent:"Bot 메뉴에서 Message Content Intent를 켜고 저장합니다.", discordToken:"같은 메뉴에서 Reset Token을 눌러 토큰을 복사합니다.",
chatSubmit:"연결 확인", inviteHelp:"Discord 서버에도 봇을 초대하세요.", invite:"서버에 초대하기",
launchTitle:"3. 첫 출근", launchHelp:"이 컴퓨터의 작업 폴더를 훑어 봇의 역할과 소개를 정리한 뒤 봇을 시작합니다.", launchButton:"출근시키기",
restartHelp:"새 계정을 쓰도록 봇을 다시 시작합니다. 하던 대답은 마치고 넘어갑니다.", restartButton:"적용하고 다시 시작",
launching:"시작하는 중…", done:"출근했어요", doneHelp:"이제 채팅에서 만나세요. 이 창은 닫아도 됩니다.",
badCode:"코드가 맞지 않거나 만료되었습니다. 다시 로그인해 주세요.", badKey:"이 계정이나 키로는 사용할 수 없습니다. 값을 확인하거나 다른 방법을 고르세요.", noModel:"쓸 수 있는 모델을 찾지 못했습니다. 다른 계정을 연결해 주세요.", portBusy:"다른 로그인이 진행 중입니다. 그 창을 닫고 다시 시도하세요.",
lost:"설정 프로그램과 연결이 끊겼습니다. 터미널에서 다시 실행하세요.", noKey:"터미널에 나온 링크로 다시 열어 주세요."
},
en: {
title:"Meet your new teammate", lead:"Connect an AI account and your chat, and the bot starts its first day.",
cliTitle:"Use a tool already signed in here", cliHelp:"The bot shares the sign-in you already use.", ownTitle:"Connect an account for the bot alone", cliUse:"", gjcPreparing:"Preparing the bot's own account…", gjcFailed:"The bot's own account is not available right now.", openWarning:"This bot can run commands on this computer, and anyone who can message it can give it work without approval. Connect it only where you trust everyone.",
accountTitle:"1. AI account", accountHelp:"The account the bot thinks with.",
loginClaude:"Sign in with Claude", loginChatgpt:"Sign in with ChatGPT",
keySummary:"Use an API key", keyProvider:"Service", keyLabel:"API key", keySubmit:"Check and save",
existingSummary:"Use my GJC settings", existingHelp:"Uses the API keys and model settings stored in your GJC. Claude and ChatGPT sign-ins are not copied.", existingSubmit:"Check these settings",
loginWaiting:"Finish signing in in the new window; this page continues by itself.", loginOpen:"Open sign-in", cancel:"Cancel",
codeSummary:"Signed in, but nothing happens?", codeLabel:"Paste the code you were shown, or the full address of the page you landed on", codeSubmit:"Send",
preparing:"Preparing…", checking:"Checking that it answers…", connected:"Connected", retry:"Try again",
chatTitle:"2. Chat", chatRunning:"Already connected. To change it, run gajaeway setup in a terminal.",
slackCreate:"Create the Slack app (permissions are filled in)", slackInstall:"Under Install App, install it to your workspace and copy the Bot User OAuth Token.", slackApp:"Under Basic Information > App-Level Tokens, create a token with connections:write and copy it.",
slackMe:"Which one is you? (the bot's manager)", slackMeWait:"Enter the bot token to load the list", slackMePick:"Choose",
discordWarn:"The bot can run commands on this computer. Invite it only to servers where you trust everyone.",
discordCreate:"Create a New Application in Discord", discordIntent:"Under Bot, turn on Message Content Intent and save.", discordToken:"On the same page, click Reset Token and copy the token.",
chatSubmit:"Check connection", inviteHelp:"Invite the bot to your Discord server too.", invite:"Invite to a server",
launchTitle:"3. First day", launchHelp:"Scans your work folders to write the bot's role and introduction, then starts it.", launchButton:"Start",
restartHelp:"Restarts the bot so it uses the new account. It finishes the replies it is working on first.", restartButton:"Apply and restart",
launching:"Starting…", done:"At work", doneHelp:"See you in chat. You can close this page.",
badCode:"The code is wrong or has expired. Sign in again.", badKey:"This account or key was refused. Check it, or choose another way.", noModel:"No usable model was found. Connect another account.", portBusy:"Another sign-in is in progress. Close it and try again.",
lost:"Lost the connection to the setup program. Run it again in the terminal.", noKey:"Open the link printed in the terminal again."
}};
var lang = (navigator.language || "en").toLowerCase().indexOf("ko") === 0 ? "ko" : "en";
var T = TEXT[lang];
document.documentElement.lang = lang;
document.title = T.title;
document.querySelectorAll("[data-t]").forEach(function(node){ node.textContent = T[node.getAttribute("data-t")]; });
function $(id){ return document.getElementById(id); }
function show(node, visible){ node.hidden = !visible; }
/* The plain sentence first; what the provider said stays below it for support. */
function explain(text){
  if (!text) return text;
  var plain = /invalid_grant|token_expired/.test(text) ? T.badCode
    : /callback port/i.test(text) ? T.portBusy
    : /\\b401\\b|\\b403\\b|authentication/i.test(text) ? T.badKey
    : /no (api key|models?)|not found/i.test(text) ? T.noModel : "";
  return plain ? plain + "\\n\\n" + text.slice(0, 200) : text;
}
function fail(id, text){ $(id).textContent = text || ""; show($(id), Boolean(text)); }

var key = location.hash.slice(1);
var state = null, finished = false, popup = null, busy = false;
if (!key) fail("fatal", T.noKey);

async function call(path, body){
  var response = await fetch(path, body === undefined
    ? { headers: { "x-setup-key": key } }
    : { method: "POST", headers: { "x-setup-key": key, "content-type": "application/json" }, body: JSON.stringify(body) });
  var result = await response.json();
  if (!response.ok) throw new Error(result.error || String(response.status));
  if (result.state) render(result.state);
  return result;
}
async function act(errorId, path, body){
  busy = true; if (state) render(state); fail(errorId, "");
  try { return await call(path, body); }
  catch (error) { busy = false; if (state) render(state); fail(errorId, error.message); }
  finally { busy = false; if (state) render(state, true); }
}

function render(next, keepErrors){
  state = next;
  var account = state.account, chat = state.chat, launch = state.launch;
  var locked = launch.status === "running" || launch.status === "done";
  $("account-badge").textContent = { checking: T.checking, ready: T.connected }[account.status] || "";
  show($("account-choose"), !locked && (account.status === "needed" || account.status === "ready"));
  show($("account-login"), account.status === "login");
  var gjc = state.gjc;
  show($("account-retry"), gjc.status === "failed");
  show($("gjc-box"), gjc.status === "ready");
  $("gjc-status").textContent = gjc.status === "preparing" ? T.gjcPreparing : gjc.status === "failed" ? T.gjcFailed + "\\n" + gjc.error : "";
  show($("cli-box"), state.clis.length > 0);
  if (!$("cli-row").childElementCount) state.clis.forEach(function(engine){
    var button = document.createElement("button");
    button.type = "button"; button.className = "primary";
    button.textContent = ({ agy: "Antigravity", claude: "Claude Code", codex: "Codex" }[engine] || engine) + T.cliUse;
    button.addEventListener("click", function(){ act("account-error", "/api/account/cli", { engine: engine }); });
    $("cli-row").append(button);
  });
  $("open-warning").textContent = T.openWarning;
  show($("open-warning"), state.open);
  if (account.error || !keepErrors) fail("account-error", explain(account.error));
  var link = $("login-link");
  show(link, Boolean(account.loginUrl));
  if (account.loginUrl) {
    link.href = account.loginUrl;
    if (popup && !popup.closed) { popup.location.replace(account.loginUrl); }
    popup = null;
  }
  $("chat-badge").textContent = chat.status === "checking" ? T.checking : chat.status === "ready" ? T.connected + " (" + chat.adapters.join(", ") + ")" : "";
  show($("chat-running"), state.running);
  show($("chat-form"), !state.running && !locked);
  $("chat").classList.toggle("locked", account.status !== "ready");
  if (chat.error || !keepErrors) fail("chat-error", chat.error);
  show($("invite"), Boolean(chat.discordInviteUrl));
  if (chat.discordInviteUrl) $("invite-link").href = chat.discordInviteUrl;
  $("slack-app").href = state.slackAppUrl;
  var ready = account.status === "ready" && chat.status === "ready";
  $("launch").classList.toggle("locked", !ready);
  $("launch-help").textContent = launch.status === "done" ? T.doneHelp : state.running ? T.restartHelp : T.launchHelp;
  $("launch-badge").textContent = launch.status === "running" ? T.launching : launch.status === "done" ? T.done : "";
  $("launch-step").textContent = launch.status === "running" ? launch.step || "" : "";
  $("launch-button").textContent = state.running ? T.restartButton : T.launchButton;
  show($("launch-button"), !locked);
  if (launch.error || !keepErrors) fail("launch-error", launch.error);
  document.querySelectorAll("#account-choose button,#chat-form button,#launch-button").forEach(function(button){ button.disabled = busy; });
  $("launch-button").disabled = busy || !ready;
  if (launch.status === "done") finished = true;
}

async function poll(){
  try { render(await call("/api/state"), true); fail("fatal", ""); }
  catch (error) { if (!finished) fail("fatal", error instanceof TypeError ? T.lost : error.message); }
  if (!finished) setTimeout(poll, 1000);
}

document.querySelectorAll("[data-login]").forEach(function(button){
  button.addEventListener("click", function(){
    // Opened here, inside the click, or the browser blocks it; the address follows.
    popup = window.open("about:blank", "_blank");
    if (popup) popup.opener = null;
    act("account-error", "/api/account/login", { provider: button.getAttribute("data-login") });
  });
});
$("account-retry").addEventListener("click", function(){ act("account-error", "/api/prepare", {}); });
$("login-cancel").addEventListener("click", function(){ act("account-error", "/api/account/cancel", {}); });
$("existing").addEventListener("click", function(){ act("account-error", "/api/account/existing", {}); });
$("key-form").addEventListener("submit", async function(event){
  event.preventDefault();
  var form = event.target;
  await act("account-error", "/api/account/key", { provider: form.elements.provider.value, key: form.elements.key.value });
  if (state.account.status === "ready") form.reset();
});
$("code-form").addEventListener("submit", async function(event){
  event.preventDefault();
  var form = event.target;
  await act("account-error", "/api/account/code", { code: form.elements.code.value });
  form.reset();
});

var chatForm = $("chat-form"), people = chatForm.elements.slackOwnerId;
chatForm.elements.slackBotToken.addEventListener("change", async function(event){
  var token = event.target.value.trim();
  if (!token) return;
  var result = await act("chat-error", "/api/chat/slack-people", { slackBotToken: token });
  if (!result) return;
  people.replaceChildren(new Option(T.slackMePick, ""));
  result.people.forEach(function(person){ people.add(new Option(person.name, person.id)); });
  people.disabled = false;
});
chatForm.addEventListener("submit", async function(event){
  event.preventDefault();
  var fields = chatForm.elements;
  await act("chat-error", "/api/chat", {
    slackBotToken: fields.slackBotToken.value, slackAppToken: fields.slackAppToken.value,
    slackOwnerId: people.value, discordToken: fields.discordToken.value
  });
  if (state.chat.status === "ready" && !state.chat.error) {
    ["slackBotToken", "slackAppToken", "discordToken"].forEach(function(name){ fields[name].value = ""; });
  }
});
$("launch-button").addEventListener("click", function(){ act("launch-error", "/api/launch", {}); });
if (key) poll();
`;

export function onboardingPage(nonce: string): string {
	return `<!doctype html>
<html><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>gajae-way</title>
<style nonce="${nonce}">${STYLE}</style></head>
<body>${BODY}<script nonce="${nonce}">${SCRIPT}</script></body></html>`;
}
