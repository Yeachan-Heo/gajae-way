# gajae-way

**Agent to Employee. Do you even need a UI?**  
인턴을 뽑아놓고 인턴을 조작하는 전용 칸반 UI를 만들지는 않습니다. **gajae-way**는 **Slack · Discord · Telegram**에 바로 풀어두는 팀원형 AI 에이전트입니다 — 평문 마크다운 영속 기억, 격리된 백그라운드 `git worktree` 작업 레인, 그리고 기억을 잃지 않고 갈아 끼우는 교체형 런타임(`agy`, `gjc`, Claude Code, Codex).

<p align="center">
  <img src="assets/og-social.png" alt="gajae-way — Agent to Employee" width="760">
</p>

<p align="center">
  <a href="https://github.com/Yeachan-Heo/gajae-way/releases/latest"><img alt="Release" src="https://img.shields.io/github/v/release/Yeachan-Heo/gajae-way?color=ea533b"></a>
  <a href="https://github.com/Yeachan-Heo/gajae-way/actions/workflows/ci.yml"><img alt="CI" src="https://github.com/Yeachan-Heo/gajae-way/actions/workflows/ci.yml/badge.svg"></a>
  <a href="LICENSE"><img alt="License: AGPL-3.0" src="https://img.shields.io/badge/license-AGPL--3.0-blue.svg"></a>
  <img alt="Runtime" src="https://img.shields.io/badge/runtime-TypeScript-3178C6?logo=typescript&logoColor=white">
</p>

<p align="center">
  <a href="README.md">English</a> · <strong>한국어</strong>
</p>

<p align="center"><sub>전용 UI 제로 · 팀 메신저에서 100% 감시 가능 · 기억과 자리는 그대로 두고 밑단 AI 런타임만 자유롭게 교체하세요 🦞</sub></p>

---

## 빠른 시작: 맥 앱 (1.0 베타)

macOS 14 이상인 Apple Silicon 맥에서 한 줄이면 설치되고 바로 열립니다:

```sh
curl -fsSL https://raw.githubusercontent.com/Yeachan-Heo/gajae-way/main/scripts/install-app.sh | sh
```

<table>
  <tr>
    <td width="50%" valign="top"><img src="docs/images/app-1-start.png" alt=""><br><b>1. 채용하기.</b> <b>가재 만들기</b>를 누르세요. 첫 가재는 가상 컴퓨터를 한 번 준비하느라 몇 분 걸려요.</td>
    <td width="50%" valign="top"><img src="docs/images/app-2-ai.png" alt=""><br><b>2. AI 연결하기.</b> ChatGPT나 Claude로 로그인하거나 내 API를 넣고, 모델을 고르세요.</td>
  </tr>
  <tr>
    <td width="50%" valign="top"><img src="docs/images/app-3-slack.png" alt=""><br><b>3. 메신저 연결하기.</b> Slack, Discord, Telegram 중 하나를 안내대로 연결하세요. Slack 앱은 자동으로 만들어져요.</td>
    <td width="50%" valign="top"><img src="docs/images/app-4-ready.png" alt=""><br><b>4. 인사하기.</b> DM을 보내 보세요. <b>화면</b>을 누르면 가재의 컴퓨터를 직접 보고 대신 로그인해 줄 수 있어요.</td>
  </tr>
</table>

가재마다 전용 리눅스 VM에서 살고, 내 맥의 폴더는 공유되지 않습니다. [Aside](https://aside.com) 브라우저가 있으면 가재가 내 로그인 그대로 쓸 수 있으니, 다른 사람도 가재와 대화한다면 **브라우저**에서 꺼 두세요.

> **베타입니다.** 맥을 재시동하면 가재가 저절로 켜지지 않으니 앱에서 켜 주세요. 업데이트한 뒤 키체인 접근을 다시 물을 수 있습니다. 업데이트는 같은 명령을 다시 실행하면 됩니다. 자세한 내용은 [배포 가이드](docs/deployment.md#fleet-one-isolated-machine-per-gajae)에 있습니다.

<details>
<summary>버전을 골라 설치하거나 소스에서 설치하기</summary>

```sh
curl -fsSL https://raw.githubusercontent.com/Yeachan-Heo/gajae-way/main/scripts/install-app.sh | GAJAE_APP_VERSION=v1.0.0-beta.1 sh
```

소스 체크아웃에서 설치하려면 Bun과 Xcode Command Line Tools가 필요합니다:

```sh
bun install && sh scripts/build-macos-app.sh
GAJAE_APP_URL="file://$PWD/dist/Gajae-macos-arm64.zip" sh scripts/install-app.sh
```

가재는 앱과 같은 버전의 릴리스를 설치하므로, 아직 릴리스되지 않은 버전으로 빌드한 앱은 새 가재를 준비할 수 없습니다.

</details>

## 빠른 시작: 명령줄

딱 두 줄이면 끝납니다 — Bun · Docker · Redis · Postgres 불필요 (macOS Apple Silicon, Linux x64/arm64):

```sh
# 1. 6개 단독 실행 바이너리를 ~/.local/bin에 한 번에 설치
curl -fsSL https://raw.githubusercontent.com/Yeachan-Heo/gajae-way/main/scripts/install.sh | sh

# 2. Slack 1클릭 App Manifest 연결 + 레포 자동 스캔(spawn) + 브로커·데몬·어댑터 원샷 기동
$HOME/.local/bin/gajaeway up --engine agy --open
```

Antigravity CLI(`agy` ≥ 1.6.0) 로그인(`agy models`)만 되어 있으면, 설정이 아직 없는 홈에서 `$HOME/.local/bin/gajaeway up --engine agy --open`이 Slack **1클릭 App Manifest** 페이지를 열고, 로컬 레포를 스캔해 `SOUL.md` · `USER.md` · `AGENTS.md`를 생성한 뒤 브로커·게이트웨이·어댑터를 백그라운드로 띄우고 헬스체크까지 마칩니다.

여기서 1.0 베타를 쓰려면 첫 명령의 `sh` 앞에 버전을 적으세요: `| GAJAEWAY_VERSION=v1.0.0-beta.1 sh`.

**도구 연결** — GitHub와 Google Workspace(Gmail · Calendar · Drive · Docs · Sheets · Tasks)를 1.0 베타부터 기본 지원합니다:

```sh
gajaeway connect github
gajaeway connect google
gajaeway connect status
```

필요하면 공식 CLI(`gh`, `gws`)를 설치하고 로그인 화면을 엽니다. 자세한 내용은 [배포 가이드](docs/deployment.md#built-in-integrations-github-and-google-workspace)를 참고하세요.

> **이미 설정이 있는 경우:** `gajaeway up`의 설정 플래그(`--engine`, `--adapters`, `--owner`, `--discord-app-id`, `--from-env`, `--open`)는 `$GAJAEWAY_HOME/config.json`이 없을 때만 setup으로 전달되며, 설정이 이미 있으면 무시됩니다. 설정을 바꾸려면 먼저 `gajaeway setup --engine agy --open`을 실행한 뒤 `gajaeway up`으로 스택을 시작하거나 재조정하세요.

<details>
<summary>기타 설치 및 실행 옵션 (수동 다운로드 · 호스티드 OAuth 릴레이 · GJC 런타임 · 소스 빌드 · 3터미널 디버그)</summary>

- **릴리즈 아카이브 수동 다운로드:**
  ```sh
  mkdir -p ~/gajaeway-bin && cd ~/gajaeway-bin
  curl -fsSL https://github.com/Yeachan-Heo/gajae-way/releases/latest/download/gajaeway-darwin-arm64.tar.gz | tar -xz
  ```
- **호스티드 릴레이 포털 없는 OAuth 연결:**
  ```sh
  gajaeway connect slack --engine agy --relay-url https://<your-relay>
  gajaeway up
  ```
- **GJC 런타임 (`gjc`):** 인증된 `~/.gjc/agent` 프로필과 소스 체크아웃(`Bun >= 1.4.0`) 필요:
  ```sh
  git clone https://github.com/Yeachan-Heo/gajae-way.git && cd gajae-way
  bun install && bun run build
  export GAJAEWAY_HOME="$HOME/.gajaeway"
  bun -e 'import { installPinnedGjc } from "./packages/cli/src/gjc-install.ts"; const { gjc } = await Bun.file("packages/gateway/package.json").json(); await installPinnedGjc({ home: process.env.GAJAEWAY_HOME!, version: gjc.version });'
  ./dist/gajaeway setup && ./dist/gajaeway setup --broker-agent && ./dist/gajaeway up
  ```
- **상시 OS 서비스 등록 (`launchd` / `systemd`):**
  ```sh
  gajaeway services install --bin-dir "$HOME/.local/bin"
  ```
- **수동 3터미널 실행 (디버깅):**
  ```sh
  GAJAEWAY_HOME="$HOME/.gajaeway" gajaeway-gateway broker
  GAJAEWAY_HOME="$HOME/.gajaeway" gajaeway-gateway daemon
  GAJAEWAY_HOME="$HOME/.gajaeway" gajaeway-slack   # 또는 gajaeway-discord / gajaeway-telegram
  ```

</details>

> **참고:** 기본 `dmPolicy`는 `allowlist`이므로 설정 시 본인 사용자 ID를 넣어야 DM이 허용됩니다. 상태 확인은 `gajaeway status`, 로컬 테스트는 `gajaeway chat`, 스택 종료는 `gajaeway down`입니다. Discord(**Message Content Intent**) 및 Telegram 설정은 [배포 가이드](docs/deployment.md)를 참고하세요.

> **스택 종료:** `gajaeway down`은 신호를 보내기 전에 검증된 각 PID를 Linux `pidfd`에 바인딩하므로 재사용된 PID에는 신호를 보내지 않습니다. `pidfd`가 없는 플랫폼(예: macOS)에서는 `down`이 아무것도 중지하지 않고 fail closed로 중단하므로, 설치된 `launchd`/서비스 관리자로 중지하거나 브로커·데몬·어댑터를 수동으로 종료하세요. `up-pids.json` 원장이 없는 살아있는 게이트웨이는 중지된 것으로 조용히 처리하지 않고 관리 외 스택으로 보고됩니다.

<p align="center">
  <img src="assets/mascot-colors.png" alt="열 가지 색의 gajae-way 가재" width="760">
</p>

<p align="center"><sub><strong>당신의 가재는 무슨 색일까요?</strong> 설정할 때 열 가지 색 중 하나가 새 팀원의 프로필 사진으로 무작위로 정해집니다. Discord · Telegram은 자동으로 적용되고, Slack은 업로드할 곳을 안내합니다.</sub></p>

---

## 왜 gajae-way인가

대부분의 AI 에이전트는 수동적인 개인 비서나 화려한 웹 칸반 대시보드에 머뭅니다. 하지만 실제 회사 업무는 여러 사람이 동시에 메시지를 쏟아내는 시끄러운 Slack · Discord 채널에서 벌어집니다.

```text
Slack / Discord / Telegram  (팀 채널 · 스레드 · DM — 전용 UI 제로)
            │
            ▼
┌────────────────────────────────────────────────────────────────────┐
│                        gajae-way gateway                           │
│  • 크래시 복구 SQLite 턴 원장 & 전송 아웃박스                      │
│  • 다중 발화 직렬화 & 불필요한 끼어들기 방지(침묵 판단)            │
│  • 백그라운드 코딩 워크레인 (--repo: 격리 git worktree)            │
│  • 평문 마크다운 메모리 ($GAJAEWAY_HOME/memory) + 크론 모니터      │
└───────────────────────────────┬────────────────────────────────────┘
                                │  교체 가능한 SessionPort + BrokerAuthority
          ┌─────────────────────┼─────────────────────┐
          ▼                     ▼                     ▼
     GJC 런타임       Antigravity CLI (agy)    Claude Code / Codex
   (engine: "gjc")       (engine: "agy")       ("claude", "codex")
```

- **전용 UI 제로 — 슬랙·디스코드 네이티브.** 개발뿐 아니라 비즈·세일즈 팀도 새 대시보드를 배울 필요 없이 쓰던 슬랙에서 바로 협업합니다. 진행 상태는 메시지 리액션으로 조용히 표시됩니다.
- **시끄러운 팀방 → 병렬 `git worktree` 처리.** 대화 흐름은 막히지 않으면서 실제 코딩 작업은 백그라운드 `work` 레인에서 실행됩니다(`--repo`는 격리 worktree 생성, `--cwd`는 지정 체크아웃 사용).
- **`cat`과 `git diff`로 읽는 평문 마크다운 기억.** 정체성(`SOUL.md`, `USER.md`, `AGENTS.md`)과 장기 기억(`$GAJAEWAY_HOME/memory`)이 블랙박스 DB가 아니라 100% 감시 가능한 평문 마크다운입니다.
- **교체 가능한 백엔드 (`gjc` ↔ `agy` ↔ Claude Code ↔ Codex).** 에이전트의 기억·채널·모니터는 게이트웨이에 남고, 밑단 런타임만 자유롭게 바꿀 수 있습니다.
- **단독 바이너리, 외부 인프라 제로.** SQLite 파일 하나, 마크다운 폴더 하나, `launchd`/`systemd`만으로 동작합니다(Docker · Redis · Postgres 불필요).

> **보안 안내:** 대화 `origin` 격리는 대화 맥락 격리이며 멀티 테넌트 보안 격리가 아닙니다. 같은 배포의 모든 방은 워크스페이스·메모리·호스트 권한을 공유합니다(`mention-open`은 작성자별 허용 목록이 아닙니다). 신뢰할 수 있는 팀원과 사용하거나 신뢰 경계별로 배포를 분리하세요.

---

## 기존 방식과의 차이

| | 개인용 DM 봇 | 웹 칸반 / UI 에이전트 | **gajae-way** |
|---|---|---|---|
| **상주 위치** | 1:1 개인 DM | 별도 웹 대시보드 | **팀 Slack · Discord · Telegram (전용 UI 제로)** |
| **다중 발화 팀방** | 턴 꼬임 & 답장 스팸 | 메신저 네이티브 아님 | **origin 격리, 연타 직렬화 & 침묵 판단** |
| **백그라운드 코딩** | 대화 차단 또는 컨텍스트 오염 | UI 작업과 대화 단절 | **상주 페르소나 + 격리 `git worktree` 워크레인** |
| **기억 & 감사** | 휘발성 또는 불투명 DB | 벤더 종속 상태 | **평문 마크다운 (`cat`/`git diff`) + 자가 감사 모니터** |
| **런타임 이식성** | 단일 하네스 종속 | 단일 벤더 SaaS | **런타임 완전 분리 (`agy`, `gjc`, Claude Code, Codex)** |
| **운영 복잡도** | 스크립트 + 외부 DB 스택 | 호스티드 전용 | **단독 컴파일 바이너리 + SQLite** |

---

## 뇌만 교체하고 직원은 유지하기

`$GAJAEWAY_HOME/config.json`에서 `agy`와 `gjc`를 전환해도 `workspace/`, `memory/`, 모니터, 메신저 연결은 그대로 유지됩니다:

```json
{
  "schemaVersion": 1,
  "engine": "agy",
  "model": "gemini-4-neon-high",
  "agy": {
    "serverMode": "attached",
    "transport": "per-turn",
    "sandbox": true
  }
}
```

채팅방에서 `/model set <모델ID>`로 실시간 모델 전환도 가능합니다(`/model clear`로 기본 모델 복귀).

<details>
<summary><strong>운영자 상세: 오프라인 <code>cutover</code>, 24시간 전송 복구 창 &amp; <code>/model clear</code> 동작</strong></summary>

- **오프라인 브로커 권한 전환(`cutover`):** 먼저 게이트웨이를 중지(자동 재시작 비활성화)한 뒤 실행합니다. 배타적 lease를 획득하고 자동 DB 백업 및 진행 중 작업 내보내기를 수행하며, 브로커를 자동 중지/재시작하지 않습니다:
  ```sh
  GAJAEWAY_HOME="$HOME/.gajaeway" ./gajaeway-gateway cutover \
    --agent-dir "$HOME/.gajaeway/broker/agy"
  ```
  전환 성공 후 브로커와 게이트웨이를 재시작하세요. GJC로 전환할 때 호환되지 않는 모니터 모델 재정의는 초기화되며 기록됩니다. 상세 절차: [명시적 브로커 권한 전환](docs/runbooks/gajaeway-v1.md#explicit-broker-authority-cutover)
- **`agy.executable`:** 선택 항목이며 지정 시 절대 경로여야 합니다. 생략 시 `AGY_EXECUTABLE` → `PATH` → 표준 설치 경로 순으로 탐색합니다.
- **크래시 복구 전송 아웃박스:** 모든 답장은 발송 전 SQLite에 기록됩니다. 크래시 후 전송 여부가 불확실한 메시지는 24시간 유효 창 내에서 중복 표시와 함께 재전송되며, 만료된 항목은 `gateway.status`에서 확인하고 `gajaeway ops redeliver`로 재큐잉할 수 있습니다.
- **`/model` 명령:** 텍스트 명령은 `/model set <id>`, `/model <선택>`, `/model show`, `/model clear`를 지원하며 Discord는 네이티브 `/model show|set|clear` 슬래시 명령을 제공합니다. `gjc`에서는 기본 모델 설정이 있을 때만 `/model clear`가 동작하고, `agy`에서는 엔진 기본값으로 복귀합니다.

</details>

---

## 나만의 팀원으로 커스터마이징

`$GAJAEWAY_HOME/workspace`에 아래 파일을 두면 매 턴 즉시 반영됩니다:
- **`SOUL.md`**, **`USER.md`** — 말투, 역할, 팀 규범, 침묵 기준 정의.
- **`AGENTS.md`** — 저장소 및 작업 운영 규칙.
- **안전 하한선(ActionGuard)** — 파괴 명령(`/` 재귀 삭제, 디스크 포맷, raw 디바이스 쓰기, 포크 폭탄, 허용 경로 외부 재귀 삭제) 금지 및 코딩 작업의 `work.start` 유도.
- **채팅 명령 & 미디어** — `/new`(현재 방 세션 초기화), `/model set <id>`, `MEDIA:/절대/경로` 파일 첨부(허용 경로 내), 정적 PNG/JPEG 비전 입력(최대 4장, 20 MiB/16 MP 원본, 변환 합계 96 KiB 제한).

### 직원 온보딩 (`gajaeway spawn`)

`gajaeway spawn`은 주요 Git 저장소를 읽기 전용으로 스캔해 `$GAJAEWAY_HOME/workspace`에 페르소나 파일 초안을 작성합니다:

```sh
./dist/gajaeway spawn --dry-run --lang ko
./dist/gajaeway spawn --scan-dir ~/code --name 가재
```

`.env`나 비밀 파일은 읽지 않으며 `core.fsmonitor` 같은 저장소 로컬 Git 설정도 실행하지 않습니다. Git 검사는 시간과 출력이 제한된 읽기 전용 명령으로 수행하고, 타임아웃 시 자식 프로세스 그룹 전체를 종료합니다. 워크스페이스는 심볼릭 링크일 수 있으며(예: 배포에서 `workspace`를 다른 체크아웃으로 연결), `spawn`은 링크를 통해 파일을 쓰되 대상의 권한은 chmod하지 않고 끊어진 링크는 명확한 `SetupError`로 실패합니다. 제한된 탐색 후 최대 12개 저장소를 최근 커밋 순으로 선택하며, 잘린 경우 출력과 `--json` 결과에 표시합니다. 저장소 이름·경로·브랜치·GitHub 슬러그는 메모리 프로필, `--json`, `spawn-plan.json`에 정확한 값 그대로 유지되며(JSON 직렬화만 사용), 커밋 제목은 포함하지 않습니다. 신뢰되는 페르소나 Markdown(`SOUL.md`, `USER.md`, `AGENTS.md`)에는 정확한 값이 보수적 검증기(ASCII 영문자·숫자와 `. _ / - @ +`, 길이 제한)를 통과할 때만 스캔 데이터(지시 아님) 섹션의 코드 스팬으로 포함되며, 실패한 값은 변형하지 않고, 안전하게 포함할 수 없어 생략했다는 안내와 현재 스캔 값은 `gajaeway spawn --dry-run --json`으로 볼 수 있다는 안내로 대체됩니다. `spawn-plan.json`은 항상 최신 스캔을 담으며 페르소나 프리앰블에 자동 로드되지 않습니다. 사람용 터미널 출력은 제어 문자를 이스케이프합니다. 소유자 이름·이메일은 저장소 로컬 설정이 아닌 전역 Git 설정에서만 읽어 검증하고, 스캔 데이터 라벨이 붙은 필드에만 쓰며 지시문 본문에는 중립적인 '소유자'를 사용합니다. `O'Brien`, 공백, 하이픈, 한글 같은 일반 이름은 허용하고 유효하지 않은 값은 기존처럼 대체합니다. 허용된 소유자 이름에 지시문처럼 읽히는 단어가 남을 수는 있지만 스캔 데이터 라벨이 붙은 필드에만 표시되고 지시문 본문에는 사용하지 않습니다. `--name`은 변형하지 않고 `SetupError`로 검증합니다. 기존 페르소나 항목은 종류를 막론하고(빈 파일, 심볼릭 링크, 끊어진 링크, 디렉터리, FIFO 포함) `--force` 없이 열지 않고 보존됩니다; 비강제 쓰기는 같은 디렉터리의 임시 파일에 내용을 쓰고 권한을 설정한 뒤 덮어쓰기 없는 하드 링크로 원자적으로 게시하므로 최종 경로가 불완전한 내용으로 존재하는 일이 없고, 동시에 나타난 대상도 보존되며 두 동시 실행은 온전한 승자 하나를 남기고 임시 파일을 남기지 않습니다. 파일 시스템이 하드 링크를 지원하지 않으면(`EPERM`, `ENOTSUP`, `EOPNOTSUPP`) 비원자적 쓰기로 대체하지 않고 명확한 `SetupError`로 실패합니다. `--force`는 파일 항목을 `rename()`으로 원자적으로 교체하며 심볼릭 링크 대상에 쓰지 않고, 디렉터리 대상은 수정하지 않고 명확한 `SetupError`로 거부합니다. `spawn-plan.json`은 항상 같은 방식으로 원자적으로 교체됩니다(심볼릭 링크 항목은 따라가지 않고 항목 자체를 교체하며, FIFO는 열지 않고 교체하고, 디렉터리 대상은 명확한 `SetupError`로 실패합니다). `spawn`은 자신이 생성한 디렉터리에만 `0700`을 적용하며 심볼릭 링크된 워크스페이스나 홈을 통해 chmod하지 않습니다; 끊어진 워크스페이스 심볼릭 링크는 명확한 `SetupError`로 실패합니다. 추천 모니터는 설치된 것이 아니라 제안이며, 각 항목의 `spec`은 `gajaeway monitors add --json '<spec>'`(로컬 운영자 CLI)에 바로 전달할 수 있는 유효한 `MonitorSpec`입니다. `backlog.watch` 제안은 `canonicalRepository`로 정확한 저장소를 바인딩하고, 저장소 경로와 문제 없을 때 `[SILENT]`로 침묵하라는 구체적인 `instruction`을 포함하며, 같은 이름의 저장소가 있어도 중복되지 않는 결정적 이름을 사용합니다. 경로를 안전하게 포함할 수 없는 저장소는 제안을 건너뛰고 그 사실을 보고합니다. `memory-canonicalize`와 `memory-audit`은 게이트웨이의 내장 유지보수 지침을 사용합니다.

---

## 문서

- [배포 가이드](docs/deployment.md) — Slack · Discord · Telegram 설정, 자격 증명, `launchd`/`systemd` 구성
- [메모리 가이드](docs/memory.md) — 평문 마크다운 메모리 구조, 검색, 자가 정규화
- [모니터 가이드](docs/monitors.md) — 크론 스케줄, 이벤트 트리거, 정상 시 침묵 감시
- [아키텍처](docs/architecture.md) — NDJSON 프로토콜, 턴 정산, 전송 원장, 워크레인
- [운영자 런북](docs/runbooks/gajaeway-v1.md) — 백업, 오프라인 복원, 브로커 전환(cutover)

## 패키지 구성

| 패키지 | 역할 |
|---|---|
| [`@gajae-gateway/protocol`](packages/protocol) | 버전 관리되는 NDJSON 프레임, 기능 협상, 정규 `origin` 타입 |
| [`@gajae-gateway/sdk`](packages/sdk) | 게이트웨이 Unix 도메인 소켓 / stdio 클라이언트 SDK |
| [`@gajae-gateway/cli`](packages/cli) | 운영자 CLI (`setup`, `connect`, `status`, `chat`, `sessions`, `monitors`, `work`, `ops`, `services`) |
| [`@gajae-gateway/images`](packages/images) | 제한된 이미지 다운로드 · 검증 및 PNG/JPEG 변환 |
| `@gajae-gateway/gateway` | 핵심 데몬: SQLite 저장소, 턴 엔진, 전송 아웃박스, 메모리, 모니터, 워크레인, `gjc`/`agy` 백엔드 |
| `@gajae-gateway/adapter-slack` | Slack Socket Mode · 릴레이 수신, mrkdwn · 파일 전송, 리액션 상태 표시, 누락 메시지 복구 |
| `@gajae-gateway/adapter-discord` | Discord 수신 · 전송, 입력 표시, 리액션 상태 표시, 음성 · 미디어 지원 |
| `@gajae-gateway/adapter-telegram` | Telegram 수신 및 HTML 렌더링 전송, 사진 · 문서 첨부 |
| `@gajae-gateway/relay` | 선택적 셀프호스트 Slack OAuth + WebSocket 릴레이(`gajaeway connect slack`용) |
| `@gajae-gateway/admin` | 선택적 로컬 운영자 웹 콘솔 (`gajaeway-admin serve`) |
| `@gajae-gateway/home` · `log` · `subsession` · `conformance` | 홈 디렉토리 프로세스 lease, 구조화 로깅, 런타임 경계, 프로토콜 적합성 테스트 |

## 개발

```sh
bun install
bun run build      # dist/ 아래 6개 단독 실행 바이너리 빌드
bun test packages  # 전체 패키지 및 적합성 테스트 실행
```

프로덕션 호스트는 소스 체크아웃이 아니라 `dist/`(또는 GitHub Release 아카이브)의 컴파일된 바이너리를 실행합니다.

<details>
<summary><strong>릴리즈 엔지니어링 · npm 패키지 게시 · CI/CD</strong></summary>

### 패키지 게시

`@gajae-gateway/protocol`, `@gajae-gateway/images`, `@gajae-gateway/sdk`, `@gajae-gateway/cli`는 `@gajae-gateway` 스코프로 npm에 게시되는 독립 패키지입니다. 각 패키지는 Bun으로 `dist/*.js` ESM 번들을 생성하고 `tsc --emitDeclarationOnly`로 `.d.ts`를 출력합니다. 패킹은 `workspace:*` 의존성을 실제 버전으로 치환하는 `bun pm pack`을 사용합니다.

`scripts/release-packages.ts`는 의존성 순서(`protocol` → `images` → `sdk` → `cli`)로 릴리스를 진행합니다:

```sh
bun run release:dry-run   # 각 패키지 빌드 후 dist-packed/에 패킹 (레지스트리 미접근)
bun run release:publish   # 빌드 · 패킹 후 npm publish (비-latest 태그는 --tag <name>)
```

### CI/CD

[`ci.yml`](.github/workflows/ci.yml)은 `main` 푸시 · PR, `v*` 태그, 일일 실행을 담당합니다. [`dev-ci.yml`](.github/workflows/dev-ci.yml)은 `dev` 푸시 및 피처 PR을 macOS arm64, Linux x64, Linux arm64에서 검증합니다. [`release.yml`](.github/workflows/release.yml)은 `v*.*.*` 태그 푸시(또는 수동 `workflow_dispatch`) 시 3개 플랫폼 검증 후 npm OIDC 신뢰 게시로 4개 패키지를 배포하고, 플랫폼별 6개 바이너리를 빌드해 GitHub 릴리스를 생성합니다.

</details>

## 문의

문의, 협업, 취재: [contact@layofflabs.com](mailto:contact@layofflabs.com)

## 라이선스

Copyright (C) 2026 Yeachan Heo. [GNU Affero General Public License v3.0](LICENSE) 라이선스를 따릅니다.

<sub>브랜드 아트워크 안내: <a href="assets/NOTICE.md">assets/NOTICE.md</a></sub>
