# gajae-way

**Agent to Employee — 코딩 에이전트를 팀원으로.**
슬랙·디스코드·텔레그램에 풀어두는 실무형(Work-first) 팀 에이전트 — 평문 마크다운 영속 메모리, 크래시에 강한 턴 엔진, 교체 가능한 에이전트 백엔드.

<p align="center">
  <img src="assets/og-social.png" alt="gajae-way — Agent to Employee" width="760">
</p>

<p align="center">
  <a href="https://github.com/Yeachan-Heo/gajae-way/actions/workflows/ci.yml"><img alt="CI" src="https://github.com/Yeachan-Heo/gajae-way/actions/workflows/ci.yml/badge.svg"></a>
  <a href="LICENSE"><img alt="License: AGPL-3.0" src="https://img.shields.io/badge/license-AGPL--3.0-blue.svg"></a>
  <img alt="Bun" src="https://img.shields.io/badge/bun-%3E%3D1.4.0-000000?logo=bun&logoColor=white">
  <img alt="Runtime" src="https://img.shields.io/badge/runtime-TypeScript-3178C6?logo=typescript&logoColor=white">
</p>

<p align="center">
  <a href="README.md">English</a> · <strong>한국어</strong>
</p>

<p align="center"><sub>어떤 코딩 에이전트든 팀의 상주 직원으로 만들고, 기억과 자리는 그대로 둔 채 밑단 런타임만 언제든 교체하세요 🦞</sub></p>

---

대부분의 AI 챗봇은 조용한 1:1 DM에서 질문 하나에 답 하나를 기다리는 상황을 가정합니다. 실제 팀 채팅방은 다릅니다. 여러 사람이 동시에 메시지를 쏟아내고, 봇이 일하는 도중에 추가 지시가 날아오고, 실제 코딩 작업은 10분씩 걸리며, 프로세스는 답장 도중에 죽기도 합니다.

**gajae-way**는 그런 실전 팀 채팅을 버티도록 설계된 상주 에이전트 런타임입니다. 이미 팀이 쓰는 Slack, Discord, Telegram에 그대로 풀어두면 여러 사람의 대화를 눈치껏 보다가, 필요할 때만 답하고, 실제 코딩 일은 백그라운드 git worktree로 돌리며(`--repo`는 관리되는 격리 worktree를 만들고 `--cwd`는 받은 체크아웃을 그대로 씁니다), 기억은 평문 Markdown으로 쌓습니다. 그리고 특정 AI 하네스에 묶이지 않는 **교체 가능한 백엔드**(`gjc` 또는 Antigravity CLI `agy`) 위에서 동작합니다.

```text
Slack / Discord / Telegram  (다중 발화 팀 채널, 스레드, DM)
            │
            ▼
┌────────────────────────────────────────────────────────────────────┐
│                        gajae-way gateway                           │
│  • SQLite 단일 턴 원장 & 크래시 복구 배송 아웃박스                 │
│  • 대화 맥락 origin·epoch 격리, 연타 직렬화 & 침묵 판단            │
│  • 백그라운드 코딩 워크레인 (--repo: 격리 worktree)                │
│  • 평문 마크다운 메모리 ($GAJAEWAY_HOME/memory) + 크론 모니터      │
└───────────────────────────────┬────────────────────────────────────┘
                                │  교체 가능한 SessionPort + BrokerAuthority
          ┌─────────────────────┼─────────────────────┐
          ▼                     ▼                     ▼
     GJC 런타임       Antigravity CLI (agy)    Claude Code / Codex
   (engine: "gjc")       (engine: "agy")           (지원 예정)
```

## 무엇이 다른가

- **1:1 데모가 아닌, 시끄러운 팀 채팅을 전제로 한 턴 엔진.** 모든 DM·채널·스레드는 독립된 `origin`(`platform/kind/conversationId`)과 세션 epoch을 가지며, 이는 대화 맥락만 나눌 뿐 테넌트를 격리하지 않습니다(아래 경고 참고). 연타나 동시 입력이 들어와도 레이스 컨디션 없이 직렬화하고 중복 컨텍스트를 건너뛰며, 열린 채널에서도 **소음보다 침묵을 선택**할 줄 압니다.
- **채팅을 막지 않는 Work-first 워크레인.** 대화 페르소나 세션과 실제 코딩 작업(**`work` 레인**)이 분리되어 있습니다. `gajaeway work start --repo`는 관리되는 격리 git worktree를 만들고, `--cwd`는 넘겨받은 체크아웃을 그대로 사용하므로 격리가 필요하면 이미 분리된 worktree를 넘겨야 합니다. 작업 진행 상황은 "파일 읽는 중..." 같은 나레이션 스팸 대신 **이모지 리액션(reaction-gradient)**으로 조용히 표시합니다.
- **`cat`과 `git diff`로 읽는 영속 메모리.** 페르소나 정체성 파일(`SOUL.md`, `USER.md`, `AGENTS.md`)은 `$GAJAEWAY_HOME/workspace` 아래에, 장기 기억은 `$GAJAEWAY_HOME/memory` 아래에 평문 Markdown으로 저장됩니다. 내장 **크론·이벤트 모니터**가 스스로 기억을 정제·감사하고, PR 백로그를 감시하다가 이상이 있을 때만 보고합니다.
- **Portable Backend (`gjc` ↔ `agy`, Claude Code · Codex 지원 예정).** 기억·채널·모니터·전송 원장은 전부 게이트웨이가 소유합니다. `gajaeway-gateway cutover` 한 번으로 밑단 코딩 런타임만 교체해도 기존 직원의 정체성과 기억이 그대로 이어집니다.
- **기대가 아닌 원장 기반 전송 보장.** 모든 응답은 발송 전 SQLite 아웃박스에 기록됩니다. 크래시 후 전송 여부가 불확실한 메시지는 조용히 덮지 않고 *중복 경고를 명시해* 재발송하지만, 자동 재발송은 24시간 배송 신선도 창 안에서만 이뤄집니다. 더 긴 장애 후 만료된 답변은 `gateway.status`의 만료 배송 상태로 확인할 수 있고, 운영자는 `gajaeway ops redeliver`로 재대기열에 넣을 수 있습니다.
- **인프라 스택 없는 단일 바이너리.** `bun run build`로 6개 단독 실행 바이너리를 빌드합니다. SQLite 파일 1개와 Markdown 디렉토리만으로 `launchd`/`systemd`에 바로 올릴 수 있습니다(Docker·Redis·Postgres 불필요).

> **경고: 대화 격리는 테넌트 격리가 아닙니다.** `origin`은 대화 맥락만 나누며 테넌트를 격리하지 않습니다. 모든 방은 페르소나의 workspace, 메모리, 호스트 권한을 공유합니다. `mention-open`은 작성자별 허용 목록이 아니므로, 봇을 멘션하거나 답장할 수 있는 참여자 누구나 턴을 시작할 수 있습니다. 신뢰하는 참여자와만 사용하고, 신뢰 영역이 다르면 별도 배포를 운영하세요.

## 기존 에이전트들과의 차이

| | 개인 DM 봇 (Hermes / OpenClaw 류) | 웹 코딩 에이전트 (Devin / Codex Cloud 류) | **gajae-way** |
|---|---|---|---|
| **주 무대** | 1:1 개인 DM | 별도 웹 대시보드 · 티켓 | **팀 Slack · Discord · Telegram 채널 및 스레드** |
| **다중 발화 / 연타** | 응답 겹침 · 중복 발화 잦음 | 채팅 네이티브 아님 | **origin별 턴 직렬화 · 중복 스킵 · 침묵 판단** |
| **코딩 작업** | 대화 세션에서 같이 돌다 막힘 | 격리 컨테이너 (대화 연속성 약함) | **대화 페르소나 + 백그라운드 git worktree `work` 레인** |
| **메모리** | 세션 휘발 또는 블랙박스 벡터 DB | 작업 단위 단기 컨텍스트 | **평문 Markdown (`cat`/`git`) + 자가정리 크론 모니터** |
| **백엔드 이식성** | 자체 루프 또는 단일 하네스 고정 | 단일 벤더 SaaS | **교체 가능한 백엔드 (`gjc` · `agy`, Claude Code · Codex 예정)** |
| **운영 인프라** | Python 스택 / 외부 DB | 클라우드 종속 | **단일 컴파일 바이너리 + SQLite** |

## Portable Backend: 뇌만 바꾸고 에이전트는 유지하기

기존에 `gjc`로 운영하던 에이전트를 **Antigravity CLI (`agy` ≥ 1.6.0)**로 옮기거나 반대로 되돌릴 때도 `workspace/` 정체성 파일, `memory/`, 모니터 정의, 채널 설정은 그대로 유지됩니다. 모니터 정의는 남지만, GJC로 전환할 때 GJC와 호환되지 않는 모니터 모델 설정은 지워질 수 있습니다. `cutover`는 무효화된 모니터 ID/개수를 기록하고 전환 전 백업을 만들며, 모니터의 모델 설정이 항상 보존되는 것은 아닙니다:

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

`agy.executable`은 선택 사항이며, 지정할 경우 절대 경로여야 합니다. 생략하면 게이트웨이가 `AGY_EXECUTABLE`, `PATH` 또는 표준 설치 경로에서 `agy`를 자동으로 찾습니다.

```sh
# 오프라인 브로커 권한 전환 (자동 DB 백업 + 진행 중 작업 내보내기 생성)
# 먼저 게이트웨이를 중지하세요. 이 명령은 게이트웨이의 배타적 lease를 획득합니다.
GAJAEWAY_HOME="$HOME/.gajaeway" ./dist/gajaeway-gateway cutover \
  --agent-dir "$HOME/.gajaeway/broker/agy"
```

`cutover`는 실행 중인 게이트웨이에서 바로 전환하는 기능이 아니라 오프라인 절차입니다. 이 명령은 게이트웨이의 배타적 lease를 획득하므로 게이트웨이가 실행 중이면 실패합니다. 따라서 전환 구간 동안 게이트웨이 서비스를 중지하고 자동 재시작을 비활성화해야 하며, `cutover`는 브로커를 중지하거나 재시작하지 않습니다. 전환이 성공한 뒤에만 브로커와 게이트웨이를 설정된 대상으로 재시작하세요. 자세한 절차는 운영자 런북의 [명시적 브로커 권한 전환](docs/runbooks/gajaeway-v1.md#explicit-broker-authority-cutover)을 따르세요.

채팅방에서는 `/model set <모델ID>`로 대화 도중 실시간 모델 전환도 가능합니다(`/model clear`로 기본 모델 복귀). 텍스트 명령은 `/model <선택>`, `/model show`도 받으며, Discord에서는 네이티브 슬래시 명령 `/model show`, `/model set <선택>`(선택 필수), `/model clear`를 사용합니다. `gjc`에서는 게이트웨이 기본 모델이 설정돼 있을 때만 `/model clear`가 동작하고, 없으면 재정의를 지우지 못합니다. `agy`에서는 재정의를 지우고 AGY 엔진 기본값으로 돌아갑니다.

## 빠른 시작

### 1. 단일 바이너리 빌드

**Bun ≥ 1.4.0**이 필요합니다.

```sh
git clone https://github.com/Yeachan-Heo/gajae-way.git
cd gajae-way
bun install
bun run build   # dist/ 아래 6개 단독 실행 바이너리 생성
```

### 2. 백엔드 및 메신저 설정

<details open>
<summary><strong>선택 A: Antigravity CLI (<code>agy</code> ≥ 1.6.0)</strong></summary>

`agy` 설치 및 로그인(`agy models`)을 확인한 뒤, `gajaeway setup --engine agy --open` (Slack 1클릭 App Manifest 자동 오픈) 또는 호스티드 릴레이 OAuth(`gajaeway connect slack --engine agy --relay-url <URL>`)로 연결합니다.

```sh
export GAJAEWAY_HOME="$HOME/.gajaeway"
./dist/gajaeway setup --engine agy --open
# 또는 포털 방문 없는 1클릭 OAuth 로그인 (호스티드 릴레이 사용 시):
# ./dist/gajaeway connect slack --engine agy --relay-url https://<your-relay>
./dist/gajaeway-gateway config check
```

</details>

<details>
<summary><strong>선택 B: GJC 런타임 (<code>gjc</code>)</strong></summary>

`~/.gjc/agent`에 인증된 GJC 프로필이 필요합니다. [`packages/gateway/package.json`](packages/gateway/package.json)에 고정된 GJC 버전을 프라이빗 설치한 뒤 설정과 브로커 프로필 스냅샷을 완료합니다.

```sh
export GAJAEWAY_HOME="$HOME/.gajaeway"
bun -e 'import { installPinnedGjc } from "./packages/cli/src/gjc-install.ts"; const { gjc } = await Bun.file("packages/gateway/package.json").json(); await installPinnedGjc({ home: process.env.GAJAEWAY_HOME!, version: gjc.version });'
./dist/gajaeway setup
./dist/gajaeway setup --broker-agent
./dist/gajaeway-gateway config check
```

</details>

> 기본 `dmPolicy`는 `allowlist`이므로 허용 사용자 ID를 지정하지 않으면 DM이 거절됩니다. 그룹 채널은 기본적으로 멘션/답장 시 응답하며, 채널 정책을 `open` 또는 `mention-open`으로 열어둘 수 있습니다; `mention-open`은 작성자별 허용 목록이 아닙니다. Discord 봇 토큰 발급(**Message Content Intent** 활성화 포함) 및 Slack/Telegram 연동 상세는 [배포 가이드](docs/deployment.md)를 참고하세요.

### 3. 브로커 · 게이트웨이 · 어댑터 실행

각 프로세스를 별도 터미널에서 실행하거나 `gajaeway services install --bin-dir <절대경로>`로 `launchd`/`systemd` 서비스 정의를 생성합니다([배포 가이드](docs/deployment.md)).

```sh
# 터미널 1: 런타임 브로커 (agy server 또는 gjc broker 호스팅)
GAJAEWAY_HOME="$HOME/.gajaeway" ./dist/gajaeway-gateway broker

# 터미널 2: 게이트웨이 데몬
GAJAEWAY_HOME="$HOME/.gajaeway" ./dist/gajaeway-gateway daemon

# 터미널 3: 메신저 어댑터 (slack / discord / telegram 중 선택 또는 병행)
GAJAEWAY_HOME="$HOME/.gajaeway" ./dist/gajaeway-slack     # 또는 gajaeway-discord / gajaeway-telegram

# 상태 확인 및 로컬 loopback 테스트
GAJAEWAY_HOME="$HOME/.gajaeway" ./dist/gajaeway status
GAJAEWAY_HOME="$HOME/.gajaeway" ./dist/gajaeway chat
```

## 나만의 팀원으로 커스터마이징

`$GAJAEWAY_HOME/workspace`에 아래 파일을 두면 즉시 반영됩니다.
- **`SOUL.md`**, **`USER.md`** — 매 턴 읽혀 에이전트의 말투, 역할, 팀 규범, 침묵 기준을 정합니다.
- **`AGENTS.md`** — 저장소 및 작업 운영 규칙.
- **안전 하한선(ActionGuard)** — 모든 턴에는 복구 불가능한 파괴 명령(`/` 재귀 삭제, 디스크 포맷, raw 디바이스 쓰기, 포크 폭탄, `$HOME` 및 허용 경로 외부 재귀 삭제)을 금지하고 코딩 작업을 `work.start`로 유도하는 기본 지침이 포함됩니다.

지원되는 채팅 기능 및 명령:
- `/new` — 다른 방에 영향을 주지 않고 현재 방 세션만 새로 시작
- `/model set <모델ID>` — 현재 방의 모델을 실시간으로 전환 (텍스트 명령은 `/model <선택>`·`/model show`도 허용, Discord는 `/model show|set|clear` 슬래시 명령)
- **작업 상태 표시(Presence)** — Discord·Slack에서 답변 대상 메시지에 이모지 리액션으로 진행 단계와 작업량을 표시합니다(Discord 기본 입력 표시기, Slack `assistant.threads.setStatus` 포함).
- **파일 & 이미지** — 답장에 단독 줄 `MEDIA:/절대/경로`를 쓰면 허용 경로 내 로컬 파일을 네이티브 첨부로 보냅니다. Discord·Slack·Telegram의 정적 PNG/JPEG 첨부파일은 비전 모델 입력으로 자동 준비·전달됩니다(메시지당 최대 4개, 원본 20 MiB/16 MP, 변환 합계 96 KiB 제한).

## 문서

- [배포 가이드](docs/deployment.md) — Slack·Discord·Telegram 설정, 자격 증명, `launchd`/`systemd` 구성
- [메모리 가이드](docs/memory.md) — 평문 마크다운 메모리 구조, 검색, 자가 정규화
- [모니터 가이드](docs/monitors.md) — 크론 스케줄, 이벤트 트리거, 정상 시 침묵 감시
- [아키텍처](docs/architecture.md) — NDJSON 프로토콜, 턴 정산, 전송 원장, 워크레인
- [운영자 런북](docs/runbooks/gajaeway-v1.md) — 백업, 오프라인 복원, 브로커 전환(cutover)

## 패키지 구성

| 패키지 | 역할 |
|---|---|
| [`@gajae-gateway/protocol`](packages/protocol) | 버전 관리되는 NDJSON 프레임, 기능 협상, 정규 `origin` 타입 |
| [`@gajae-gateway/sdk`](packages/sdk) | 게이트웨이 Unix 도메인 소켓 / stdio 클라이언트 SDK |
| [`@gajae-gateway/cli`](packages/cli) | 운영자 CLI (`status`, `chat`, `sessions`, `monitors`, `work`, `ops`, `services`) |
| [`@gajae-gateway/images`](packages/images) | 제한된 이미지 다운로드·검증 및 PNG/JPEG 변환 |
| `@gajae-gateway/gateway` | 핵심 데몬: SQLite 저장소, 턴 엔진, 전송 아웃박스, 메모리, 모니터, 워크레인, `gjc`/`agy` 백엔드 |
| `@gajae-gateway/adapter-slack` | Slack Socket Mode 수신, mrkdwn·파일 전송, 리액션 상태 표시, 누락 메시지 복구 |
| `@gajae-gateway/adapter-discord` | Discord 수신·전송, 입력 표시, 리액션 상태 표시, 음성·미디어 지원 |
| `@gajae-gateway/adapter-telegram` | Telegram 수신 및 HTML 렌더링 전송, 사진·문서 첨부 |
| `@gajae-gateway/admin` | 선택적 로컬 운영자 웹 콘솔 (`gajaeway-admin serve`) |
| `@gajae-gateway/home` · `log` · `subsession` · `conformance` | 홈 디렉토리 프로세스 lease, 구조화 로깅, 런타임 경계, 프로토콜 적합성 테스트 |

## 개발

```sh
bun install
bun run build      # dist/ 아래 6개 단독 실행 바이너리 빌드
bun test packages  # 전체 패키지 및 적합성 테스트 실행
```

프로덕션 호스트는 소스 체크아웃이 아니라 `dist/`의 컴파일된 바이너리를 실행합니다.

<details>
<summary><strong>릴리즈 엔지니어링 · npm 패키지 게시 · CI/CD</strong></summary>

### 패키지 게시

`@gajae-gateway/protocol`, `@gajae-gateway/images`, `@gajae-gateway/sdk`, `@gajae-gateway/cli`는 `@gajae-gateway` 스코프로 npm에 게시되는 독립 패키지입니다. 각 패키지는 Bun으로 `dist/*.js` ESM 번들을 생성하고 `tsc --emitDeclarationOnly`로 `.d.ts`를 출력합니다. 패킹은 `workspace:*` 의존성을 실제 버전으로 치환하는 `bun pm pack`을 사용합니다.

`scripts/release-packages.ts`는 의존성 순서(`protocol` → `images` → `sdk` → `cli`)로 릴리스를 진행합니다:

```sh
bun run release:dry-run   # 각 패키지 빌드 후 dist-packed/에 패킹 (레지스트리 미접근)
bun run release:publish   # 빌드·패킹 후 npm publish (비-latest 태그는 --tag <name>)
```

### CI/CD

[`ci.yml`](.github/workflows/ci.yml)은 `main` 푸시·PR, `v*` 태그, 일일 실행을 담당합니다. [`dev-ci.yml`](.github/workflows/dev-ci.yml)은 `dev` 푸시 및 `main` 이외 브랜치 대상 PR을 검증하며, 스택 PR은 현재 `dev` 팁 기준으로 해석합니다. 두 워크플로우 모두 macOS arm64, Linux x64, Linux arm64에서 워크플로우 검사, Biome, `tsc --noEmit`, `bun test packages/`, 벤치마크 게이트를 실행합니다.

[`release.yml`](.github/workflows/release.yml)은 `v*.*.*` 태그 푸시(또는 수동 `workflow_dispatch`) 시 검증을 통과한 뒤 npm OIDC 신뢰 게시로 4개 패키지를 배포하고, 플랫폼별 6개 바이너리를 빌드해 GitHub 릴리스를 생성합니다.

</details>

## 라이선스

Copyright (C) 2026 Yeachan Heo. [GNU Affero General Public License v3.0](LICENSE) 라이선스를 따릅니다.

<sub>브랜드 아트워크 안내: <a href="assets/NOTICE.md">assets/NOTICE.md</a></sub>
