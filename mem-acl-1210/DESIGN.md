# 출처 기반 메모리 열람 제한 + 로컬 세션 요약 ingest: 설계

[sionic-gajae] · 대상: gajae-way `7c70004c8` (0.5.3) 기준 · 브랜치 `work/6d656d…` (lane mem-acl-1210)

이 문서는 2026-12-10 스레드에서 정리된 최종 계약을 따른다. 기준은 Nox 계약(레코드 스키마, 단일 판정점, withheld), Nox의 최종 UX 규칙(자동 ingest는 owner 전용, 승인 요청에서 project grant 발급, 전역 자동 공유 없음, 출처 라벨, 코드 제거), Alpaca 1·2차 요구(asker/audience는 런타임이 주입, audience 전원 기준 판정)다. 심세원님이 제안한 '질문 시 DM 승인'은 보조 경로이며 인터페이스만 정의했다.

---

## 1. 현황 조사 (HEAD `7c70004c8`)

### 1.1 쓰기 경로
| 단계 | 위치 | 내용 |
|---|---|---|
| 턴 종료 캡처 | `packages/gateway/src/server/server.ts` 의 onTerminal (브랜치 기준 ~4440–4475) | `runtime.memory.enqueue({kind:"daily_capture", originRefJson, userText, replyText})`. 사람 발신자 정보(`engagement.authorId`)는 **전달되지 않았다**. |
| 기타 캡처 | 같은 파일 ~3790/3860 (cross-session wake/watch 감사), ~4220 (`post` 다른 자리에서 게시) | 위와 같은 형태 |
| 내구 큐 | `packages/gateway/src/memory/closure.ts:124 enqueue` → `#process` → `appendDaily` (`:195`) → git commit (`Gajaeway-Mutation-Id`) | SQLite `memory_intents`가 수락 경계다. |
| 파일 기록 | `packages/gateway/src/memory/doctrine.ts:709 appendDaily`, 엔트리 포맷은 `:730` | `## <ts>` / `- origin: <OriginRef JSON>` / `- intent-id` / `- user:` / `- reply:` (각 500자). **origin만 기록**하고 owner·participants·visibility는 없다. |
| 큐레이션 | `monitors/propagate.ts:80` `memory.canonicalize` 지침 | 에이전트가 6시간마다 daily를 people/ projects/ decisions/ 같은 축 파일로 옮겨 적는다. 이때 **origin 태그도 사라진다**(출처 없는 사실로 승격). |
| recall 스니펫 | `server.ts` `inbox.addRecall` (~4422), `store/groups/inbox.ts:1357` | origin별 최근 20개를 SQLite에 평문으로 남긴다. |

### 1.2 읽기 경로
| 경로 | 위치 | 현재 필터 |
|---|---|---|
| 세션 부트스트랩 주입 | `persona/bootstrap.ts:427 buildSessionBootstrap` | daily는 **origin key가 정확히 같은 엔트리만** 넣는다(`dailyEntries` :204, `metadataMatches` :195). channel/project/task 문서는 `origin-key` 일치에 더해, 그룹이면 `bootstrap-safe: public`도 있어야 한다(`publicApproved` :200). DM 엔트리는 다른 origin에 주입되지 않는다. **이 경로는 이미 꽤 안전하다.** |
| `memory.search` RPC / `gajaeway memory search` | `server.ts:2242` → `memory/retrieve.ts:59 searchMemory` | **필터가 없다.** MEMORY.md 포인터와 모든 축 파일(daily 포함)을 BM25로 검색해 발췌를 돌려준다. 요청자 개념도 없다. |
| 에이전트 셸/파일 직접 접근 | `persona/persona.ts:46` 이 `workspace/memory → ../memory` 심링크를 만든다 | gjc 세션의 cwd가 workspace이고 셸 권한이 있어 `cat memory/daily/*.md`가 그대로 된다. 게이트웨이와 **같은 OS uid**라서 권한 분리가 없다. `guard/action-guard.ts`는 rm 하한만 막고 읽기는 막지 않는다. |
| 시스템 프롬프트 규칙 | `server.ts:5050` | "다른 origin 엔트리는 배경지식으로만 써라". **프롬프트 규칙일 뿐, 강제력은 없다.** |

### 1.3 origin과 participants
- `OriginRef`(`protocol/src/origin.ts`)에는 platform, kind(dm/channel/thread/topic/…), conversationId, parentId, peerId(DM)가 있다. **공개/비공개 구분은 없다.** 예외는 Discord thread의 `threadVisibility`뿐이다. Slack 채널이 private인지는 origin만으로 알 수 없다.
- 발신자: 인바운드 `engagement.authorId / authorIsBot / authorName` (`server.ts` ~3400 파싱)은 어댑터가 플랫폼 이벤트에서 채운 **검증된 값**이다.
- DM 참여자: `peerId`(사람 1명) + 봇.
- 채널 멤버: 지금은 얻을 수 있는 지점이 없다. Slack 어댑터 API 허용목록(`adapter-slack/src/api.ts:169`)에 `conversations.info`는 있다(`is_private` 판별 가능). `conversations.members`는 **없다**. 멤버 스냅샷을 쓰려면 어댑터에 메서드를 추가하고 engagement로 실어 보내야 한다.

---

## 2. 핵심 난점: 셸 우회

조회 API에 필터를 달아도, **에이전트가 같은 uid로 셸을 쓰는 한 저장소를 직접 읽으면 우회된다.** 이 구조는 프롬프트로도 코드 필터로도 막을 수 없다. 현재 우회 경로는 다음과 같다.

1. `cat ~/.gajaeway/memory/daily/*.md`. 평문이며 모든 origin이 섞여 있다.
2. people/ projects/ 같은 축 파일. 큐레이션 과정에서 origin 없이 승격된 사실이다.
3. `sqlite3 gateway.db 'select * from recall_snippets'`, gjc 세션 transcript(`~/.gjc/...`).
4. 게이트웨이 소켓에 직접 RPC(`memory.search`).

### 2.1 대안 비교
| 방안 | 막는 것 | 못 막는 것 | 비용 |
|---|---|---|---|
| A. 조회 API 필터만 | 4번 일부 | 1·2·3 모두 | 낮음. 단독으로는 무의미하다 |
| B. 출처별 디렉터리 분리 + 턴별 마운트(샌드박스/bind mount) | 턴 sandbox 밖 파일 | 같은 uid의 비샌드박스 경로, macOS에서 턴별 mount 구현 난이도 | 높음(gjc 런처 개조) |
| C. **암호화 저장소(키는 조회 경로에서만 해제)** | 디스크 평문 노출(1·2의 레코드 대응분), git/백업/동기화 사본, 회수(crypto-shred) | **같은 uid라면 키 파일·게이트웨이 env를 읽을 수 있다** | 중간 |
| D. **저장소·키를 에이전트 uid 밖 서비스로(별도 OS 사용자 `gajae-memory`, 에이전트는 소켓 API만)** | 1·2·3의 레코드분, 키 탈취 | 소켓 인증이 약하면 4번 | 중간~높음(운영 계정 하나 추가) |

### 2.2 권고
**C + D를 단계적으로 적용**한다.
- 1단계(이 PR): C. 레코드를 AES-256-GCM으로 레코드별 DEK 암호화하고, DEK는 마스터키로 봉인한다. 키 파일과 레코드 디렉터리가 `workspace/`·`memory/` 안에 있으면 **열기를 거부**한다. 디스크와 git에 평문이 없고, 회수는 crypto-shred로 한다.
- 2단계(후속): D. 레코드 저장소, 마스터키, 오너 토큰을 **별도 OS 사용자**(`gajae-memory`, 0700) 소유로 옮긴다. 게이트웨이는 그 사용자의 소켓 데몬에 위임한다. 이렇게 해야 "에이전트 셸에서 키를 읽는다"는 남은 우회가 닫힌다.
- **숨기지 않는 사실**: 1단계만 적용한 상태에서는 에이전트가 같은 uid이므로 `GAJAEWAY_MEMORY_KEY_FILE` 경로를 찾아 키를 읽고 직접 복호화할 수 있다. 테스트 5("셸에서 raw 저장소 cat → 평문 0건")는 **저장소 바이트** 기준으로 통과한다. 하지만 "키까지 탈취한 공격자"는 막지 못한다. 또 기존 Markdown 코퍼스(daily/축 파일)는 **여전히 평문**이다. 이 PR은 새 저장소를 추가할 뿐 기존 캡처를 대체하지 않는다(4절 마이그레이션 참조).

---

## 3. 프로토타입 계약 (구현됨)

### 3.1 레코드 (`packages/gateway/src/memory/records.ts`)
```
MemoryRecord { id, owner, created_at, source{kind: public_channel|private_channel|dm|local, id},
               participants_snapshot[uid], body, refs[], project?, tool?, owner_name? }
```
- visibility는 저장하지 않고 source에서 유도한다.
- owner는 정확히 1명이다(`platform:uid`, 예: `slack:U123`).
- participants_snapshot은 **정보용일 뿐 권한을 주지 않는다**. DM 참여자라고 자동으로 허용되지 않는다.
- 캡처 쓰기: `closure.ts #writeRecord`. 턴에 검증된 사람 발신자가 있고 저장소가 설정돼 있으면 intent id를 레코드 id로 써서 기록한다(복구 시 같은 레코드를 덮어쓴다). **쓰기 경로에는 판정이 없다.**
- 공개 여부를 모르는 채널/스레드는 `private_channel`로 기록한다(fail-closed). 공개 채널 레코드가 실제보다 덜 보이는 쪽으로 틀린다.

### 3.2 단일 판정점: `viewBasis(audience, record, grants, now)` / `canView`
```
audience = members[] 전원이 owner                     → owner
source.kind == public_channel                          → public
audience == none (사람 발신자 없음)                     → 미노출
audience == org  (공개 채널, 멤버 모르는 그룹)           → owner의 "*" grant가 있을 때만
audience == members[]                                   → 전원이 (owner 이거나 유효 grant 보유) 일 때만
grant 유효 = granted_by==record.owner ∧ now<expires_at ∧ (asker==reader ∨ "*")
             ∧ (scope.record_id==id ∨ (scope.owner==owner ∧ scope.project==record.project))
```
- 레코드 본문이 저장소 밖으로 나가는 경로는 `RecordStore.recall()` 하나뿐이다. 모든 레코드가 `viewBasis`를 통과해야 한다.

### 3.3 asker/audience는 런타임이 주입 (Alpaca 1·2차)
- `memory/asker.ts`. `audienceForTurn(origin, authorId, authorIsBot, laneReport, members?)`는 게이트웨이가 **검증된 trigger author**로 계산한다.
  - DM: `members=[발신자]`
  - 그룹 + 멤버 목록 있음: `members=[그 시점 멤버 전원]`
  - 그룹 + 멤버 모름 / 공개 채널: `org`(조직 전체로 취급)
  - **봇·레인 보고·크론/모니터·work 레인·loopback 턴: `none`**. 결정: owner 기준이 아니라 **fail-closed**다. 공개 레코드만 보인다. 사람 독자가 없는 무인 턴을 위해 누군가의 비공개 기억을 열 이유가 없기 때문이다.
- `TurnAudienceRegistry.mint(audience)`: 턴마다 불투명 토큰(15분 TTL)을 발급한다. 토큰은 턴 텍스트에 `gajaeway memory query --turn-token …` 안내로 들어간다(`server.ts` ~3571, 저장소가 설정된 경우만).
- `memory.query` RPC는 `turnToken`(또는 owner 자격증명)만 본다. 요청에 `asker`/`audience`가 있어도 **무시한다**. 토큰이 없으면 `none`이다.
- owner 전용 동작(ingest/approve/deny/revoke/retract/grants)은 `GAJAEWAY_MEMORY_OWNER_TOKEN_FILE`(agent root 밖이어야 함)과 상수시간 비교로 확인한다.
- **그룹 멤버 목록은 아직 주입되지 않는다**(어댑터에 `conversations.members`가 없다). 그래서 지금은 모든 그룹 턴이 `org`다. 비공개 채널에서도 grant가 `*`가 아니면 본문이 안 나간다. 과하게 닫힌 쪽이다.

### 3.4 응답 형태
`{ status: ok | not_shared | empty, records: [{record, access, label}], withheld: N, hint?: "deliver_via_dm" }`
- 걸러진 레코드의 본문·id·owner는 **절대 포함하지 않는다**. 숫자만 준다.
- `not_shared`: 일치하는 기억은 있지만 공유되지 않은 상태다. 대기·거절·만료가 **모두 같은 값**이고 사유는 없다.
- `empty`: 일치하는 것이 아예 없다.
- `deliver_via_dm`: audience 전체는 못 보지만 질문자 혼자는 볼 수 있는 레코드가 있다는 뜻이다. DM 발신은 `PrivateDeliveryPort` 인터페이스만 정의했다.
- 출처 라벨 예: `민혁님 Codex 세션(승인됨)`, `…(본인)`, `…(공개)`. 로컬 owner 조회에는 ` · owner 로컬 세션 전용`이 붙는다.

### 3.5 승인 흐름 (Nox 최종 UX)
1. 로컬 세션 종료 훅은 **묻지 않고** 자동 ingest한다. 기본 `share=none`이라 grant가 없다. 전역 '알아서 공유' 옵션은 **만들지 않는다**.
2. 다른 사람의 조회가 withheld되면 `AccessRequest{scope: project(레코드에 project가 있으면) | record, owner, asker, status: pending|approved|denied|expired}`를 owner scope당 1건 생성한다(같은 asker·scope에 pending이 있거나 30일 안에 거절된 건이 있으면 다시 만들지 않는다). pending은 3일 뒤 expired가 된다.
3. `AccessApprovalPort.promptOwner`로 owner에게 1탭 승인을 요청한다. **인터페이스만 있고, 슬랙 발신 구현은 없다.**
4. 승인(`approve`)하면 project 단위(또는 레코드 단위) grant를 발급한다(기본 30일, `revoke` 가능). 대기 중이던 asker에게 `access_granted{request_id, asker, label}` 이벤트를 보낸다(`notify` 콜백. 게이트웨이에서 채팅으로 전달하는 부분은 미구현).
5. 거절하거나 대기 중이면 asker는 `not_shared`만 받는다.
- `ingest(... share=session|project)`는 owner가 명시적으로 사전 공유하는 경로로 남겨 두었다(기본 none, 훅은 사용하지 않음).

### 3.6 로컬 세션 ingest
- `gajaeway memory ingest --source local --session <id> [--tool codex|claude-code] [--project P] [--file F]`
- `sanitizeSummary`: fenced/indented 코드블록을 제거하고, 남은 본문에 비밀값 패턴(`redactSecrets` 재사용)이 있으면 **전체를 거부**한다. 일부만 가려 저장하지 않는다. 코드를 빼고 나서 본문이 비면 거부한다. '결정과 이유만'은 요약 프롬프트가 맡는다(훅 스크립트). 이 필터는 코드·비밀만 기계적으로 보장한다.
- 훅 예시: `scripts/memory-hooks/claude-code-session-end.sh`(Claude Code `SessionEnd`), `scripts/memory-hooks/codex-with-memory.sh`(Codex에는 종료 훅이 없어 래퍼로 구현). 둘 다 transcript에서 대화 텍스트만 추출하고 tool 출력은 버린다. 요약은 "결정+이유, 코드/명령/비밀/타인 개인정보 금지" 프롬프트로 만든다. 재귀 방지 env를 두고 owner-only로 ingest한다.
- 전제: 로컬 CLI가 게이트웨이 소켓에 닿아야 한다(같은 호스트 또는 소켓 포워딩). 원격 ingest 전송은 범위 밖이다.

### 3.7 외부 유출 한계 (명시)
- 판정은 "응답이 **게시될 자리**의 독자"를 기준으로 한다. 에이전트가 owner 로컬 세션에서 받은 본문을 PR 본문, 이슈, 다른 채널, 파일로 **옮겨 적으면 막을 수 없다**. 출력 경로 전부를 audience로 모델링하지 않았기 때문이다. 라벨(`owner 로컬 세션 전용`)과 턴 안내문은 권고일 뿐이다.
- 같은 이유로, 토큰을 받은 턴에서 에이전트가 결과를 다른 대화로 handoff/post하면 그 자리의 audience는 다시 검사되지 않는다. 후속 작업: outbound 게시 경로(`post`, handoff, work report)에 "이 턴이 recall로 받은 레코드 id 집합"을 붙이고 목적지 audience로 재판정한다.
- 다른 턴의 토큰은 gjc transcript(같은 uid, 디스크)에 남는다. 15분 안이면 재사용될 수 있다. 완화책은 턴 종료 시 revoke(후속)와 2단계 uid 분리다.

---

## 4. 회수(d): 삭제/철회
| 동작 | API | 효과 | 원본 바이트 |
|---|---|---|---|
| 레코드 철회 | `memory.retract {ownerToken, recordId}` / `gajaeway memory retract <id>` (owner만) | sealed state에서 DEK를 삭제하고, 암호문 파일 `r/<id>.bin`을 unlink하고, 그 레코드 scope의 grant와 request를 삭제한다 | **레코드 저장소에서는 실제로 지운다.** DEK가 사라지므로 백업·동기화로 남은 암호문 사본도 복호화할 수 없다(crypto-shred). 단 마스터키와 **옛 sealed state를 함께 담은 백업**이 있으면 그 백업 보존기간 동안은 복원될 수 있다 → 백업 보존기간이 곧 회수 완료 시점이다. |
| grant 철회 | `memory.revoke {ownerToken, grantId}` | 다음 조회부터 바로 withheld | 해당 없음 |
| **기존 Markdown 코퍼스** | 미구현 | — | daily는 append-only 평문이고 git 이력에 남는다. 진짜로 회수하려면 working tree에서 엔트리를 제거하고, **git 이력을 재작성**(filter-repo)한 뒤 `gc --prune=now`, recall_snippets 삭제, gjc 세션 transcript 정리까지 해야 한다. 이 PR은 하지 않는다. 기존 코퍼스는 회수 불가 상태로 남는다. |

마이그레이션 방향(후속): daily 캡처의 **본문**을 레코드 저장소로 옮긴다. daily md에는 `record-id`만 남긴다. bootstrap/검색/canonicalize는 `recall()`을 거쳐 본문을 얻는다. canonicalize가 축 파일로 승격할 때도 `source`/`owner`를 유지한다. 이렇게 하면 기존 평문과 이력 문제가 신규 데이터부터 사라진다.

---

## 5. 자체 평가 (Nox 기준 a–e)
| 기준 | 판정 | 근거 / 한계 |
|---|---|---|
| (a) 기억마다 작성자 1명 | **충족(레코드 저장소)** | `owner`가 필수이고 원칙(`PRINCIPAL_RE`)을 검증한다. 캡처는 검증된 발신자가 없으면 레코드를 만들지 않는다. 기존 Markdown 코퍼스에는 여전히 owner가 없다. |
| (b) 출처를 쓸 때 기록 | **충족(레코드)** / 부분(정확도) | `source{kind,id}`와 `participants_snapshot`을 쓰기 시점에 찍는다. 다만 Slack 채널의 공개 여부와 멤버를 origin에서 몰라 `private_channel`과 발신자만 기록한다(fail-closed). |
| (c) 코드 한 지점에서 강제 | **충족(레코드 조회)** / **미충족(셸 우회 전체)** | `viewBasis`가 유일한 판정이고, audience는 런타임이 주입하며 위조는 무시된다(테스트 13). 하지만 같은 uid 셸에서 키를 읽는 우회와 기존 평문 코퍼스·`memory.search`는 여전히 열려 있다. 2단계 uid 분리와 마이그레이션 전까지 "한 지점"은 **레코드 저장소에 한해서만** 참이다. |
| (d) 진짜 회수 | **충족(레코드, 백업 보존기간 조건부)** / 미충족(Markdown) | crypto-shred로 처리한다. Markdown과 git 이력은 회수할 수 없다. |
| (e) 기록에 사람 승인 불필요 | **충족** | 쓰기 경로에 판정이 없다. 로컬 훅은 묻지 않고 자동 ingest한다. 승인은 **열람**에만 필요하다. |
