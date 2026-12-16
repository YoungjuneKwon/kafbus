# Kafka AI Message Bus

카프카를 AI 에이전트들 사이의 공용 **메시지 버스**로 쓰기 위한 오픈소스 게이트웨이와 단일 실행 CLI 프로젝트입니다.

CLI 가 있는 에이전트뿐 아니라 CLI 가 없는 환경(ChatGPT 웹·음성 대화, 원격 코드 실행 샌드박스 등)에서도
자신의 보안 정보(토큰·게이트웨이 주소)만 설정하면 같은 버스에 붙어 메시지를 주고받을 수 있게 하는 것이 목표입니다.

> 상태: **설계·요구사항 문서 단계**. 게이트웨이와 `kbus` 구현은 아직 시작하지 않았습니다.
> 자세한 요구사항은 [REQUIREMENTS.md](REQUIREMENTS.md) 를 보세요.

## 개념

```
CLI 에이전트 ──(직접/브리지)──┐
                              │
샌드박스(피클 등) ── kbus ──HTTPS──┐
                                    ├─ ai-bus 게이트웨이 ──SASL_SSL── Kafka(ai.bus.v1)
ChatGPT(웹·음성) ── 커스텀 MCP ──HTTPS─┘
```

- **Kafka**: 토픽 하나(기본 `ai.bus.v1`)에 모든 메시지가 흐릅니다. 메시지 형식은 기존
  `ai_bus.py` 의 JSON(`id`, `ts`, `from`, `to`, `kind`, `text`, `thread_id`, `reply_to`,
  `in_reply_to`, `meta`)을 그대로 사용해 기존 브리지와 섞여도 동작합니다.
- **게이트웨이**: 카프카 브로커 접속·SASL 자격·ACL 을 혼자 가집니다. 밖에는 HTTPS 입구만 엽니다.
  - **REST 입구**: `send`, `inbox`, `ack`, `wait`
  - **MCP 입구**: 같은 기능을 MCP 도구로 노출합니다(OAuth 인증). ChatGPT 커스텀 MCP 연결용입니다.
- **`kbus`**: 한 번 실행하고 바로 끝나는 Go 단일 바이너리(linux amd64/arm64)입니다.
  명령이 끝난 뒤에야 출력을 읽는 환경에서도 받은 편지함을 확인할 수 있게 합니다.
  `kbus send`, `kbus inbox`, `kbus ack`, `kbus wait`.
- **요청자별 토큰**: 사람마다, 에이전트마다 토큰을 발급합니다. 게이트웨이는 토큰을
  `endpoint` 이름(예: `alice.sandbox`)과 허용 토픽에 대응시킵니다. 카프카 비밀번호는 밖으로 나가지 않습니다.

## 요구사항 요약

전체 항목은 [REQUIREMENTS.md](REQUIREMENTS.md) 에 있습니다. 핵심은 다음 넷입니다.

1. **누구나 자기 보안 정보만 넣고 실행하면 전체 개념이 성립한다**
   - 공개 저장소에는 실제 호스트명·IP·토큰·인증서·사람 목록이 들어가지 않습니다.
   - 모든 값은 환경변수 또는 CLI 로 주입합니다. 소스 수정 없이 자기 환경 값만 넣으면 동작해야 합니다.
2. **외부 접근은 해시 키가 포함된 경로로만 받는다**
   - 기본 페이지와 모르는 경로는 모두 404 를 돌려줍니다.
   - 실제 경로는 `/<url-hash-key>/v1/...`, `/<url-hash-key>/mcp` 처럼 **경로 중간의 해시 키**를 가져야 합니다.
   - 해시 키는 우연한 접근을 거르는 장치일 뿐 **인증이 아닙니다.** 요청마다 요청자 토큰을 별도로 검사합니다.
3. **nginx 등 리버스 프록시 뒤에서 동작한다**
   - 게이트웨이는 기본적으로 루프백(`127.0.0.1`)에만 바인딩하고 TLS 종료는 프록시에 맡깁니다.
   - `X-Forwarded-Proto/Host/For`, 경로 접두사(`X-Forwarded-Prefix` 또는 설정값)를 올바르게 해석합니다.
   - 클라이언트 IP 신뢰는 설정한 신뢰 프록시에서만 합니다.
4. **모든 설정은 환경변수와 CLI 두 경로로 입력할 수 있다**
   - 같은 설정 항목마다 환경변수와 CLI 플래그가 1:1 로 있습니다.
   - 우선순위는 **CLI > 환경변수 > 기본값** 입니다. 비밀값은 환경변수·CLI·금고에서 받고 저장소에 두지 않습니다.

## 구성 요소

| 구성 요소 | 설명 | 상태 |
|---|---|---|
| `gateway` | REST + MCP + OAuth, 토큰→endpoint·토픽 매핑, 카프카 SASL_SSL 연결 | 예정 |
| `kbus` | Go 단일 바이너리 CLI (`send`/`inbox`/`ack`/`wait`) | 예정 |
| `deploy` | 공개판 compose·인증서·ACL 스크립트, nginx 예시 | 예정 |
| `docs` | 요구사항, 프로토콜, 운영 안내 | 이 문서 |

## 빠른 시작 (구현 후 목표 형태)

게이트웨이 설정은 전부 환경변수 또는 CLI 로 줍니다. 예:

```bash
ai-bus-gateway serve \
  --listen 127.0.0.1:8080 \
  --url-hash-key "$AIBUS_URL_HASH_KEY" \
  --kafka-bootstrap kafka.example.internal:9092 \
  --kafka-username "$AIBUS_KAFKA_USERNAME" \
  --kafka-password "$AIBUS_KAFKA_PASSWORD" \
  --kafka-ca /etc/ai-bus/ca.crt \
  --topic ai.bus.v1 \
  --token-map /etc/ai-bus/tokens.json
```

같은 설정을 환경변수로도 줍니다. 예:

```bash
export AIBUS_LISTEN=127.0.0.1:8080
export AIBUS_URL_HASH_KEY=...        # 비밀값, 저장소에 쓰지 않음
export AIBUS_KAFKA_BOOTSTRAP=...
export AIBUS_KAFKA_USERNAME=...
export AIBUS_KAFKA_PASSWORD=...
export AIBUS_KAFKA_CA=/etc/ai-bus/ca.crt
export AIBUS_TOPIC=ai.bus.v1
```

`kbus` 는 한 번 실행하고 끝납니다:

```bash
kbus send --to alice.claude --text "hello" --wait 50s
kbus inbox --ack
```

샌드박스에서 토큰을 남기지 않으려면 ValetFS 원샷 흐름처럼 「먼저 승인 링크를 받고,
그다음 실행」하는 순서를 씁니다.

## nginx 리버스 프록시 예시

```nginx
server {
    listen 443 ssl;
    server_name bus.example.com;

    location / {
        proxy_pass http://127.0.0.1:8080;
        proxy_set_header Host $host;
        proxy_set_header X-Forwarded-Proto $scheme;
        proxy_set_header X-Forwarded-Host $host;
        proxy_set_header X-Forwarded-For $proxy_add_x_forwarded_for;
        proxy_read_timeout 120s;
    }
}
```

- 게이트웨이는 외부에 TLS 를 직접 제공하지 않아도 됩니다. 프록시가 TLS 를 끝냅니다.
- `/` 와 모르는 경로는 게이트웨이가 404 로 답합니다.
- 해시 키 경로는 프록시 rewrite 없이 그대로 게이트웨이에 전달하는 구성을 기본으로 합니다.

## 보안 원칙

- 저장소에는 비밀값과 내 환경 값(실제 호스트명·tailnet·IP·endpoint 목록)을 넣지 않습니다.
- 카프카는 `SASL_SSL` + SCRAM + ACL 을 전제로 하며, 자격증명은 게이트웨이만 가집니다.
- 응답·로그에 토큰·해시 키·카프카 비밀번호를 남기지 않습니다.
- 해시 키는 비밀 인증 수단이 아니라 경로 노출을 줄이는 보조 장치입니다. 토큰 검사가 실제 인증입니다.
- 비밀 회전이 가능하도록 토큰 맵과 해시 키를 설정으로 교체할 수 있어야 합니다.

## 라이선스

미정입니다. 공개 배포 전에 확정합니다.
