[English](README.en.md) · **Português**

# HookRelay

Serviço de entrega de webhooks confiável, em Java 21, Spring Boot e PostgreSQL. Um sistema produtor envia
eventos ao HookRelay, que os entrega por HTTP a cada destino cadastrado. As entregas são assinadas com
HMAC, as falhas temporárias são repetidas com backoff exponencial, e cada tentativa fica registrada. O que
esgota as tentativas vai para uma fila de falhas, de onde uma pessoa pode reenviar.

O próprio PostgreSQL é a fila: não há Kafka nem RabbitMQ. Os motivos de cada decisão estão em
[`docs/decisions.md`](docs/decisions.md).

## Como funciona

```mermaid
flowchart LR
    P[Produtor] -- "POST /events<br/>Idempotency-Key" --> I[Ingestão]
    I -- "mesma transação" --> DB[(events +<br/>deliveries PENDING)]
    W[Worker, a cada 1 s] -- "1. reserva<br/>FOR UPDATE SKIP LOCKED" --> DB
    W -- "2. POST assinado<br/>(sem transação aberta)" --> D[Destino]
    W -- "3. grava o resultado<br/>se ainda for dono da reserva" --> DB
    DB -- "2xx" --> S[SUCCEEDED]
    DB -- "5xx / 429 / timeout" --> R[PENDING + backoff]
    DB -- "4xx ou 12 tentativas" --> X[DEAD]
    X -- "POST /deliveries/{id}/retry<br/>(decisão humana)" --> R
```

1. **Ingestão:** o evento e uma entrega por destino interessado são gravados juntos. Repetir a mesma
   `Idempotency-Key` com o mesmo corpo devolve o evento original, sem criar entregas novas.
2. **Reserva:** uma transação curta pega as entregas vencidas com `SKIP LOCKED`, de modo que vários workers
   nunca peguem a mesma. Cada uma recebe um `lease_token` e um prazo (`locked_until`, 60 s).
3. **Envio:** o POST assinado sai fora de qualquer transação, com tempo total menor que o prazo da reserva.
4. **Resultado:** outra transação curta grava o resultado, mas só se o `lease_token` ainda for o do worker.
   Se um worker cair, a reserva vence e outro assume. Se o primeiro voltar depois, o resultado dele não
   sobrescreve nada.

**Garantia: pelo menos uma vez.** Um evento pode chegar mais de uma vez, por exemplo se um worker cair
depois de o destino responder. O header `webhook-id` é o mesmo em todas as tentativas, então o destino
pode descartar repetidos.

## Como rodar

Pré-requisitos: Docker. Para rodar os testes, também Java 21.

```bash
cp .env.example .env           # depois troque os dois valores (ex.: openssl rand -hex 32)
docker compose up --build      # API em http://localhost:8080
./mvnw verify                  # todos os testes (usa Testcontainers, precisa do Docker)
```

Configurações (prefixo `hookrelay.`): `delivery.max-attempts` (12), `delivery.backoff-base` (10s),
`delivery.backoff-cap` (1h), `delivery.lease` (60s), `delivery.request-timeout` (10s),
`delivery.poll-interval` (1s) e `delivery.batch-size` (10). A aplicação não sobe sem `HOOKRELAY_API_KEY`
(mínimo de 32 caracteres) ou se o timeout não for menor que a reserva.

## API

Todas as rotas exigem `Authorization: Bearer $HOOKRELAY_API_KEY`. Os erros seguem o RFC 9457
(`application/problem+json`).

```bash
H="Authorization: Bearer $HOOKRELAY_API_KEY"

# Cadastrar um destino. O "secret" aparece só nesta resposta: guarde-o no destino.
curl -s -H "$H" -H 'Content-Type: application/json' \
  -d '{"name":"billing","url":"https://example.com/webhooks","eventTypes":["order.paid"]}' \
  localhost:8080/destinations

curl -s -H "$H" localhost:8080/destinations                 # listar (sem segredos)
curl -s -H "$H" localhost:8080/destinations/{id}            # detalhar
curl -s -X PATCH -H "$H" -H 'Content-Type: application/json' \
  -d '{"active":false}' localhost:8080/destinations/{id}    # alterar só os campos enviados

# Enviar um evento: 202 na primeira vez, 200 numa repetição, 409 se a chave vier com outro corpo
curl -s -H "$H" -H 'Idempotency-Key: order-42-paid' -H 'Content-Type: application/json' \
  -d '{"type":"order.paid","payload":{"orderId":42}}' localhost:8080/events

curl -s -H "$H" localhost:8080/events/{id}                  # evento e suas entregas
curl -s -H "$H" 'localhost:8080/deliveries?status=DEAD'     # fila de falhas (page, size até 200)
curl -s -H "$H" localhost:8080/deliveries/{id}              # entrega com o histórico de tentativas
curl -s -X POST -H "$H" localhost:8080/deliveries/{id}/retry # reenviar uma entrega DEAD
```

`eventTypes` vazio, ou omitido, recebe todos os tipos de evento.

## O que o destino recebe

```http
POST /webhooks HTTP/1.1
Content-Type: application/json
webhook-id: 0b9c…            (id da entrega, igual em todas as tentativas)
webhook-timestamp: 1798761600
webhook-signature: v1,K5o…=

{"type":"order.paid","timestamp":"2027-01-01T00:00:00Z","data":{"orderId":42}}
```

Verificação no destino (formato [Standard Webhooks](https://www.standardwebhooks.com)):

```java
boolean isValid(String secret, String id, String timestamp, String body, String signatureHeader)
        throws GeneralSecurityException {
    byte[] key = Base64.getDecoder().decode(secret.substring("whsec_".length()));
    Mac mac = Mac.getInstance("HmacSHA256");
    mac.init(new SecretKeySpec(key, "HmacSHA256"));
    byte[] digest = mac.doFinal((id + "." + timestamp + "." + body).getBytes(StandardCharsets.UTF_8));
    String expected = "v1," + Base64.getEncoder().encodeToString(digest);
    // Use também: recusar se |agora - timestamp| > 5 min e descartar webhook-id já processado.
    return MessageDigest.isEqual(expected.getBytes(StandardCharsets.UTF_8),
                                 signatureHeader.getBytes(StandardCharsets.UTF_8));
}
```

## Testes

JUnit 5 com PostgreSQL real via Testcontainers e WireMock no papel do destino. Destaques:

- `DeliveryClaimerIT.twoConcurrentClaimersGetDisjointSets`: duas reservas simultâneas nunca pegam a mesma
  entrega.
- `DeliveryWorkerIT.workerCrashMidSendIsRecovered`: um worker cai, outro assume depois da reserva vencer, e
  o resultado atrasado do primeiro é descartado.
- `ResultRecorderIT.staleResultWhileNewOwnerStillSendingIsIgnored`: o `lease_token` impede que um worker
  antigo sobrescreva o atual.
- `DeliverySenderTest.slowBodyIsCutOffAtTimeout`: um destino lento não segura o worker além do prazo.

Um relógio controlável (`MutableClock`) faz o tempo avançar nos testes, sem `sleep`.

## Fora do escopo (por enquanto)

Vários clientes, `LISTEN/NOTIFY`, proteção contra SSRF, criptografia dos segredos no banco e limpeza de
dados antigos. Os detalhes estão em [`docs/decisions.md`](docs/decisions.md) (D8, D10 e D12).
