# E-commerce com Transactional Outbox Pattern

![Java](https://img.shields.io/badge/Java-21-ED8B00?logo=openjdk&logoColor=white)
![Spring Boot](https://img.shields.io/badge/Spring%20Boot-4.x-6DB33F?logo=springboot&logoColor=white)
![Apache Kafka](https://img.shields.io/badge/Apache%20Kafka-231F20?logo=apachekafka&logoColor=white)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-17-4169E1?logo=postgresql&logoColor=white)
![Avro](https://img.shields.io/badge/Avro-Schema%20Registry-0E7BB5)
![Docker](https://img.shields.io/badge/Docker-Compose-2496ED?logo=docker&logoColor=white)

E-commerce simplificado, composto por **3 microsserviços** (`orders`, `stock` e `notification`) que se comunicam por eventos no Apache Kafka. O projeto demonstra, de ponta a ponta, como manter a consistência entre serviços com **bancos independentes**, sem transações distribuídas, usando **Transactional Outbox**, **Inbox (consumidor idempotente)** e **Saga coreografada**.

> Projeto de estudo. Ele prioriza mostrar cada mecanismo funcionando e falhando de forma visível. Veja [Limitações e próximos passos](#limitações-e-próximos-passos) antes de levar qualquer parte para produção.

## Sumário

- [Visão geral](#visão-geral)
- [Arquitetura](#arquitetura)
- [Fluxo do processo](#fluxo-do-processo)
- [Como executar](#como-executar)
- [Testando a resiliência](#testando-a-resiliência)
- [O padrão: Transactional Outbox](#o-padrão-transactional-outbox)
- [Contratos Avro e Schema Registry](#contratos-avro-e-schema-registry)
- [Estrutura do repositório](#estrutura-do-repositório)
- [Referências](#referências)

## Visão geral

Um cliente faz um pedido. O sistema reserva o estoque, confirma ou cancela o pedido e avisa o cliente por e-mail. Cada etapa pertence a um serviço diferente, com banco próprio, e a coordenação acontece apenas por eventos.

| Serviço | Responsabilidade | Banco | Porta |
|---|---|---|---|
| `orders` | Recebe pedidos (REST), mantém o estado do pedido e publica seus eventos via Outbox | PostgreSQL `orders` (`5433`) | `8090` |
| `stock` | Reserva o estoque quando um pedido é criado e informa o resultado | PostgreSQL `stock` (`5434`) | `8091` |
| `notification` | Envia o e-mail de confirmação ou de cancelamento | PostgreSQL `notification` (`5435`) | `8092` |

Infraestrutura (Docker Compose):

| Componente | Função | Endereço |
|---|---|---|
| Apache Kafka (KRaft) | Broker de mensagens | `localhost:9092` |
| Schema Registry | Guarda os contratos Avro | `http://localhost:8081` |
| Mailpit | Servidor SMTP de laboratório e interface web | SMTP `1025`, interface `http://localhost:8025` |

**Padrões utilizados:** Transactional Outbox, Inbox (Idempotent Consumer), Saga coreografada, Idempotency-Key na API, Dead Letter Topic e contratos Avro com Schema Registry.

## Arquitetura

<img width="1770" height="642" alt="image" src="https://github.com/user-attachments/assets/c2ec1aaa-12ca-48d8-911b-86dedb59f7e7" />

Cada serviço grava apenas no próprio banco. O único canal entre eles é o Kafka.

## Fluxo do processo

| # | Quem | O que acontece |
|---|---|---|
| 1 | Cliente | Envia `POST /orders` com o cabeçalho `Idempotency-Key` |
| 2 | `orders` | Em **uma transação**: grava a chave de idempotência, o pedido (`CREATED`) e o evento `OrderCreated` na tabela `outbox_events`. Responde `201` |
| 3 | `orders` (relay) | Lê os eventos pendentes da outbox |
| 4 | `orders` (relay) | Converte o evento para Avro, publica no tópico `orders` e **espera o ack** do Kafka. Só então marca o evento como publicado |
| 5 | `stock` | Recebe o `OrderCreated` |
| 6 | `stock` | Em **uma transação**: registra o evento na inbox e reserva o estoque de todos os itens (tudo ou nada). O resultado é `RESERVED` ou `REJECTED` |
| 7 | `stock` | Publica `StockReserved` ou `StockRejected` no tópico `stock-events` |
| 8 | `orders` | Recebe o resultado do estoque |
| 9 | `orders` | Em **uma transação**: registra na inbox, muda o status (`CREATED` → `CONFIRMED` ou `CANCELLED`) e grava `OrderConfirmed` ou `OrderCancelled` na outbox |
| 10 | `orders` (relay) | Publica o novo evento no tópico `orders` |
| 11 | `notification` | Recebe `OrderConfirmed` ou `OrderCancelled` |
| 12 | `notification` | Registra a notificação como `PENDING` (a chave é o `eventId`, o que a torna a inbox) |
| 13 | `notification` | Um agendador pega uma notificação pendente por vez |
| 14 | `notification` | Envia o e-mail e marca como `SENT`. Se falhar, tenta de novo com espera crescente e, no limite, marca `FAILED` |

O sistema é **eventualmente consistente**: o pedido nasce `CREATED` e muda de estado quando o resultado do estoque chega, normalmente em poucos segundos.

**Estados do pedido** (a máquina de estados da saga):

```mermaid
stateDiagram-v2
    [*] --> CREATED: POST /orders
    CREATED --> CONFIRMED: StockReserved
    CREATED --> CANCELLED: StockRejected
    CONFIRMED --> [*]
    CANCELLED --> [*]
```

A transição só acontece se o pedido ainda estiver em `CREATED`. Um evento repetido ou conflitante não altera um pedido já finalizado.

**Eventos e tópicos:**

| Tópico | Evento | Produtor | Consumidor |
|---|---|---|---|
| `orders` | `OrderCreated` | `orders` | `stock` |
| `orders` | `OrderConfirmed` | `orders` | `notification` |
| `orders` | `OrderCancelled` | `orders` | `notification` |
| `stock-events` | `StockReserved` | `stock` | `orders` |
| `stock-events` | `StockRejected` | `stock` | `orders` |

Mensagens que não podem ser processadas vão para tópicos de mensagens mortas (*dead letter topics*): `orders.DLT` (falhas do `stock`), `stock-events.DLT` (falhas do `orders`) e `orders.notification.DLT` (falhas do `notification`).

## Como executar

### Pré-requisitos

- Docker e Docker Compose
- JDK 21 e Maven (ou o Maven Wrapper incluído em cada serviço)

### 1. Subir a infraestrutura

Na raiz do repositório:

```bash
docker compose up -d
docker compose ps
```

Aguarde todos os contêineres ficarem `running`. Confirme que o Schema Registry responde (a lista de contratos começa vazia):

```bash
curl localhost:8081/subjects
# []
```

### 2. Subir os serviços

Em três terminais, um por serviço:

```bash
cd orders        && ./mvnw spring-boot:run
cd stock         && ./mvnw spring-boot:run
cd notification  && ./mvnw spring-boot:run
```

No primeiro start de cada serviço, o Flyway cria as tabelas. O `stock` já nasce com estoque e o `notification` com clientes (veja abaixo). Os tópicos do Kafka são criados pelos próprios serviços.

**Dados iniciais:**

| Estoque (`stock_items`) | Quantidade |
|---|---|
| `CAMISETA-P` | 100 |
| `BONE-AZUL` | 50 |

| Cliente (`customers`) | `customerId` | E-mail |
|---|---|---|
| Ana | `6f1d2c3b-1111-4a2b-9c3d-000000000001` | `ana@exemplo.com` |
| Bruno | `8f1d2c3b-1111-4a2b-9c3d-000000000001` | `bruno@exemplo.com` |

### 3. Fazer um pedido

```bash
cat > pedido.json <<'EOF'
{
  "customerId": "6f1d2c3b-1111-4a2b-9c3d-000000000001",
  "items": [
    { "sku": "CAMISETA-P", "quantity": 2, "unitPrice": 49.90 },
    { "sku": "BONE-AZUL", "quantity": 1, "unitPrice": 79.90 }
  ]
}
EOF

curl -i -X POST localhost:8090/orders \
  -H "Content-Type: application/json" \
  -H "Idempotency-Key: pedido-001" \
  -d @pedido.json
```

A resposta é `201` com o pedido em `CREATED` e o cabeçalho `Idempotent-Replayed: false`.

### 4. Acompanhar o resultado

```bash
# o status muda para CONFIRMED em poucos segundos (use o "id" devolvido no passo anterior)
curl localhost:8090/orders/<id-do-pedido>
```

- **E-mail:** abra `http://localhost:8025`. A mensagem "Pedido confirmado" aparece na caixa do Mailpit.
- **Contratos:** `curl localhost:8081/subjects` lista os schemas registrados.
- **Mensagens no Kafka**, já decodificadas pelo Avro:

  ```bash
  docker exec schema-registry kafka-avro-console-consumer \
    --bootstrap-server kafka:29092 --topic orders --from-beginning \
    --property print.key=true \
    --property schema.registry.url=http://schema-registry:8081
  ```

**Caminho de cancelamento:** repita o pedido com outra chave (`Idempotency-Key: pedido-002`) e `"quantity": 1000`. O estoque rejeita, o pedido vira `CANCELLED` e o e-mail "Pedido cancelado" traz o motivo.

### 5. Inspecionar os bancos

```bash
# orders
docker exec -it postgres-orders psql -U lab -d orders
#   SELECT id, event_type, published_at, attempts, last_error FROM outbox_events;
#   SELECT idempotency_key, order_id FROM idempotency_keys;

# stock
docker exec -it postgres-stock psql -U lab -d stock
#   SELECT * FROM stock_items;
#   SELECT order_id, status, reason FROM stock_reservations;

# notification
docker exec -it postgres-notification psql -U lab -d notification
#   SELECT event_id, type, status, attempts, last_error FROM notifications;
```

No Git Bash do Windows, prefixe os comandos interativos com `winpty`.

### 6. Encerrar

```bash
docker compose down        # para os contêineres e mantém os dados
docker compose down -v     # para e apaga todos os dados e tópicos (recomeço limpo)
```

## Testando a resiliência

Cada cenário abaixo exercita um dos mecanismos do projeto.

| # | Cenário | Resultado esperado |
|---|---|---|
| 1 | Repetir o mesmo `POST` com a mesma `Idempotency-Key` | `201`, o **mesmo** `id`, `Idempotent-Replayed: true`. Continua existindo um único pedido e um único evento |
| 2 | Reusar a chave com um pedido diferente | `422` |
| 3 | Cinco requisições simultâneas com a mesma chave | Todas respondem `201`, mas só um pedido é criado |
| 4 | Kafka fora do ar | A API continua aceitando pedidos. Os eventos ficam pendentes na outbox e saem quando o Kafka volta |
| 5 | Servidor de e-mail fora do ar | A notificação fica `PENDING`, com tentativas e espera crescente. Quando o Mailpit volta, o e-mail sai |
| 6 | Entrega duplicada de mensagens | Os consumidores reconhecem o `eventId` e não repetem o efeito. O estoque e os e-mails não mudam |
| 7 | Mensagem inválida no tópico | O serviço não trava. A mensagem vai para a DLT |

<details>
<summary>Comandos dos cenários</summary>

**Cenário 3, requisições simultâneas:**

```bash
for i in 1 2 3 4 5; do
  curl -s -o /dev/null -w "%{http_code}\n" -X POST localhost:8090/orders \
    -H "Content-Type: application/json" -H "Idempotency-Key: corrida-001" -d @pedido.json &
done; wait
```

**Cenário 4, Kafka fora do ar:**

```bash
docker compose stop kafka
# crie 3 pedidos com chaves diferentes: a API continua respondendo 201
# no banco do orders: SELECT event_type, published_at, attempts, last_error FROM outbox_events;
docker compose start kafka
# em alguns segundos o relay publica tudo, na ordem
```

**Cenário 5, e-mail fora do ar:**

```bash
docker compose stop mailpit
# faça um pedido; no banco do notification:
#   SELECT status, attempts, next_attempt_at, last_error FROM notifications;
docker compose start mailpit
```

**Cenário 6, entrega duplicada.** Pare o serviço e reposicione o grupo de consumo para o início do tópico:

```bash
docker exec kafka kafka-consumer-groups --bootstrap-server kafka:29092 \
  --group stock-service --topic orders --reset-offsets --to-earliest --execute
```

Suba o serviço de novo. O log mostra que cada evento já foi processado, e o estoque não muda. Os grupos são `stock-service`, `orders-service` e `notification-service`.

**Cenário 7, mensagem inválida:**

```bash
docker exec -i kafka kafka-console-producer --bootstrap-server kafka:29092 --topic orders
# digite um texto qualquer e tecle Enter; depois confira a DLT:
docker exec kafka kafka-console-consumer --bootstrap-server kafka:29092 \
  --topic orders.DLT --from-beginning --property print.headers=true
```

</details>

## O padrão: Transactional Outbox

### O problema: dual write

Ao concluir uma operação de negócio, o serviço precisa fazer duas coisas: **gravar no banco** e **avisar os outros serviços por mensagem**. São dois sistemas diferentes, e não existe transação que cubra os dois. Qualquer ordem que se escolha tem uma falha possível:

| Ordem | O que pode dar errado |
|---|---|
| Grava e depois publica | O serviço cai entre os dois passos: o dado existe, mas ninguém foi avisado |
| Publica e depois grava | O commit falha: o evento já saiu, mas descreve algo que não aconteceu |

### A solução

Em **uma mesma transação local**, a aplicação grava o dado da entidade e insere o evento, com um ID único, na tabela `outbox_events`. Ou as duas gravações são feitas, ou nenhuma. Depois, um processo em segundo plano (o *relay*) lê os eventos pendentes dessa tabela e os publica no broker, em ordem. Quando o broker confirma o recebimento (*ack*), o evento é marcado como publicado (`published_at`). Eventos publicados e antigos podem ser removidos por uma rotina de retenção.

```mermaid
sequenceDiagram
    participant API as Serviço (API)
    participant DB as PostgreSQL
    participant Relay as Relay
    participant K as Kafka

    API->>DB: BEGIN
    API->>DB: INSERT na tabela da entidade
    API->>DB: INSERT em outbox_events (eventId)
    API->>DB: COMMIT
    loop a cada 1 s
        Relay->>DB: SELECT pendentes FOR UPDATE SKIP LOCKED
        Relay->>K: publica o evento
        K-->>Relay: ack
        Relay->>DB: UPDATE published_at = now()
    end
```

O `FOR UPDATE SKIP LOCKED` permite rodar mais de uma instância do relay: cada uma pega eventos diferentes, sem bloquear a outra.

### E se a publicação falhar?

A operação de negócio **não é desfeita**: ela já foi confirmada. O evento continua pendente na tabela e é publicado em uma tentativa posterior. A cada falha, o relay incrementa `attempts` e grava `last_error`, e **interrompe o lote no primeiro erro**, para não publicar um evento mais novo antes de um mais antigo.

O custo dessa regra é o bloqueio na cabeça da fila: um evento que falha para sempre trava os que vêm depois dele. Por isso a outbox pede monitoramento (por exemplo, a idade do evento pendente mais antigo e o maior valor de `attempts`).

### Garantia de entrega: at-least-once

O padrão garante que **nenhum evento é perdido**, ao custo de que um evento possa ser publicado **mais de uma vez**. É o comportamento padrão dos brokers atuais, como Kafka e RabbitMQ. Se o relay cair entre publicar e marcar o evento como publicado, ou se o ack se perder, o evento é publicado de novo.

### Idempotência: a responsabilidade do consumidor

Como a entrega é *at-least-once*, falhas de rede e reinicializações fazem a mesma mensagem chegar mais de uma vez. Por isso o consumidor precisa ser **idempotente**: processar a mensagem várias vezes deve resultar no mesmo estado que processá-la uma só vez. As formas mais comuns:

1. **Inbox:** registrar os IDs dos eventos já processados e ignorar os repetidos. O registro e o efeito de negócio acontecem na **mesma transação**, e o offset do Kafka só é confirmado depois do commit.
2. **Operações naturalmente idempotentes:** usar um *upsert*, ou definir `status = 'CONFIRMED'`, em vez de um novo *insert*.
3. **Verificação de versão ou estado:** aplicar a mudança só se a entidade estiver na versão ou no estado esperado.

Na entrada da API, o mesmo problema aparece quando o cliente reenvia uma requisição após um timeout. Ali a defesa é o cabeçalho **`Idempotency-Key`**.

### Ordenação

A chave de cada mensagem no Kafka é o `orderId`. Mensagens com a mesma chave vão para a mesma partição, então os eventos de um mesmo pedido chegam na ordem em que foram publicados. Entre tópicos diferentes não há essa garantia, e por isso as transições de estado são protegidas (item 3 acima).

### Polling ou CDC

| Abordagem | Como funciona | Quando escolher |
|---|---|---|
| **Polling** (usada aqui) | Um agendador consulta a tabela periodicamente | Simplicidade e nenhuma infraestrutura extra. A latência é o intervalo de consulta |
| **CDC** (por exemplo, Debezium) | Lê o log de transações do banco e publica as linhas da outbox | Menor latência e menor carga no banco, mas exige Kafka Connect |

### Como o padrão foi aplicado neste projeto

| Serviço | Publicação | Consumo |
|---|---|---|
| `orders` | **Outbox** com relay (`FOR UPDATE SKIP LOCKED`, ack antes de marcar, para no primeiro erro) | **Inbox** (`processed_events`) e transição de status protegida (`WHERE status = 'CREATED'`) |
| `stock` | Publica a decisão após o commit, com `eventId` determinístico. Ao detectar uma duplicata, **republica** a decisão guardada, em vez de ignorá-la | **Inbox** (`processed_events`) na mesma transação da reserva |
| `notification` | Não publica eventos | A tabela `notifications` é a **inbox e a fila de envio**: tentativas, espera crescente e limite. O e-mail é um efeito fora do banco, então há uma janela estreita em que ele pode sair duas vezes (se o serviço cair depois do SMTP aceitar e antes de o banco marcar `SENT`) |

### Outbox e saga: duas camadas diferentes

A **saga coreografada** define *quem reage a quê*: `orders` → `stock` → `orders` → `notification`, sem coordenador central. A **outbox** resolve *como cada evento sai de forma confiável*. Uma saga sem outbox funciona no diagrama e falha na primeira queda entre o commit e o envio. A compensação aqui é semântica: quando o estoque rejeita, o pedido é cancelado, e não revertido.

## Contratos Avro e Schema Registry

Os eventos trafegam em **Avro binário**, e o schema de cada evento fica registrado no Schema Registry. O produtor não consegue publicar uma mensagem que quebre o contrato, e o consumidor sabe exatamente o que está lendo.

- **Um schema por tipo de evento**, registrado com a estratégia `TopicRecordNameStrategy` (subject `<tópico>-<nome completo do registro>`). O tópico `orders` carrega três tipos, e a estratégia padrão (um subject por tópico) rejeitaria o segundo.
- **Quem escreve é o dono do contrato.** Os schemas ficam em `src/main/avro/produced/`. Quem apenas lê guarda, em `src/main/avro/consumed/`, uma **cópia reduzida**, só com os campos de que precisa. O Avro resolve a diferença entre o schema de quem escreveu e o de quem lê, então o produtor pode adicionar campos com valor padrão sem quebrar nem recompilar os consumidores.
- **Compatibilidade `BACKWARD`** (padrão do Schema Registry): o registro recusa (`409`) um schema que quebre a leitura dos dados antigos.
- **Mensagens ilegíveis** não travam o consumo: o desserializador é envolvido por um `ErrorHandlingDeserializer`, e o registro problemático segue para a DLT.

No laboratório, o produtor registra os schemas sozinhos (`auto.register.schemas=true`). Em produção, o registro deve ser feito pelo pipeline, com verificação de compatibilidade antes do deploy.

## Estrutura do repositório

```
.
├─ docker-compose.yml          # Kafka, Schema Registry, 3 PostgreSQL e Mailpit
├─ orders/
│  └─ src/main/
│     ├─ avro/{produced,consumed}/
│     ├─ java/com/example/orders/
│     │  ├─ controller/  service/  repository/  model/
│     │  ├─ listener/    mapper/   scheduler/    exception/  config/
│     └─ resources/db/migration/
├─ stock/
│  └─ src/main/{avro,java/com/example/stock,resources/db/migration}
├─ notification/
│  └─ src/main/{avro,java/com/example/notification,resources/db/migration}
└─ README.md
```

## Referências

- [Transactional Outbox](https://microservices.io/patterns/data/transactional-outbox.html), de Chris Richardson (microservices.io)
- [Saga](https://microservices.io/patterns/data/saga.html), de Chris Richardson (microservices.io)
- [Outbox Event Router](https://debezium.io/documentation/reference/stable/transformations/outbox-event-router.html), documentação do Debezium
- *Designing Data-Intensive Applications*, de Martin Kleppmann (evolução de schema, entrega e idempotência)
- *Microservices Patterns*, de Chris Richardson
