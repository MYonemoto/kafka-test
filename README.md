# Spring Boot + Apache Kafka

## Estrutura do projeto

```
kafka-spring-demo/
├── docker-compose.yml
├── pom.xml
└── src/
    ├── main/
    │   ├── java/com/exemplo/kafka/
    │   │   ├── KafkaSpringDemoApplication.java
    │   │   ├── config/
    │   │   │   └── KafkaConfig.java          # Tópicos + consumer factories
    │   │   ├── model/
    │   │   │   └── Pedido.java               # Lombok + validações
    │   │   ├── producer/
    │   │   │   ├── PedidoProducer.java        # KafkaTemplate (async/sync)
    │   │   │   └── PedidoController.java      # REST endpoints
    │   │   └── consumer/
    │   │       ├── EstoqueConsumer.java        # Commit manual
    │   │       ├── PagamentoConsumer.java      # @RetryableTopic + DLT
    │   │       └── AnalyticsConsumer.java      # Batch listener
    │   └── resources/
    │       └── application.yml
    └── test/
        └── java/com/exemplo/kafka/
            └── PedidoProducerIntegrationTest.java  # Embedded Kafka
```

---

## Passo a passo

### 1. Subir o Kafka

```bash
docker-compose up -d
```

Acesse o Kafka UI em: http://localhost:8080

### 2. Rodar a aplicação

```bash
mvn spring-boot:run
```

A aplicação sobe na porta **8081** (para não conflitar com o Kafka UI).
Se quiser mudar, edite `application.yml`:

```yaml
server:
  port: 8081
```

### 3. Testar via HTTP

```bash
# Enviar um pedido (assíncrono)
curl -X POST http://localhost:8080/pedidos \
  -H "Content-Type: application/json" \
  -d '{
    "clienteId": "cliente-001",
    "produto": "Notebook Dell",
    "quantidade": 1,
    "valorTotal": 4299.99
  }'

# Enviar com confirmação (síncrono)
curl -X POST http://localhost:8080/pedidos/sincrono \
  -H "Content-Type: application/json" \
  -d '{
    "clienteId": "cliente-002",
    "produto": "Mouse",
    "quantidade": 2,
    "valorTotal": 159.90
  }'

# Gerar 10 pedidos de teste automaticamente
curl -X POST "http://localhost:8080/pedidos/teste?quantidade=10"

# Enviar lote
curl -X POST http://localhost:8080/pedidos/lote \
  -H "Content-Type: application/json" \
  -d '[
    {"clienteId":"c1","produto":"Teclado","quantidade":1,"valorTotal":299.0},
    {"clienteId":"c2","produto":"Monitor","quantidade":1,"valorTotal":899.0}
  ]'
```

### 4. Rodar os testes

```bash
# Testes de integração com Embedded Kafka (sem Docker)
mvn test
```

---

## Comparativo: Kafka puro vs Spring Kafka

| Responsabilidade | Kafka puro | Spring Kafka |
|---|---|---|
| Configuração | `Properties` manual | `application.yml` |
| Serialização | Classe própria com Jackson | `JsonSerializer` nativo |
| Ciclo de vida do producer | `producer.close()` manual | Spring gerencia |
| Loop de consumo | `while + poll()` manual | `@KafkaListener` |
| Commit de offset | `commitSync()` / `commitAsync()` | `Acknowledgment.acknowledge()` |
| Multi-thread | Thread pool manual | `setConcurrency(n)` |
| Retry | Implementar do zero | `@RetryableTopic` |
| Dead Letter Queue | Implementar do zero | `@DltHandler` + tópico automático |
| Testes | Broker externo ou mock manual | `@EmbeddedKafka` |
| Criação de tópicos | CLI ou Admin manual | `@Bean NewTopic` |

---

## Tópicos criados automaticamente

| Tópico | Partições | Descrição |
|---|---|---|
| `pedidos` | 3 | Pedidos criados |
| `pagamentos` | 3 | Eventos de pagamento |
| `notificacoes` | 1 | Notificações ao cliente |
| `pedidos-retry-1000` | auto | Retry após 1s (gerado pelo @RetryableTopic) |
| `pedidos-retry-2000` | auto | Retry após 2s |
| `pedidos-retry-4000` | auto | Retry após 4s |
| `pedidos-dlt` | auto | Dead Letter Topic |

---

## Consumer Groups

| Group ID | Consumer | Comportamento |
|---|---|---|
| `group-estoque` | EstoqueConsumer | Commit manual por mensagem |
| `group-estoque-auditoria` | EstoqueConsumer | Acessa ConsumerRecord completo |
| `group-pagamento` | PagamentoConsumer | Retry automático + DLT |
| `group-analytics` | AnalyticsConsumer | Batch simples |
| `group-analytics-detalhado` | AnalyticsConsumer | Batch com metadados |

Cada grupo recebe **todas** as mensagens independentemente.

---

## Checklist de produção

- [ ] `bootstrap-servers` via variável de ambiente (`${KAFKA_BOOTSTRAP_SERVERS}`)
- [ ] `replication-factor: 3` para tópicos críticos
- [ ] Monitorar consumer lag no Kafka UI ou Grafana
- [ ] Configurar `retention.ms` por tópico conforme necessidade
- [ ] Dead Letter Topic com alertas (Slack, PagerDuty)
- [ ] Usar Spring Cloud Config para configuração centralizada
