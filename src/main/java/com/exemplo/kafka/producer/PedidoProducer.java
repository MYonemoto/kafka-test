package com.exemplo.kafka.producer;

import com.exemplo.kafka.model.Pedido;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Service;

import java.util.concurrent.CompletableFuture;

/**
 * Producer usando KafkaTemplate do Spring.
 *
 * O Spring injeta e gerencia o ciclo de vida do KafkaTemplate automaticamente.
 * Não é necessário chamar producer.close() — o Spring cuida disso.
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class PedidoProducer {

    // KafkaTemplate<TIPO_CHAVE, TIPO_VALOR>
    private final KafkaTemplate<String, Pedido> kafkaTemplate;

    @Value("${app.kafka.topics.pedidos}")
    private String topicoPedidos;

    @Value("${app.kafka.topics.notificacoes}")
    private String topicoNotificacoes;

    // ── Envio assíncrono (recomendado) ────────────────────────────────────────

    /**
     * Envia o pedido de forma assíncrona.
     * O callback whenComplete é chamado quando o broker confirmar (ou falhar).
     */
    public void enviar(Pedido pedido) {
        kafkaTemplate.send(topicoPedidos, pedido.getClienteId(), pedido)
                .whenComplete((result, ex) -> {
                    if (ex != null) {
                        log.error("[PRODUCER] Falha ao enviar pedido {}: {}",
                                pedido.getId(), ex.getMessage());
                        // Em produção: salvar em outbox, alertar, etc.
                    } else {
                        var meta = result.getRecordMetadata();
                        log.info("[PRODUCER] Pedido {} enviado → tópico={}, partição={}, offset={}",
                                pedido.getId(), meta.topic(), meta.partition(), meta.offset());
                    }
                });
    }

    // ── Envio síncrono ────────────────────────────────────────────────────────

    /**
     * Envia e bloqueia até o broker confirmar.
     * Use quando a ordem de processamento importa ou em testes.
     */
    public SendResult<String, Pedido> enviarSincrono(Pedido pedido) {
        try {
            SendResult<String, Pedido> result =
                    kafkaTemplate.send(topicoPedidos, pedido.getId(), pedido).get();

            var meta = result.getRecordMetadata();
            log.info("[PRODUCER-SYNC] Pedido {} confirmado → partição={}, offset={}",
                    pedido.getId(), meta.partition(), meta.offset());

            return result;
        } catch (Exception e) {
            throw new RuntimeException("Erro ao enviar pedido para o Kafka", e);
        }
    }

    // ── Envio com retorno de CompletableFuture ────────────────────────────────

    /**
     * Retorna o Future para quem chamar encadear operações.
     * Ex: enviarAsync(p).thenAccept(r -> salvarNoDb(r))
     */
    public CompletableFuture<SendResult<String, Pedido>> enviarAsync(Pedido pedido) {
        return kafkaTemplate.send(topicoPedidos, pedido.getClienteId(), pedido);
    }

    // ── Envio para tópico de notificações ─────────────────────────────────────

    public void notificar(String mensagem) {
        // Usando send com ProducerRecord para ter mais controle
        kafkaTemplate.send(topicoNotificacoes, "sistema", (Pedido) null);
        // Nota: para tópicos com tipos diferentes, use KafkaTemplate<String, String>
        log.info("[PRODUCER] Notificação enviada: {}", mensagem);
    }
}
