package com.exemplo.kafka.consumer;

import com.exemplo.kafka.model.Pedido;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Service;

/**
 * Consumer de Estoque.
 *
 * Demonstra o uso básico do @KafkaListener com:
 *  - Commit manual via Acknowledgment
 *  - Acesso aos headers/metadados da mensagem
 *  - Uso do ConsumerRecord para mais controle
 */
@Slf4j
@Service
public class EstoqueConsumer {

    // ── Listener básico ───────────────────────────────────────────────────────
    // Spring injeta o Pedido já desserializado do JSON.
    // Acknowledgment.acknowledge() faz o commit do offset.

    @KafkaListener(
            topics = "${app.kafka.topics.pedidos}",
            groupId = "group-estoque",
            containerFactory = "kafkaListenerContainerFactory"
    )
    public void consumir(
            @Payload Pedido pedido,
            @Header(KafkaHeaders.RECEIVED_PARTITION) int particao,
            @Header(KafkaHeaders.OFFSET) long offset,
            @Header(KafkaHeaders.RECEIVED_KEY) String chave,
            Acknowledgment ack) {

        log.info("[ESTOQUE] Mensagem recebida → partição={}, offset={}, chave={}",
                particao, offset, chave);
        log.info("[ESTOQUE] Pedido: {}", pedido);

        try {
            reservarEstoque(pedido);

            // Commit do offset SOMENTE após processar com sucesso
            // Se não chamar acknowledge(), o offset não é commitado
            // e a mensagem será reprocessada após rebalanceamento
            ack.acknowledge();

            log.info("[ESTOQUE] Estoque reservado e offset commitado para pedido {}",
                    pedido.getId());

        } catch (Exception e) {
            log.error("[ESTOQUE] Falha ao reservar estoque para pedido {}: {}",
                    pedido.getId(), e.getMessage());
            // NÃO chama ack.acknowledge() → mensagem será reprocessada
            // O DefaultErrorHandler tentará novamente (configurado em KafkaConfig)
            throw e; // relança para o error handler do Spring
        }
    }

    // ── Listener com ConsumerRecord (acesso completo à mensagem) ──────────────

    @KafkaListener(
            topics = "${app.kafka.topics.pedidos}",
            groupId = "group-estoque-auditoria",
            containerFactory = "kafkaListenerContainerFactory"
    )
    public void auditarComRecord(ConsumerRecord<String, Pedido> record, Acknowledgment ack) {
        log.info("[AUDITORIA] Record completo → tópico={}, partição={}, offset={}, ts={}",
                record.topic(), record.partition(), record.offset(), record.timestamp());

        // Headers customizados (se o producer tiver enviado)
        record.headers().forEach(h ->
                log.debug("  Header: {} = {}", h.key(), new String(h.value())));

        Pedido pedido = record.value();
        log.info("[AUDITORIA] Auditando pedido: {} | cliente: {} | valor: R${}",
                pedido.getId(), pedido.getClienteId(), pedido.getValorTotal());

        ack.acknowledge();
    }

    // ── Lógica de negócio ─────────────────────────────────────────────────────

    private void reservarEstoque(Pedido pedido) {
        // Simula reserva no banco de dados
        log.info("[ESTOQUE] Reservando {} unidade(s) de '{}' (pedido: {})",
                pedido.getQuantidade(), pedido.getProduto(), pedido.getId());

        // Simula falha ocasional para demonstrar retry
        if (Math.random() < 0.05) {
            throw new RuntimeException("Estoque insuficiente (simulado)");
        }
    }
}
