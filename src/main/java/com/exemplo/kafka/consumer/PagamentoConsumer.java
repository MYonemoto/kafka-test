package com.exemplo.kafka.consumer;

import com.exemplo.kafka.model.Pedido;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.DltHandler;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.annotation.RetryableTopic;
import org.springframework.kafka.retrytopic.TopicSuffixingStrategy;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.retry.annotation.Backoff;
import org.springframework.stereotype.Service;

/**
 * Consumer de Pagamento com retry automático e Dead Letter Queue.
 *
 * @RetryableTopic cria automaticamente tópicos de retry:
 *   pedidos               → processamento principal
 *   pedidos-retry-1000    → 1ª tentativa (após 1s)
 *   pedidos-retry-2000    → 2ª tentativa (após 2s)
 *   pedidos-retry-4000    → 3ª tentativa (após 4s)
 *   pedidos-dlt           → Dead Letter Topic (falha definitiva)
 */
@Slf4j
@Service
public class PagamentoConsumer {

    @RetryableTopic(
            attempts = "4",                          // 1 tentativa original + 3 retries
            backoff = @Backoff(
                    delay = 1000,                    // espera 1s na 1ª retry
                    multiplier = 2,                  // dobra a cada tentativa (1s, 2s, 4s)
                    maxDelay = 10000                 // máximo de 10s
            ),
            dltTopicSuffix = "-dlt",                 // nome do tópico de dead letter
            topicSuffixingStrategy = TopicSuffixingStrategy.SUFFIX_WITH_DELAY_VALUE,
            // Exceções que NÃO devem ser retentadas (vai direto para DLT)
            exclude = {IllegalArgumentException.class}
    )
    @KafkaListener(
            topics = "${app.kafka.topics.pedidos}",
            groupId = "group-pagamento"
    )
    public void processar(
            Pedido pedido,
            @Header(KafkaHeaders.RECEIVED_TOPIC) String topico,
            @Header(KafkaHeaders.RECEIVED_PARTITION) int particao,
            @Header(KafkaHeaders.OFFSET) long offset) {

        log.info("[PAGAMENTO] Processando → tópico={}, partição={}, offset={}",
                topico, particao, offset);
        log.info("[PAGAMENTO] Pedido: {}", pedido);

        // Lança exceção para simular falha e acionar o retry
        if (pedido.getValorTotal() > 5000) {
            throw new RuntimeException("Limite de crédito excedido (simulado)");
        }

        if (pedido.getClienteId() == null) {
            // Esta exceção vai direto para DLT (está em `exclude`)
            throw new IllegalArgumentException("clienteId não pode ser nulo");
        }

        processarPagamento(pedido);
        log.info("[PAGAMENTO] Pagamento aprovado para pedido {}", pedido.getId());
    }

    /**
     * Chamado quando todas as tentativas se esgotam.
     * Aqui você salva no banco, envia alerta, notifica o cliente, etc.
     */
    @DltHandler
    public void handleDlt(
            Pedido pedido,
            @Header(KafkaHeaders.RECEIVED_TOPIC) String topico,
            @Header(KafkaHeaders.EXCEPTION_MESSAGE) String erroMensagem) {

        log.error("[DLT] Pedido {} chegou ao Dead Letter Topic após todas as tentativas.", pedido.getId());
        log.error("[DLT] Tópico de origem: {}", topico);
        log.error("[DLT] Último erro: {}", erroMensagem);

        // Em produção:
        // - Salvar no banco com status FALHA para análise manual
        // - Enviar e-mail/Slack para a equipe de operações
        // - Registrar métrica de alerta no Grafana
        // - Notificar o cliente que houve um problema
    }

    private void processarPagamento(Pedido pedido) {
        log.info("[PAGAMENTO] Chamando gateway de pagamento para R$ {}...",
                pedido.getValorTotal());
        // Chamada ao gateway de pagamento (Stripe, PagSeguro, etc.)
    }
}
