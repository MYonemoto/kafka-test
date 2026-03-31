package com.exemplo.kafka.consumer;

import com.exemplo.kafka.model.Pedido;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Service;

import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

/**
 * Consumer de Analytics que processa mensagens em lote (batch).
 *
 * Em vez de processar um Pedido por vez, recebe uma lista completa
 * do que veio no poll(). Ideal para:
 *   - Inserção em massa no banco (batch insert)
 *   - Agregações e métricas
 *   - Envio em lote para APIs externas
 */
@Slf4j
@Service
public class AnalyticsConsumer {

    // ── Batch simples: recebe List<Pedido> ───────────────────────────────────

    @KafkaListener(
            topics = "${app.kafka.topics.pedidos}",
            groupId = "group-analytics",
            containerFactory = "batchListenerContainerFactory"
    )
    public void processarLote(List<Pedido> pedidos, Acknowledgment ack) {
        if (pedidos.isEmpty()) return;

        log.info("[ANALYTICS] Lote recebido com {} pedidos", pedidos.size());

        // Processa todos de uma vez
        calcularMetricas(pedidos);

        // Commit após processar o lote inteiro
        ack.acknowledge();
        log.info("[ANALYTICS] Lote de {} pedidos processado", pedidos.size());
    }

    // ── Batch com acesso aos metadados ────────────────────────────────────────

    @KafkaListener(
            topics = "${app.kafka.topics.pedidos}",
            groupId = "group-analytics-detalhado",
            containerFactory = "batchListenerContainerFactory"
    )
    public void processarLoteDetalhado(
            List<ConsumerRecord<String, Pedido>> records,
            Acknowledgment ack) {

        log.info("[ANALYTICS-DET] Processando lote de {} registros", records.size());

        // Agrupa por partição para log
        Map<Integer, Long> porParticao = records.stream()
                .collect(Collectors.groupingBy(
                        ConsumerRecord::partition,
                        Collectors.counting()
                ));
        log.info("[ANALYTICS-DET] Distribuição: {}", porParticao);

        // Mostra range de offsets de cada partição
        porParticao.keySet().forEach(p -> {
            var da = records.stream().filter(r -> r.partition() == p).toList();
            long minOff = da.stream().mapToLong(ConsumerRecord::offset).min().orElse(0);
            long maxOff = da.stream().mapToLong(ConsumerRecord::offset).max().orElse(0);
            log.info("[ANALYTICS-DET] Partição {}: offsets {} → {}", p, minOff, maxOff);
        });

        List<Pedido> pedidos = records.stream()
                .map(ConsumerRecord::value)
                .toList();

        calcularMetricas(pedidos);
        ack.acknowledge();
    }

    // ── Lógica de analytics ──────────────────────────────────────────────────

    private void calcularMetricas(List<Pedido> pedidos) {
        double totalReceita = pedidos.stream()
                .mapToDouble(Pedido::getValorTotal)
                .sum();

        Map<String, Long> porCliente = pedidos.stream()
                .collect(Collectors.groupingBy(Pedido::getClienteId, Collectors.counting()));

        String produtoMaisVendido = pedidos.stream()
                .collect(Collectors.groupingBy(Pedido::getProduto, Collectors.counting()))
                .entrySet().stream()
                .max(Map.Entry.comparingByValue())
                .map(Map.Entry::getKey)
                .orElse("N/A");

        log.info("[ANALYTICS] ─── Métricas do Lote ───────────────────────────");
        log.info("[ANALYTICS] Total de pedidos:      {}", pedidos.size());
        log.info("[ANALYTICS] Receita total:         R$ {:.2f}", totalReceita);
        log.info("[ANALYTICS] Produto mais vendido:  {}", produtoMaisVendido);
        log.info("[ANALYTICS] Pedidos por cliente:   {}", porCliente);
        log.info("[ANALYTICS] ─────────────────────────────────────────────────");
    }
}
