package com.exemplo.kafka.producer;

import com.exemplo.kafka.model.Pedido;
import jakarta.validation.Valid;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.ResponseEntity;
import org.springframework.kafka.support.SendResult;
import org.springframework.web.bind.annotation.*;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;

/**
 * REST Controller para disparar pedidos ao Kafka via HTTP.
 *
 * Endpoints:
 *   POST /pedidos           → envia um pedido (assíncrono)
 *   POST /pedidos/sincrono  → envia e aguarda confirmação
 *   POST /pedidos/lote      → envia N pedidos em paralelo
 *   POST /pedidos/teste     → gera pedidos de exemplo automaticamente
 */
@Slf4j
@RestController
@RequestMapping("/pedidos")
@RequiredArgsConstructor
public class PedidoController {

    private final PedidoProducer producer;

    // ── POST /pedidos ─────────────────────────────────────────────────────────

    @PostMapping
    public ResponseEntity<Map<String, String>> enviar(@Valid @RequestBody Pedido pedido) {
        // Garante que o ID seja gerado aqui, não pelo cliente
        if (pedido.getId() == null) {
            pedido = Pedido.novo(
                    pedido.getClienteId(),
                    pedido.getProduto(),
                    pedido.getQuantidade(),
                    pedido.getValorTotal()
            );
        }

        producer.enviar(pedido);

        return ResponseEntity.accepted().body(Map.of(
                "id", pedido.getId(),
                "status", "ENVIADO",
                "mensagem", "Pedido aceito e enviado para processamento"
        ));
    }

    // ── POST /pedidos/sincrono ────────────────────────────────────────────────

    @PostMapping("/sincrono")
    public ResponseEntity<Map<String, Object>> enviarSincrono(@Valid @RequestBody Pedido pedido) {
        Pedido novoPedido = Pedido.novo(
                pedido.getClienteId(),
                pedido.getProduto(),
                pedido.getQuantidade(),
                pedido.getValorTotal()
        );

        SendResult<String, Pedido> result = producer.enviarSincrono(novoPedido);
        var meta = result.getRecordMetadata();

        return ResponseEntity.ok(Map.of(
                "id", novoPedido.getId(),
                "status", "CONFIRMADO",
                "topico", meta.topic(),
                "particao", meta.partition(),
                "offset", meta.offset()
        ));
    }

    // ── POST /pedidos/lote ────────────────────────────────────────────────────

    @PostMapping("/lote")
    public ResponseEntity<Map<String, Object>> enviarLote(@Valid @RequestBody List<Pedido> pedidos) {
        List<CompletableFuture<SendResult<String, Pedido>>> futures = new ArrayList<>();

        for (Pedido p : pedidos) {
            Pedido novoPedido = Pedido.novo(
                    p.getClienteId(), p.getProduto(), p.getQuantidade(), p.getValorTotal());
            futures.add(producer.enviarAsync(novoPedido));
        }

        // Aguarda todos os envios (assíncrono)
        CompletableFuture.allOf(futures.toArray(new CompletableFuture[0])).join();

        return ResponseEntity.accepted().body(Map.of(
                "enviados", pedidos.size(),
                "status", "LOTE_ACEITO"
        ));
    }

    // ── POST /pedidos/teste ───────────────────────────────────────────────────
    // Gera pedidos de exemplo para testes rápidos

    @PostMapping("/teste")
    public ResponseEntity<Map<String, Object>> gerarTeste(
            @RequestParam(defaultValue = "10") int quantidade) {

        String[] produtos = {"Notebook", "Mouse", "Teclado", "Monitor", "Headset"};
        String[] clientes = {"cliente-001", "cliente-002", "cliente-003"};

        List<String> ids = new ArrayList<>();

        for (int i = 0; i < quantidade; i++) {
            Pedido p = Pedido.novo(
                    clientes[i % clientes.length],
                    produtos[i % produtos.length],
                    (i % 3) + 1,
                    (i + 1) * 99.90
            );
            producer.enviar(p);
            ids.add(p.getId());
        }

        log.info("[TESTE] {} pedidos de teste enviados", quantidade);

        return ResponseEntity.accepted().body(Map.of(
                "enviados", quantidade,
                "ids", ids
        ));
    }
}
