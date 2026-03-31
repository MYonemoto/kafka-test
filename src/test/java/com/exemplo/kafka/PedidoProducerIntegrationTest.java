package com.exemplo.kafka;

import com.exemplo.kafka.model.Pedido;
import com.exemplo.kafka.producer.PedidoProducer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.test.annotation.DirtiesContext;

import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Teste de integração com Kafka em memória (sem Docker).
 *
 * @EmbeddedKafka sobe um broker Kafka real dentro da JVM para os testes.
 * Nenhuma infraestrutura externa é necessária.
 */
@SpringBootTest
@DirtiesContext
@EmbeddedKafka(
        partitions = 1,
        topics = {"pedidos", "pagamentos"},
        bootstrapServersProperty = "spring.kafka.bootstrap-servers"
)
class PedidoProducerIntegrationTest {

    @Autowired
    private PedidoProducer producer;

    // Fila em memória para capturar mensagens recebidas no teste
    private static final BlockingQueue<ConsumerRecord<String, Pedido>> mensagensRecebidas =
            new LinkedBlockingQueue<>();

    // Listener de teste que captura as mensagens enviadas pelo producer
    @KafkaListener(topics = "pedidos", groupId = "group-teste")
    public void capturar(ConsumerRecord<String, Pedido> record) {
        mensagensRecebidas.add(record);
    }

    @Test
    void deveEnviarPedidoComSucesso() throws InterruptedException {
        // Arrange
        Pedido pedido = Pedido.novo("cliente-teste", "Notebook", 1, 4299.99);

        // Act
        producer.enviar(pedido);

        // Assert — aguarda a mensagem chegar (timeout de 5s)
        ConsumerRecord<String, Pedido> record =
                mensagensRecebidas.poll(5, TimeUnit.SECONDS);

        assertThat(record).isNotNull();
        assertThat(record.key()).isEqualTo(pedido.getClienteId());
        assertThat(record.value().getId()).isEqualTo(pedido.getId());
        assertThat(record.value().getProduto()).isEqualTo("Notebook");
        assertThat(record.value().getValorTotal()).isEqualTo(4299.99);
    }

    @Test
    void deveEnviarSincronoEReceberMetadados() throws InterruptedException {
        // Arrange
        Pedido pedido = Pedido.novo("cliente-002", "Mouse", 2, 159.90);

        // Act
        var result = producer.enviarSincrono(pedido);

        // Assert
        assertThat(result).isNotNull();
        assertThat(result.getRecordMetadata().topic()).isEqualTo("pedidos");
        assertThat(result.getRecordMetadata().offset()).isGreaterThanOrEqualTo(0);

        // Verifica que chegou no consumer de teste
        ConsumerRecord<String, Pedido> record =
                mensagensRecebidas.poll(5, TimeUnit.SECONDS);

        assertThat(record).isNotNull();
        assertThat(record.value().getClienteId()).isEqualTo("cliente-002");
    }
}
