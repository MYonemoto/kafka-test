package com.exemplo.kafka.config;

import com.exemplo.kafka.model.Pedido;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.support.serializer.JsonDeserializer;
import org.springframework.util.backoff.FixedBackOff;

import java.util.HashMap;
import java.util.Map;

@Configuration
public class KafkaConfig {

    @Value("${spring.kafka.bootstrap-servers}")
    private String bootstrapServers;

    @Value("${app.kafka.topics.pedidos}")
    private String topicoPedidos;

    @Value("${app.kafka.topics.pagamentos}")
    private String topicoPagamentos;

    @Value("${app.kafka.topics.notificacoes}")
    private String topicoNotificacoes;

    // ── Criação automática de tópicos ─────────────────────────────────────────
    // Spring Admin cria os tópicos se não existirem ao iniciar a aplicação

    @Bean
    public NewTopic topicoPedidos() {
        return TopicBuilder.name(topicoPedidos)
                .partitions(3)          // 3 partições → até 3 consumers em paralelo
                .replicas(1)            // 1 réplica (dev); em prod use 3
                .build();
    }

    @Bean
    public NewTopic topicoPagamentos() {
        return TopicBuilder.name(topicoPagamentos)
                .partitions(3)
                .replicas(1)
                .build();
    }

    @Bean
    public NewTopic topicoNotificacoes() {
        return TopicBuilder.name(topicoNotificacoes)
                .partitions(1)
                .replicas(1)
                .build();
    }

    // ── Consumer Factory para commit manual ───────────────────────────────────

    @Bean
    public ConsumerFactory<String, Pedido> pedidoConsumerFactory() {
        Map<String, Object> props = new HashMap<>();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");

        JsonDeserializer<Pedido> deserializer = new JsonDeserializer<>(Pedido.class);
        deserializer.addTrustedPackages("*");
        deserializer.setUseTypeHeaders(false); // usa o tipo do @KafkaListener

        return new DefaultKafkaConsumerFactory<>(props, new StringDeserializer(), deserializer);
    }

    // ── Container Factory padrão (commit manual, 3 threads) ──────────────────

    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, Pedido> kafkaListenerContainerFactory() {
        var factory = new ConcurrentKafkaListenerContainerFactory<String, Pedido>();
        factory.setConsumerFactory(pedidoConsumerFactory());
        factory.setConcurrency(3);  // 3 threads processando partições em paralelo
        factory.getContainerProperties().setAckMode(ContainerProperties.AckMode.MANUAL_IMMEDIATE);

        // Tratamento de erros: tenta 3 vezes com intervalo de 1s antes de jogar na DLQ
        factory.setCommonErrorHandler(
                new DefaultErrorHandler(new FixedBackOff(1000L, 3L))
        );

        return factory;
    }

    // ── Container Factory para batch ─────────────────────────────────────────

    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, Pedido> batchListenerContainerFactory() {
        var factory = new ConcurrentKafkaListenerContainerFactory<String, Pedido>();
        factory.setConsumerFactory(pedidoConsumerFactory());
        factory.setBatchListener(true);   // recebe List<Pedido> em vez de Pedido
        factory.getContainerProperties().setAckMode(ContainerProperties.AckMode.MANUAL_IMMEDIATE);
        return factory;
    }
}
