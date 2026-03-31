package com.exemplo.kafka.model;

import com.fasterxml.jackson.annotation.JsonFormat;
import jakarta.validation.constraints.*;
import lombok.*;

import java.time.LocalDateTime;
import java.util.UUID;

@Data                    // gera getters, setters, equals, hashCode, toString
@Builder                 // padrão builder: Pedido.builder().produto("X").build()
@NoArgsConstructor       // construtor vazio (necessário para desserialização JSON)
@AllArgsConstructor      // construtor com todos os campos
public class Pedido {

    private String id;

    @NotBlank(message = "clienteId é obrigatório")
    private String clienteId;

    @NotBlank(message = "produto é obrigatório")
    private String produto;

    @Min(value = 1, message = "quantidade deve ser pelo menos 1")
    private int quantidade;

    @DecimalMin(value = "0.01", message = "valorTotal deve ser positivo")
    private double valorTotal;

    private String status;

    @JsonFormat(pattern = "yyyy-MM-dd'T'HH:mm:ss")
    private LocalDateTime criadoEm;

    /** Fábrica estática para criar um novo pedido com valores padrão */
    public static Pedido novo(String clienteId, String produto, int quantidade, double valorTotal) {
        return Pedido.builder()
                .id(UUID.randomUUID().toString())
                .clienteId(clienteId)
                .produto(produto)
                .quantidade(quantidade)
                .valorTotal(valorTotal)
                .status("CRIADO")
                .criadoEm(LocalDateTime.now())
                .build();
    }
}
