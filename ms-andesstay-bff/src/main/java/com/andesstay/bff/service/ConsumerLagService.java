package com.andesstay.bff.service;

import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.ListOffsetsResult;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;
import org.springframework.web.server.ResponseStatusException;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

@Service
public class ConsumerLagService {

    private static final int TIMEOUT_SECONDS = 10;

    @Value("${spring.kafka.bootstrap-servers}")
    private String bootstrapServers;

    @Value("${andesstay.streaming.group-id:cg-andesstay-bff-streaming}")
    private String consumerGroup;

    @Value("${andesstay.streaming.topic:andesstay-reservas-streaming}")
    private String topic;

    public record PartitionLag(
            int partition,
            Long currentOffset,
            long logEndOffset,
            Long lag
    ) {}

    public record ConsumerLagResponse(
            String consumerGroup,
            String topic,
            long totalLag,
            boolean allPartitionsCommitted,
            List<PartitionLag> partitions
    ) {}

    public ConsumerLagResponse getConsumerLag() {

        Map<String, Object> config = new HashMap<>();

        config.put(
                AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG,
                bootstrapServers
        );

        try (AdminClient admin = AdminClient.create(config)) {

            // Obtener offsets confirmados del grupo consumidor.
            Map<TopicPartition, OffsetAndMetadata> committedOffsets =
                    admin.listConsumerGroupOffsets(consumerGroup)
                            .partitionsToOffsetAndMetadata()
                            .get(TIMEOUT_SECONDS, TimeUnit.SECONDS);

            // Obtener información de las particiones del tópico.
            Map<String, TopicDescription> descriptions =
                    admin.describeTopics(List.of(topic))
                            .allTopicNames()
                            .get(TIMEOUT_SECONDS, TimeUnit.SECONDS);

            TopicDescription description = descriptions.get(topic);

            if (description == null) {
                throw new IllegalStateException(
                        "No se encontró el tópico: " + topic
                );
            }

            // Solicitar el último offset disponible de cada partición.
            Map<TopicPartition, OffsetSpec> requests = new HashMap<>();

            description.partitions().forEach(partition -> {

                TopicPartition tp = new TopicPartition(
                        topic,
                        partition.partition()
                );

                requests.put(tp, OffsetSpec.latest());
            });

            Map<TopicPartition, ListOffsetsResult.ListOffsetsResultInfo>
                    latestOffsets =
                    admin.listOffsets(requests)
                            .all()
                            .get(TIMEOUT_SECONDS, TimeUnit.SECONDS);

            List<PartitionLag> partitions = new ArrayList<>();

            long totalLag = 0;

            boolean allPartitionsCommitted = true;

            // Calcular Consumer Lag por partición.
            for (TopicPartition partition : requests.keySet()) {

                OffsetAndMetadata committed =
                        committedOffsets.get(partition);

                ListOffsetsResult.ListOffsetsResultInfo latest =
                        latestOffsets.get(partition);

                if (latest == null) {
                    throw new IllegalStateException(
                            "No se pudo obtener el offset de la partición "
                                    + partition.partition()
                    );
                }

                long logEndOffset = latest.offset();

                Long currentOffset = committed != null
                        ? committed.offset()
                        : null;

                Long lag = null;

                if (currentOffset != null) {

                    lag = Math.max(
                            0L,
                            logEndOffset - currentOffset
                    );

                    totalLag += lag;

                } else {

                    allPartitionsCommitted = false;
                }

                partitions.add(
                        new PartitionLag(
                                partition.partition(),
                                currentOffset,
                                logEndOffset,
                                lag
                        )
                );
            }

            // Ordenar las particiones.
            partitions.sort(
                    Comparator.comparingInt(PartitionLag::partition)
            );

            return new ConsumerLagResponse(
                    consumerGroup,
                    topic,
                    totalLag,
                    allPartitionsCommitted,
                    partitions
            );

        } catch (InterruptedException e) {

            Thread.currentThread().interrupt();

            throw new ResponseStatusException(
                    HttpStatus.SERVICE_UNAVAILABLE,
                    "Consulta de Consumer Lag interrumpida",
                    e
            );

        } catch (ExecutionException | TimeoutException e) {

            throw new ResponseStatusException(
                    HttpStatus.SERVICE_UNAVAILABLE,
                    "No fue posible consultar Consumer Lag en Kafka",
                    e
            );
        }
    }
}
