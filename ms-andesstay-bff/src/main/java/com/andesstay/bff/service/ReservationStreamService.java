
package com.andesstay.bff.service;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;
import org.springframework.web.context.request.async.DeferredResult;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.Set;
import java.util.UUID;

@Service
public class ReservationStreamService {

    private static final Logger log =
            LoggerFactory.getLogger(ReservationStreamService.class);

    private static final long WAIT_MS = 15000L;

    private final Set<DeferredResult<StreamVersion>> waiting =
            new HashSet<>();

    private String version = UUID.randomUUID().toString();

    public record StreamVersion(String version) {}

    public synchronized DeferredResult<StreamVersion> waitForChange(
            String cursor) {

        DeferredResult<StreamVersion> result =
                new DeferredResult<>(WAIT_MS);

        // Primera conexión, reinicio o evento nuevo.
        if (!version.equals(cursor)) {
            result.setResult(new StreamVersion(version));
            return result;
        }

        waiting.add(result);

        result.onCompletion(() -> remove(result));
        result.onError(error -> remove(result));
        result.onTimeout(() -> finishOnTimeout(result));

        return result;
    }

    private synchronized void remove(
            DeferredResult<StreamVersion> result) {

        waiting.remove(result);
    }

    private synchronized void finishOnTimeout(
            DeferredResult<StreamVersion> result) {

        waiting.remove(result);

        // Sin eventos nuevos, renovamos la espera.
        result.setResult(new StreamVersion(version));
    }

    @KafkaListener(
            topics = "andesstay-reservas-streaming",
            groupId = "${andesstay.streaming.group-id:cg-andesstay-bff-streaming}"
    )
    public void consumeReservationEvent(String message) {

        if (message == null || message.isBlank()) {
            return;
        }

        notifyChange();
    }

    private synchronized void notifyChange() {

        version = UUID.randomUUID().toString();

        var clients = new ArrayList<>(waiting);

        waiting.clear();

        StreamVersion update = new StreamVersion(version);

        for (var client : clients) {
            client.setResult(update);
        }

        log.info(
                "[KAFKA-BFF-STREAMING] Evento recibido; clientes notificados: {}",
                clients.size()
        );
    }
}
