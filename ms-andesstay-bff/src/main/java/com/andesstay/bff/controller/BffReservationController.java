package com.andesstay.bff.controller;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.client.RestTemplate;

import java.util.Map;

@RestController
@RequestMapping("/api/bff")
public class BffReservationController {

    private final RestTemplate restTemplate = new RestTemplate();

    @Value("${reservations.service.url:http://localhost:8081/api/reservations}")
    private String reservationsUrl;

    @Value("${adminmq.service.url:http://localhost:8083}")
    private String adminMqUrl;

    @Value("${audit.service.url:http://localhost:8085/api/audit}")
    private String auditUrl;

    @GetMapping("/health")
    public ResponseEntity<?> health() {
        return ResponseEntity.ok(Map.of("status", "UP", "service", "ms-andesstay-bff"));
    }

    private HttpEntity<Object> createHttpEntityWithAuth(Object body, String authHeader) {
        HttpHeaders headers = new HttpHeaders();
        headers.setContentType(MediaType.APPLICATION_JSON);
        if (authHeader != null) {
            headers.set("Authorization", authHeader);
        }
        return new HttpEntity<>(body, headers);
    }

    // --- RESERVAS (Puerto 8081) ---
    @GetMapping("/reservations")
    public ResponseEntity<?> getReservations(@RequestHeader(value = "Authorization", required = false) String authHeader) {
        HttpEntity<Object> entity = createHttpEntityWithAuth(null, authHeader);
        return restTemplate.exchange(reservationsUrl, HttpMethod.GET, entity, Object.class);
    }

    @PostMapping("/reservations")
    public ResponseEntity<?> createReservation(@RequestBody Object payload, @RequestHeader(value = "Authorization", required = false) String authHeader) {
        HttpEntity<Object> entity = createHttpEntityWithAuth(payload, authHeader);
        return restTemplate.exchange(reservationsUrl, HttpMethod.POST, entity, Object.class);
    }

    @PutMapping("/reservations/{id}/status")
    public ResponseEntity<?> updateStatus(@PathVariable Long id, @RequestBody Object body, @RequestHeader(value = "Authorization", required = false) String authHeader) {
        String url = reservationsUrl + "/" + id + "/status";
        HttpEntity<Object> entity = createHttpEntityWithAuth(body, authHeader);
        return restTemplate.exchange(url, HttpMethod.PUT, entity, Object.class);
    }

    @DeleteMapping("/reservations/{id}")
    public ResponseEntity<?> deleteReservation(@PathVariable Long id, @RequestHeader(value = "Authorization", required = false) String authHeader) {
        String url = reservationsUrl + "/" + id;
        HttpEntity<Object> entity = createHttpEntityWithAuth(null, authHeader);
        return restTemplate.exchange(url, HttpMethod.DELETE, entity, Object.class);
    }

    // --- AUDITORÍA KAFKA (Puerto 8085) ---
    @GetMapping("/audit")
    public ResponseEntity<?> getAuditLogs(@RequestHeader(value = "Authorization", required = false) String authHeader) {
        HttpEntity<Object> entity = createHttpEntityWithAuth(null, authHeader);
        return restTemplate.exchange(auditUrl, HttpMethod.GET, entity, Object.class);
    }

    // --- ADMINISTRACIÓN RABBITMQ (Puerto 8083 - EP3) ---
    @PostMapping("/queues")
    public ResponseEntity<?> createQueue(@RequestBody Object payload, @RequestHeader(value = "Authorization", required = false) String authHeader) {
        HttpEntity<Object> entity = createHttpEntityWithAuth(payload, authHeader);
        return restTemplate.exchange(adminMqUrl + "/queues", HttpMethod.POST, entity, Object.class);
    }

    @DeleteMapping("/queues/{name}")
    public ResponseEntity<?> deleteQueue(@PathVariable String name, @RequestHeader(value = "Authorization", required = false) String authHeader) {
        HttpEntity<Object> entity = createHttpEntityWithAuth(null, authHeader);
        return restTemplate.exchange(adminMqUrl + "/queues/" + name, HttpMethod.DELETE, entity, Object.class);
    }

    @PostMapping("/exchanges")
    public ResponseEntity<?> createExchange(@RequestBody Object payload, @RequestHeader(value = "Authorization", required = false) String authHeader) {
        HttpEntity<Object> entity = createHttpEntityWithAuth(payload, authHeader);
        return restTemplate.exchange(adminMqUrl + "/exchanges", HttpMethod.POST, entity, Object.class);
    }

    @DeleteMapping("/exchanges/{name}")
    public ResponseEntity<?> deleteExchange(@PathVariable String name, @RequestHeader(value = "Authorization", required = false) String authHeader) {
        HttpEntity<Object> entity = createHttpEntityWithAuth(null, authHeader);
        return restTemplate.exchange(adminMqUrl + "/exchanges/" + name, HttpMethod.DELETE, entity, Object.class);
    }

    @PostMapping("/bindings")
    public ResponseEntity<?> createBinding(@RequestBody Object payload, @RequestHeader(value = "Authorization", required = false) String authHeader) {
        HttpEntity<Object> entity = createHttpEntityWithAuth(payload, authHeader);
        return restTemplate.exchange(adminMqUrl + "/bindings", HttpMethod.POST, entity, Object.class);
    }
}