
package com.andesstay.bff.controller;

import com.andesstay.bff.service.ConsumerLagService;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/bff/monitoring")
public class ConsumerLagController {

    private final ConsumerLagService consumerLagService;

    public ConsumerLagController(
            ConsumerLagService consumerLagService
    ) {
        this.consumerLagService = consumerLagService;
    }

    @GetMapping("/consumer-lag")
    public ConsumerLagService.ConsumerLagResponse getConsumerLag() {

        return consumerLagService.getConsumerLag();
    }
}
