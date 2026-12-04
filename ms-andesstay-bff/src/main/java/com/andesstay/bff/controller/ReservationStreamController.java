
package com.andesstay.bff.controller;

import com.andesstay.bff.service.ReservationStreamService;
import com.andesstay.bff.service.ReservationStreamService.StreamVersion;
import jakarta.servlet.http.HttpServletResponse;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.context.request.async.DeferredResult;

@RestController
@RequestMapping("/api/bff/reservations")
public class ReservationStreamController {

    private final ReservationStreamService streamService;

    public ReservationStreamController(
            ReservationStreamService streamService) {

        this.streamService = streamService;
    }

    @GetMapping("/stream")
    public DeferredResult<StreamVersion> stream(
            @RequestParam(
                    name = "cursor",
                    required = false
            ) String cursor,
            HttpServletResponse response) {

        response.setHeader("Cache-Control", "no-store");

        return streamService.waitForChange(cursor);
    }
}
