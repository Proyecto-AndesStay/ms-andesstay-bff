
package com.andesstay.bff.service;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class ReservationStreamServiceTest {

    private final ReservationStreamService service =
            new ReservationStreamService();

    @Test
    void notifiesAllWaitingClientsWhenKafkaEventArrives() {

        var initial = service.waitForChange(null);

        var version =
                ((ReservationStreamService.StreamVersion)
                        initial.getResult()).version();

        var first = service.waitForChange(version);
        var second = service.waitForChange(version);

        assertFalse(first.hasResult());
        assertFalse(second.hasResult());

        service.consumeReservationEvent(
                "{\"eventType\":\"STATUS_UPDATED\"}"
        );

        var update =
                (ReservationStreamService.StreamVersion)
                        first.getResult();

        assertNotNull(update);
        assertNotEquals(version, update.version());
        assertEquals(update, second.getResult());

        assertEquals(
                update,
                service.waitForChange(version).getResult()
        );

        assertFalse(
                service.waitForChange(update.version()).hasResult()
        );
    }

    @Test
    void ignoresEmptyMessages() {

        var initial =
                (ReservationStreamService.StreamVersion)
                        service.waitForChange(null).getResult();

        var waiting =
                service.waitForChange(initial.version());

        service.consumeReservationEvent("  ");

        assertFalse(waiting.hasResult());
    }
}
