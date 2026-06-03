package com.gauntlet.matching.engine;

import com.gauntlet.common.events.BookSnapshot;
import org.springframework.boot.actuate.endpoint.annotation.Endpoint;
import org.springframework.boot.actuate.endpoint.annotation.ReadOperation;
import org.springframework.stereotype.Component;

/**
 * Exposes the live book snapshot at {@code /actuator/book}. Demonstrates the
 * concurrent reader: this runs on an HTTP worker thread while the matcher thread
 * keeps mutating the book, yet it only ever sees an immutable, consistent snapshot.
 */
@Component
@Endpoint(id = "book")
public class BookEndpoint {

    private final MatchingService matchingService;

    public BookEndpoint(MatchingService matchingService) {
        this.matchingService = matchingService;
    }

    @ReadOperation
    public BookSnapshot book() {
        return matchingService.latestSnapshot();
    }
}
