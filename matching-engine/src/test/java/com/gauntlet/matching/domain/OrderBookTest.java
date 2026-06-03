package com.gauntlet.matching.domain;

import com.gauntlet.common.events.BookSnapshot;
import com.gauntlet.common.events.Execution;
import com.gauntlet.common.events.Order;
import com.gauntlet.common.events.OrderType;
import com.gauntlet.common.events.Side;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

class OrderBookTest {

    private final OrderBook book = new OrderBook("GLT");
    private final AtomicInteger seq = new AtomicInteger();

    private Order limit(String bot, Side side, String price, long qty) {
        return new Order("o" + seq.incrementAndGet(), bot, "GLT", side, OrderType.LIMIT,
                new BigDecimal(price), qty, System.currentTimeMillis());
    }

    private Order market(String bot, Side side, long qty) {
        return new Order("o" + seq.incrementAndGet(), bot, "GLT", side, OrderType.MARKET,
                null, qty, System.currentTimeMillis());
    }

    @Test
    void restingOrderProducesNoTrade() {
        List<Execution> execs = book.match(limit("a", Side.BUY, "100.00", 10));
        assertThat(execs).isEmpty();
        BookSnapshot snap = book.snapshot(5);
        assertThat(snap.bids()).singleElement()
                .satisfies(l -> {
                    assertThat(l.price()).isEqualByComparingTo("100.00");
                    assertThat(l.qty()).isEqualTo(10);
                });
        assertThat(snap.asks()).isEmpty();
    }

    @Test
    void crossingOrdersMatchAtRestingPrice() {
        book.match(limit("seller", Side.SELL, "101.00", 10));
        List<Execution> execs = book.match(limit("buyer", Side.BUY, "102.00", 10));

        assertThat(execs).singleElement().satisfies(e -> {
            assertThat(e.price()).isEqualByComparingTo("101.00"); // price of resting order
            assertThat(e.qty()).isEqualTo(10);
            assertThat(e.buyBotId()).isEqualTo("buyer");
            assertThat(e.sellBotId()).isEqualTo("seller");
        });
        // book fully cleared
        assertThat(book.snapshot(5).bids()).isEmpty();
        assertThat(book.snapshot(5).asks()).isEmpty();
    }

    @Test
    void partialFillLeavesRemainderResting() {
        book.match(limit("seller", Side.SELL, "100.00", 4));
        List<Execution> execs = book.match(limit("buyer", Side.BUY, "100.00", 10));

        assertThat(execs).singleElement().satisfies(e -> assertThat(e.qty()).isEqualTo(4));
        // 6 of the buy remain resting on the bid side
        assertThat(book.snapshot(5).bids()).singleElement()
                .satisfies(l -> assertThat(l.qty()).isEqualTo(6));
        assertThat(book.snapshot(5).asks()).isEmpty();
    }

    @Test
    void timePriorityWithinPriceLevelIsFifo() {
        book.match(limit("first", Side.SELL, "100.00", 5));
        book.match(limit("second", Side.SELL, "100.00", 5));
        List<Execution> execs = book.match(limit("buyer", Side.BUY, "100.00", 6));

        // 5 from "first" (arrived earlier), then 1 from "second"
        assertThat(execs).hasSize(2);
        assertThat(execs.get(0).sellBotId()).isEqualTo("first");
        assertThat(execs.get(0).qty()).isEqualTo(5);
        assertThat(execs.get(1).sellBotId()).isEqualTo("second");
        assertThat(execs.get(1).qty()).isEqualTo(1);
    }

    @Test
    void bestPriceMatchedFirst() {
        book.match(limit("cheap", Side.SELL, "100.00", 5));
        book.match(limit("expensive", Side.SELL, "105.00", 5));
        List<Execution> execs = book.match(limit("buyer", Side.BUY, "106.00", 5));

        assertThat(execs).singleElement().satisfies(e -> {
            assertThat(e.sellBotId()).isEqualTo("cheap");
            assertThat(e.price()).isEqualByComparingTo("100.00");
        });
    }

    @Test
    void marketOrderRemainderIsCancelled() {
        book.match(limit("seller", Side.SELL, "100.00", 3));
        List<Execution> execs = book.match(market("buyer", Side.BUY, 10));

        assertThat(execs).singleElement().satisfies(e -> assertThat(e.qty()).isEqualTo(3));
        // nothing rests: market remainder is dropped, not added to the book
        assertThat(book.snapshot(5).bids()).isEmpty();
        assertThat(book.snapshot(5).asks()).isEmpty();
    }
}
