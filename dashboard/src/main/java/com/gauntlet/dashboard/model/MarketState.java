package com.gauntlet.dashboard.model;

import com.gauntlet.common.events.BookSnapshot;
import com.gauntlet.common.events.Execution;
import org.springframework.stereotype.Component;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.Deque;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * In-memory view of the arena: latest book, recent trade tape and per-bot P&L.
 * Updated from Kafka listener threads, read from HTTP/SSE threads — execution-driven
 * state is guarded by intrinsic lock; the book is a volatile reference (copy-on-write).
 */
@Component
public class MarketState {

    private static final int MAX_RECENT = 50;

    private volatile BookSnapshot book;
    private final Deque<Execution> recent = new ArrayDeque<>();
    private final Map<String, double[]> bots = new HashMap<>(); // botId -> [cash, position]
    private double lastPrice;

    public void onBook(BookSnapshot snapshot) {
        this.book = snapshot;
    }

    public synchronized void onExecution(Execution e) {
        double price = e.price().doubleValue();
        long qty = e.qty();
        lastPrice = price;
        // Buyer pays cash and gains inventory; seller receives cash and loses inventory.
        adjust(e.buyBotId(), -price * qty, qty);
        adjust(e.sellBotId(), price * qty, -qty);
        recent.addFirst(e);
        while (recent.size() > MAX_RECENT) {
            recent.removeLast();
        }
    }

    private void adjust(String botId, double cashDelta, long positionDelta) {
        double[] s = bots.computeIfAbsent(botId, k -> new double[2]);
        s[0] += cashDelta;
        s[1] += positionDelta;
    }

    public BookSnapshot book() {
        return book;
    }

    public synchronized List<Execution> recentTrades() {
        return new ArrayList<>(recent);
    }

    /** Leaderboard sorted by mark-to-market P&L, descending. */
    public synchronized List<BotStat> leaderboard() {
        List<BotStat> out = new ArrayList<>();
        for (Map.Entry<String, double[]> en : bots.entrySet()) {
            double cash = en.getValue()[0];
            long position = (long) en.getValue()[1];
            double pnl = cash + position * lastPrice;
            out.add(new BotStat(en.getKey(), round(cash), position, round(pnl)));
        }
        out.sort(Comparator.comparingDouble(BotStat::pnl).reversed());
        return out;
    }

    private static double round(double v) {
        return Math.round(v * 100.0) / 100.0;
    }
}
